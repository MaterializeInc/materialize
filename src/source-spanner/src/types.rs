// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The Spanner value decoder and the mapping of Spanner types onto the SDK's.
//!
//! Snapshot rows arrive as protobuf `Value`s and change records carry JSON, but
//! both use Spanner's JSON value encoding: INT64 and NUMERIC as strings, BYTES
//! as base64, DATE, TIMESTAMP and UUID as text, FLOAT NaN and infinities as the
//! strings `"NaN"`, `"Infinity"` and `"-Infinity"`. [`decode`] is generic over
//! both wire forms through [`Wire`], so a row read by a snapshot compares equal
//! to the same row read from a change stream.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::fmt;

use base64::Engine;
use chrono::{DateTime, Datelike, NaiveDate};
use mz_source_sdk::Offset;
use mz_source_sdk::catalog::Column;
use mz_source_sdk::types::{DataType, Date, Timestamp, Value};
use serde::Deserialize;
use serde::de::value::{MapAccessDeserializer, SeqAccessDeserializer};
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};

use crate::error::Error;

/// GoogleSQL `NUMERIC`. PostgreSQL dialect `numeric` is unbounded.
const GOOGLE_SQL_NUMERIC: DataType = DataType::Numeric {
    precision: Some(38),
    scale: Some(9),
};

/// Offsets are commit timestamps in microseconds since the Unix epoch.
pub(crate) fn offset_from_timestamp(ts: &google_cloud_spanner::value::Timestamp) -> Offset {
    let micros = ts.seconds() * 1_000_000 + i64::from(ts.nanos() / 1_000);
    Offset(u64::try_from(micros).expect("server timestamps are after the Unix epoch"))
}

/// Fails for offsets past year 9999, which Spanner cannot represent.
pub(crate) fn offset_to_timestamp(
    offset: Offset,
) -> Result<google_cloud_spanner::value::Timestamp, Error> {
    let secs = i64::try_from(offset.0 / 1_000_000).expect("u64 / 10^6 fits in i64");
    let nanos = i32::try_from((offset.0 % 1_000_000) * 1_000).expect("nanos fit in i32");
    google_cloud_spanner::value::Timestamp::new(secs, nanos)
        .map_err(|e| Error::Config(format!("offset {} is not a valid timestamp: {e}", offset.0)))
}

/// Parses an RFC 3339 commit timestamp, truncating to microseconds.
pub(crate) fn parse_offset(s: &str) -> Result<Offset, String> {
    let micros = match parse_utc(s) {
        Some((seconds, nanos)) => seconds * 1_000_000 + i64::from(nanos / 1_000),
        None => DateTime::parse_from_rfc3339(s)
            .map(|ts| ts.timestamp_micros())
            .map_err(|e| format!("invalid timestamp {s}: {e}"))?,
    };
    u64::try_from(micros)
        .map(Offset)
        .map_err(|_| format!("timestamp {s} is before the Unix epoch"))
}

/// Displays an offset as the commit timestamp it stands for.
pub(crate) struct CommitTs(pub Offset);

impl fmt::Display for CommitTs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match i64::try_from(self.0.0)
            .ok()
            .and_then(DateTime::from_timestamp_micros)
        {
            Some(ts) => write!(f, "{}", ts.format("%Y-%m-%dT%H:%M:%S%.6fZ")),
            None => write!(f, "{}us", self.0.0),
        }
    }
}

/// A table to ingest.
#[derive(Clone, Debug, PartialEq, Eq)]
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

fn rank(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Int16(_) => 2,
        Value::Int32(_) => 3,
        Value::Int64(_) => 4,
        Value::Float32(_) => 5,
        Value::Float64(_) => 6,
        Value::Numeric(_) => 7,
        Value::Text(_) => 8,
        Value::Bytes(_) => 9,
        Value::Date(_) => 10,
        Value::Time(_) => 11,
        Value::Timestamp(_) => 12,
        Value::TimestampTz(_) => 13,
        Value::Interval(_) => 14,
        Value::Uuid(_) => 15,
        Value::Jsonb(_) => 16,
        Value::Array(_) => 17,
    }
}

/// A total order on values, for using primary keys as map keys. Floats
/// compare by [`f64::total_cmp`].
pub(crate) fn total_cmp(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
        (Value::Int16(a), Value::Int16(b)) => a.cmp(b),
        (Value::Int32(a), Value::Int32(b)) => a.cmp(b),
        (Value::Int64(a), Value::Int64(b)) => a.cmp(b),
        (Value::Float32(a), Value::Float32(b)) => a.total_cmp(b),
        (Value::Float64(a), Value::Float64(b)) => a.total_cmp(b),
        (Value::Numeric(a), Value::Numeric(b))
        | (Value::Text(a), Value::Text(b))
        | (Value::Jsonb(a), Value::Jsonb(b)) => a.cmp(b),
        (Value::Bytes(a), Value::Bytes(b)) => a.cmp(b),
        (Value::Date(a), Value::Date(b)) => a.cmp(b),
        (Value::Time(a), Value::Time(b)) => a.cmp(b),
        (Value::Timestamp(a), Value::Timestamp(b))
        | (Value::TimestampTz(a), Value::TimestampTz(b)) => a.cmp(b),
        (Value::Interval(a), Value::Interval(b)) => {
            (a.months, a.days, a.micros).cmp(&(b.months, b.days, b.micros))
        }
        (Value::Uuid(a), Value::Uuid(b)) => a.cmp(b),
        (Value::Array(a), Value::Array(b)) => cmp_values(a, b),
        _ => rank(a).cmp(&rank(b)),
    }
}

pub(crate) fn cmp_values(a: &[Value], b: &[Value]) -> Ordering {
    for i in 0..a.len().min(b.len()) {
        match total_cmp(&a[i], &b[i]) {
            Ordering::Equal => {}
            ord => return ord,
        }
    }
    a.len().cmp(&b.len())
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

/// A JSON string, as a `serde_json::Value::String` holding it would be.
struct JsonStr<'a>(&'a str);

impl Wire for JsonStr<'_> {
    fn is_null(&self) -> bool {
        false
    }
    fn as_bool(&self) -> Option<bool> {
        None
    }
    fn as_str(&self) -> Option<&str> {
        Some(self.0)
    }
    fn as_f64(&self) -> Option<f64> {
        None
    }
    fn as_i64(&self) -> Option<i64> {
        None
    }
    fn elements(&self) -> Option<impl Iterator<Item = &Self>> {
        None::<std::iter::Empty<&Self>>
    }
    fn describe(&self) -> String {
        serde_json::Value::String(self.0.to_string()).describe()
    }
}

/// Deserializes one JSON value of a column of type `ty` straight into a
/// value, without building a `serde_json::Value`. The result is what
/// [`decode`] gives for the `serde_json::Value` parsed from the same text, in
/// every `serde_json` feature configuration. The outer error is invalid JSON,
/// the inner one a value that does not decode.
#[derive(Clone, Copy)]
pub(crate) struct ValueSeed<'t> {
    ty: &'t DataType,
    /// Decode as an array element, with [`decode_element`].
    element: bool,
}

impl<'t> ValueSeed<'t> {
    pub(crate) fn new(ty: &'t DataType) -> ValueSeed<'t> {
        ValueSeed { ty, element: false }
    }

    fn wire<W: Wire>(self, w: &W) -> Result<Value, String> {
        if self.element {
            decode_element(self.ty, w)
        } else {
            decode(self.ty, w)
        }
    }

    fn json(self, v: serde_json::Value) -> Result<Value, String> {
        self.wire(&v)
    }
}

impl<'de> DeserializeSeed<'de> for ValueSeed<'_> {
    type Value = Result<Value, String>;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_any(self)
    }
}

// Each method hands `decode` the `serde_json::Value` that `serde_json`'s own
// visitor would build from the same input. Strings skip that step through
// `JsonStr`, and arrays of the column's type decode element by element.
impl<'de> Visitor<'de> for ValueSeed<'_> {
    type Value = Result<Value, String>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(self.json(serde_json::Value::Null))
    }

    fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
        Ok(self.json(serde_json::Value::Bool(v)))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
        Ok(self.json(serde_json::Value::from(v)))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
        Ok(self.json(serde_json::Value::from(v)))
    }

    fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E> {
        Ok(self.json(serde_json::Value::from(v)))
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        Ok(self.wire(&JsonStr(v)))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let DataType::Array(element) = self.ty else {
            let v = serde_json::Value::deserialize(SeqAccessDeserializer::new(seq))?;
            return Ok(self.json(v));
        };
        let seed = ValueSeed {
            ty: element,
            element: true,
        };
        let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        let mut failed = None;
        // Read to the end even after a failure, so that invalid JSON later
        // in the array still fails the parse.
        while let Some(v) = seq.next_element_seed(seed)? {
            match v {
                Ok(v) => out.push(v),
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        Ok(match failed {
            Some(e) => Err(e),
            None => Ok(Value::Array(out)),
        })
    }

    // Objects, and numbers under `serde_json`'s `arbitrary_precision`.
    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        let v = serde_json::Value::deserialize(MapAccessDeserializer::new(map))?;
        Ok(self.json(v))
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

/// Decodes one value of a column of type `ty`, which is one of the types the
/// `column_type_from_*` functions return.
pub(crate) fn decode<W: Wire>(ty: &DataType, w: &W) -> Result<Value, String> {
    if w.is_null() {
        return Ok(Value::Null);
    }
    let decoded = match ty {
        DataType::Bool => w.as_bool().map(Value::Bool),
        DataType::Int64 => w
            .as_str()
            .and_then(|s| s.parse().ok())
            .or_else(|| w.as_i64())
            .map(Value::Int64),
        DataType::Float32 => decode_float(w).map(|f| {
            // Spanner widens FLOAT32 to a double on the wire, so narrowing is exact.
            #[allow(clippy::as_conversions)]
            let f = f as f32;
            Value::Float32(f)
        }),
        DataType::Float64 => decode_float(w).map(Value::Float64),
        DataType::Numeric { .. } => w.as_str().map(|s| Value::Numeric(s.to_string())),
        DataType::Text => w.as_str().map(|s| Value::Text(s.to_string())),
        DataType::Jsonb => w.as_str().map(|s| Value::Jsonb(s.to_string())),
        DataType::Bytes => w.as_str().and_then(|s| {
            base64::engine::general_purpose::STANDARD
                .decode(s)
                .ok()
                .map(Value::Bytes)
        }),
        DataType::Uuid => w.as_str().and_then(parse_uuid).map(Value::Uuid),
        DataType::Date => w
            .as_str()
            .and_then(|s| parse_date(s).ok())
            .map(|days| Value::Date(Date { days })),
        DataType::TimestampTz => w
            .as_str()
            .and_then(|s| parse_timestamp(s).ok())
            .map(Value::TimestampTz),
        DataType::Array(elem) => match w.elements() {
            Some(elements) => {
                let mut out = Vec::new();
                for e in elements {
                    out.push(decode_element(elem, e)?);
                }
                Some(Value::Array(out))
            }
            None => None,
        },
        DataType::Int16
        | DataType::Int32
        | DataType::Time
        | DataType::Timestamp
        | DataType::Interval
        | DataType::Unsupported { .. } => None,
    };
    decoded.ok_or_else(|| format!("cannot decode {} as {ty:?}", w.describe()))
}

fn decode_element<W: Wire>(ty: &DataType, w: &W) -> Result<Value, String> {
    // NOTE: the emulator encodes a NULL element of a non-string array as the
    // string "NULL" in change records. That string is not a valid encoding of
    // these types, so treating it as NULL cannot misread a real value. STRING,
    // BYTES and JSON arrays are excluded because "NULL" is valid text, base64
    // and JSON text.
    if w.as_str() == Some("NULL")
        && matches!(
            ty,
            DataType::Bool
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Numeric { .. }
                | DataType::Uuid
                | DataType::Date
                | DataType::TimestampTz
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
    let date = match s.as_bytes() {
        [y @ .., b'-', m1, m2, b'-', d1, d2] => parse_ymd(y, &[*m1, *m2], &[*d1, *d2]),
        _ => None,
    };
    let date = match date {
        Some(date) => date,
        None => NaiveDate::parse_from_str(s, "%Y-%m-%d").map_err(|e| format!("{s}: {e}"))?,
    };
    let days = date.signed_duration_since(NaiveDate::from_ymd_opt(1970, 1, 1).expect("valid"));
    i32::try_from(days.num_days()).map_err(|_| format!("date {s} out of range"))
}

/// Parses an RFC 3339 timestamp (`Z` or `+00:00`, up to nanoseconds).
pub(crate) fn parse_timestamp(s: &str) -> Result<Timestamp, String> {
    if let Some((seconds, nanos)) = parse_utc(s) {
        return Ok(Timestamp { seconds, nanos });
    }
    let ts = DateTime::parse_from_rfc3339(&pad_year(s))
        .map_err(|e| format!("invalid timestamp {s}: {e}"))?;
    Ok(Timestamp {
        seconds: ts.timestamp(),
        // chrono reports a leap second as a nanosecond count past one second.
        nanos: ts.timestamp_subsec_nanos().min(999_999_999),
    })
}

/// Parses the form Spanner writes timestamps in,
/// `YYYY-MM-DDTHH:MM:SS[.fffffffff]` followed by `Z` or `+00:00`, into
/// seconds and nanoseconds since the Unix epoch. Returns `None` for anything
/// else, including leap seconds, which chrono's RFC 3339 parser then handles.
/// That parser accepts every string this one does, with the same result.
fn parse_utc(s: &str) -> Option<(i64, u32)> {
    let b = s.as_bytes();
    let (head, rest) = b.split_at_checked(19)?;
    let [
        y1,
        y2,
        y3,
        y4,
        b'-',
        m1,
        m2,
        b'-',
        d1,
        d2,
        b'T',
        h1,
        h2,
        b':',
        i1,
        i2,
        b':',
        s1,
        s2,
    ] = *head
    else {
        return None;
    };
    let date = parse_ymd(&[y1, y2, y3, y4], &[m1, m2], &[d1, d2])?;
    let (hour, minute, second) = (digits(&[h1, h2])?, digits(&[i1, i2])?, digits(&[s1, s2])?);
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let (fraction, zone) = match rest {
        [b'.', rest @ ..] => {
            let len = rest.iter().take_while(|b| b.is_ascii_digit()).count();
            if !(1..=9).contains(&len) {
                return None;
            }
            let (fraction, zone) = rest.split_at(len);
            (
                digits(fraction)? * 10u32.pow(9 - u32::try_from(len).ok()?),
                zone,
            )
        }
        zone => (0, zone),
    };
    if zone != b"Z" && zone != b"+00:00" {
        return None;
    }
    let days = i64::from(date.num_days_from_ce()) - 719_163;
    let seconds = days * 86_400 + i64::from(hour * 3_600 + minute * 60 + second);
    Some((seconds, fraction))
}

/// A date from four year digits and two month and day digits, if valid.
fn parse_ymd(year: &[u8], month: &[u8; 2], day: &[u8; 2]) -> Option<NaiveDate> {
    if year.len() != 4 {
        return None;
    }
    let year = i32::try_from(digits(year)?).ok()?;
    NaiveDate::from_ymd_opt(year, digits(month)?, digits(day)?)
}

/// The value of a non-empty run of at most nine ASCII digits.
fn digits(b: &[u8]) -> Option<u32> {
    if b.is_empty() || b.len() > 9 {
        return None;
    }
    b.iter().try_fold(0u32, |n, b| {
        b.is_ascii_digit().then(|| n * 10 + u32::from(b - b'0'))
    })
}

/// Zero-pads a leading year of fewer than four digits, which RFC 3339 requires.
///
/// NOTE: The emulator writes years before 1000 unpadded in change records
/// (`1-01-01T00:00:00Z`), while its query results pad them.
fn pad_year(s: &str) -> Cow<'_, str> {
    match s.find('-') {
        Some(n @ 1..4) if s[..n].bytes().all(|b| b.is_ascii_digit()) => {
            Cow::Owned(format!("{:0>4}{}", &s[..n], &s[n..]))
        }
        _ => Cow::Borrowed(s),
    }
}

/// Parses the `8-4-4-4-12` hexadecimal form Spanner uses for UUIDs.
fn parse_uuid(s: &str) -> Option<[u8; 16]> {
    // Where each byte's two hex digits start.
    const BYTES: [usize; 16] = [0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34];
    let b = s.as_bytes();
    if b.len() != 36 || [8, 13, 18, 23].iter().any(|&i| b[i] != b'-') {
        return None;
    }
    let hex = |b: u8| match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    };
    let mut out = [0; 16];
    for (byte, &i) in BYTES.iter().enumerate() {
        out[byte] = (hex(b[i])? << 4) | hex(b[i + 1])?;
    }
    Some(out)
}

/// Maps an `INFORMATION_SCHEMA.COLUMNS.SPANNER_TYPE` string. `None` means the
/// type is not supported.
pub(crate) fn column_type_from_spanner_type(ty: &str) -> Option<DataType> {
    let ty = ty.trim();
    if let Some(inner) = ty.strip_prefix("ARRAY<").and_then(|t| t.strip_suffix('>')) {
        return column_type_from_spanner_type(inner).map(|t| DataType::Array(Box::new(t)));
    }
    if let Some(inner) = ty.strip_suffix("[]") {
        return column_type_from_spanner_type(inner).map(|t| DataType::Array(Box::new(t)));
    }
    // Strip a length, as in STRING(MAX) or character varying(10).
    let base = ty.split('(').next().unwrap_or(ty).trim();
    let mapped = match base {
        "BOOL" | "boolean" => DataType::Bool,
        "INT64" | "bigint" => DataType::Int64,
        "FLOAT32" | "real" => DataType::Float32,
        "FLOAT64" | "double precision" => DataType::Float64,
        "NUMERIC" => GOOGLE_SQL_NUMERIC,
        "numeric" => DataType::Numeric {
            precision: None,
            scale: None,
        },
        "STRING" | "character varying" | "text" => DataType::Text,
        "UUID" | "uuid" => DataType::Uuid,
        "BYTES" | "bytea" => DataType::Bytes,
        "DATE" | "date" => DataType::Date,
        "TIMESTAMP" | "timestamp with time zone" | "spanner.commit_timestamp" => {
            DataType::TimestampTz
        }
        "JSON" | "jsonb" => DataType::Jsonb,
        _ => return None,
    };
    Some(mapped)
}

/// Maps a change record `column_types[].type` JSON object, such as
/// `{"code":"ARRAY","array_element_type":{"code":"INT64"}}`. `None` means the
/// type is not supported.
pub(crate) fn column_type_from_record_type(ty: &serde_json::Value) -> Option<DataType> {
    let mapped = match ty.get("code")?.as_str()? {
        "BOOL" => DataType::Bool,
        "INT64" => DataType::Int64,
        "FLOAT32" => DataType::Float32,
        "FLOAT64" => DataType::Float64,
        "NUMERIC" => match ty.get("type_annotation").and_then(|a| a.as_str()) {
            Some("PG_NUMERIC") => DataType::Numeric {
                precision: None,
                scale: None,
            },
            _ => GOOGLE_SQL_NUMERIC,
        },
        "STRING" => DataType::Text,
        "UUID" => DataType::Uuid,
        "BYTES" => DataType::Bytes,
        "DATE" => DataType::Date,
        "TIMESTAMP" => DataType::TimestampTz,
        "JSON" => DataType::Jsonb,
        "ARRAY" => DataType::Array(Box::new(column_type_from_record_type(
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

    fn j(ty: &DataType, v: serde_json::Value) -> Value {
        decode(ty, &v).unwrap()
    }

    fn p(ty: &DataType, v: impl Into<google_cloud_spanner::value::Value>) -> Value {
        decode(ty, &v.into()).unwrap()
    }

    fn ts(seconds: i64, nanos: u32) -> Value {
        Value::TimestampTz(Timestamp { seconds, nanos })
    }

    #[test] // allow(test-attribute)
    fn int64_is_a_string_and_keeps_precision() {
        assert_eq!(
            j(&DataType::Int64, json!("9007199254740993")),
            Value::Int64(9007199254740993)
        );
        assert_eq!(
            p(&DataType::Int64, "-9223372036854775808".to_string()),
            Value::Int64(i64::MIN)
        );
        // PostgreSQL dialect records can carry plain JSON integers.
        assert_eq!(j(&DataType::Int64, json!(7)), Value::Int64(7));
        assert!(decode(&DataType::Int64, &json!("1.5")).is_err());
    }

    #[test] // allow(test-attribute)
    fn floats_and_special_values() {
        assert_eq!(j(&DataType::Float64, json!(1.5)), Value::Float64(1.5));
        assert_eq!(j(&DataType::Float32, json!(0.1)), Value::Float32(0.1));
        // A FLOAT32 widened to a double on the protobuf wire narrows back exactly.
        assert_eq!(
            p(
                &DataType::Float32,
                google_cloud_spanner::value::Value::from(f64::from(0.1f32))
            ),
            Value::Float32(0.1)
        );
        assert_eq!(
            j(&DataType::Float64, json!("Infinity")),
            Value::Float64(f64::INFINITY)
        );
        assert_eq!(
            j(&DataType::Float32, json!("-Infinity")),
            Value::Float32(f32::NEG_INFINITY)
        );
        let Value::Float64(nan) = j(&DataType::Float64, json!("NaN")) else {
            panic!("expected a float");
        };
        assert!(nan.is_nan());
        // The emulator emits NaN and infinities as JSON null in change records,
        // which decodes to NULL. See the emulator notes in the crate docs.
        assert_eq!(j(&DataType::Float64, json!(null)), Value::Null);
    }

    #[test] // allow(test-attribute)
    fn text_types() {
        assert_eq!(
            j(
                &GOOGLE_SQL_NUMERIC,
                json!("12345678901234567890123456789.123456789")
            ),
            Value::Numeric("12345678901234567890123456789.123456789".into())
        );
        assert_eq!(
            j(&DataType::Text, json!("héllo \"q\"")),
            Value::Text("héllo \"q\"".into())
        );
        assert_eq!(
            j(&DataType::Jsonb, json!("{\"a\":[1,2.5,null],\"b\":1}")),
            Value::Jsonb("{\"a\":[1,2.5,null],\"b\":1}".into())
        );
        assert_eq!(
            j(&DataType::Bytes, json!("AP9hYmM=")),
            Value::Bytes(vec![0x00, 0xff, b'a', b'b', b'c'])
        );
        assert!(decode(&DataType::Bytes, &json!("not base64!")).is_err());
    }

    #[test] // allow(test-attribute)
    fn uuids_are_bytes() {
        let expected = [
            0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14, 0x17,
            0x40, 0x00,
        ];
        assert_eq!(
            j(
                &DataType::Uuid,
                json!("123e4567-e89b-12d3-a456-426614174000")
            ),
            Value::Uuid(expected)
        );
        assert_eq!(
            j(
                &DataType::Uuid,
                json!("123E4567-E89B-12D3-A456-426614174000")
            ),
            Value::Uuid(expected)
        );
        for bad in [
            "123e4567e89b12d3a456426614174000",
            "123e4567-e89b-12d3-a456-42661417400g",
            "+23e4567-e89b-12d3-a456-426614174000",
            "123e4567-e89b-12d3-a456-4266141740000",
            "123e4567-e89b-12d3-a456-42661417400",
            "123e4567-e89b-12d3-a4561426614174000",
            "123e4567-e89b-12d3--456-426614174000",
            "123e4567-e89b-12d3-a456-42661417400é",
        ] {
            assert!(decode(&DataType::Uuid, &json!(bad)).is_err(), "{bad}");
        }
    }

    #[test] // allow(test-attribute)
    fn dates_and_timestamps() {
        assert_eq!(
            j(&DataType::Date, json!("1970-01-02")),
            Value::Date(Date { days: 1 })
        );
        assert_eq!(
            j(&DataType::Date, json!("2024-02-29")),
            Value::Date(Date { days: 19782 })
        );
        assert_eq!(
            j(&DataType::Date, json!("0001-01-01")),
            Value::Date(Date { days: -719162 })
        );
        // Nanoseconds pass through. Materialize truncates them.
        assert_eq!(
            j(
                &DataType::TimestampTz,
                json!("2024-01-01T00:00:00.123456789Z")
            ),
            ts(1704067200, 123456789)
        );
        assert_eq!(
            j(
                &DataType::TimestampTz,
                json!("1969-12-31T23:59:59.9999999Z")
            ),
            ts(-1, 999999900)
        );
        // The PostgreSQL dialect writes +00:00 instead of Z.
        assert_eq!(
            j(
                &DataType::TimestampTz,
                json!("2024-01-01T00:00:00.123456+00:00")
            ),
            ts(1704067200, 123456000)
        );
        // The emulator's change records leave years before 1000 unpadded.
        assert_eq!(
            j(&DataType::TimestampTz, json!("1-01-01T00:00:00Z")),
            ts(-62135596800, 0)
        );
        assert_eq!(
            j(&DataType::TimestampTz, json!("999-12-31T23:59:59.5Z")),
            ts(-30610224001, 500000000)
        );
        assert_eq!(
            j(&DataType::Date, json!("1-01-01")),
            Value::Date(Date { days: -719162 })
        );
        assert!(decode(&DataType::TimestampTz, &json!("-01-01T00:00:00Z")).is_err());
        // The emulator writes this sentinel for commit timestamp columns in
        // INSERT records. It is a valid timestamp, so it decodes as one.
        assert_eq!(
            j(&DataType::TimestampTz, json!("9999-12-31T23:59:59.999999Z")),
            ts(253402300799, 999999000)
        );
    }

    #[test] // allow(test-attribute)
    fn fast_paths_agree_with_chrono() {
        let mut fast_dates = 0;
        let mut fast_timestamps = 0;
        for year in [
            0, 1, 999, 1000, 1582, 1900, 1969, 1970, 2000, 2023, 2024, 9999,
        ] {
            for month in 0..=13 {
                for day in [0, 1, 9, 10, 28, 29, 30, 31, 32] {
                    let date = format!("{year:04}-{month:02}-{day:02}");
                    let b = date.as_bytes();
                    let fast = parse_ymd(&b[..4], &[b[5], b[6]], &[b[8], b[9]]);
                    if fast.is_some() {
                        fast_dates += 1;
                        assert_eq!(fast, NaiveDate::parse_from_str(&date, "%Y-%m-%d").ok());
                    }
                    for time in ["00:00:00", "23:59:59", "24:00:00", "12:60:00", "12:00:60"] {
                        for fraction in ["", ".", ".1", ".000001", ".123456789", ".1234567891"] {
                            for zone in ["Z", "+00:00", "+01:00", "-00:00", "z", ""] {
                                let s = format!("{date}T{time}{fraction}{zone}");
                                let Some((seconds, nanos)) = parse_utc(&s) else {
                                    continue;
                                };
                                fast_timestamps += 1;
                                let chrono = DateTime::parse_from_rfc3339(&s).expect(&s);
                                assert_eq!(
                                    (seconds, nanos),
                                    (chrono.timestamp(), chrono.timestamp_subsec_nanos()),
                                    "{s}"
                                );
                            }
                        }
                    }
                }
            }
        }
        assert!(fast_dates > 0 && fast_timestamps > 0);
        assert_eq!(
            parse_utc("2024-02-29T12:34:56.123456Z"),
            Some((1709210096, 123456000))
        );
        assert_eq!(parse_utc("2016-12-31T23:59:60Z"), None);
        assert_eq!(parse_utc("1-01-01T00:00:00Z"), None);
    }

    #[test] // allow(test-attribute)
    fn value_seed_decodes_like_decode() {
        let scalars = [
            DataType::Bool,
            DataType::Int64,
            DataType::Float32,
            DataType::Float64,
            GOOGLE_SQL_NUMERIC,
            DataType::Text,
            DataType::Bytes,
            DataType::Date,
            DataType::TimestampTz,
            DataType::Jsonb,
            DataType::Uuid,
        ];
        let texts = [
            "null",
            "true",
            "0",
            "-12",
            "18446744073709551615",
            "-9223372036854775809",
            "1.5",
            "-0.0",
            "1e300",
            "123456789012345678901234567890",
            r#""12""#,
            r#""NULL""#,
            r#""NaN""#,
            r#""-Infinity""#,
            r#""1.5""#,
            r#""h\u00e9llo \"q\"""#,
            r#""AP9hYmM=""#,
            r#""2024-02-29""#,
            r#""1-01-01""#,
            r#""2024-01-01T00:00:00.123456789Z""#,
            r#""2016-12-31T23:59:60Z""#,
            r#""123e4567-e89b-12d3-a456-426614174000""#,
            r#""{\"a\":1}""#,
            "[]",
            r#"["1", "NULL", null, 2]"#,
            r#"[true, "x", 1.5, [1, [2]], {"a": [null]}]"#,
            r#"[["1"], []]"#,
            r#"{"a": 1, "b": [1.25, "x"]}"#,
            "{}",
        ];
        let mut types: Vec<DataType> = scalars.to_vec();
        types.extend(scalars.iter().map(|t| DataType::Array(Box::new(t.clone()))));
        types.push(DataType::Array(Box::new(DataType::Array(Box::new(
            DataType::Int64,
        )))));
        for ty in &types {
            for text in texts {
                let parsed: serde_json::Value = serde_json::from_str(text).expect(text);
                let mut de = serde_json::Deserializer::from_str(text);
                let seeded = ValueSeed::new(ty).deserialize(&mut de).expect(text);
                // Debug output compares NaN equal to itself.
                assert_eq!(
                    format!("{seeded:?}"),
                    format!("{:?}", decode(ty, &parsed)),
                    "{ty:?} {text}"
                );
            }
        }
    }

    #[test] // allow(test-attribute)
    fn arrays() {
        let ints = DataType::Array(Box::new(DataType::Int64));
        assert_eq!(
            j(&ints, json!(["1", null, "3"])),
            Value::Array(vec![Value::Int64(1), Value::Null, Value::Int64(3)])
        );
        // The emulator encodes a NULL INT64 element as the string "NULL".
        assert_eq!(
            j(&ints, json!(["1", "NULL"])),
            Value::Array(vec![Value::Int64(1), Value::Null])
        );
        // For STRING arrays "NULL" is a real value.
        let strings = DataType::Array(Box::new(DataType::Text));
        assert_eq!(
            j(&strings, json!(["NULL"])),
            Value::Array(vec![Value::Text("NULL".into())])
        );
        let proto_list = google_cloud_spanner::value::Value::from(vec![
            google_cloud_spanner::value::Value::from("1".to_string()),
            google_cloud_spanner::value::Value::null(),
        ]);
        assert_eq!(
            decode(&ints, &proto_list).unwrap(),
            Value::Array(vec![Value::Int64(1), Value::Null])
        );
    }

    #[test] // allow(test-attribute)
    fn type_names() {
        assert_eq!(
            column_type_from_spanner_type("ARRAY<STRING(MAX)>"),
            Some(DataType::Array(Box::new(DataType::Text)))
        );
        assert_eq!(
            column_type_from_spanner_type("character varying(10)[]"),
            Some(DataType::Array(Box::new(DataType::Text)))
        );
        assert_eq!(
            column_type_from_spanner_type("timestamp with time zone"),
            Some(DataType::TimestampTz)
        );
        assert_eq!(
            column_type_from_spanner_type("NUMERIC"),
            Some(GOOGLE_SQL_NUMERIC)
        );
        assert_eq!(
            column_type_from_spanner_type("numeric"),
            Some(DataType::Numeric {
                precision: None,
                scale: None
            })
        );
        assert_eq!(column_type_from_spanner_type("uuid"), Some(DataType::Uuid));
        assert_eq!(column_type_from_spanner_type("TOKENLIST"), None);
        assert_eq!(column_type_from_spanner_type("PROTO<a.B>"), None);
        assert_eq!(
            column_type_from_record_type(
                &json!({"code":"ARRAY","array_element_type":{"code":"UUID"}})
            ),
            Some(DataType::Array(Box::new(DataType::Uuid)))
        );
        assert_eq!(
            column_type_from_record_type(&json!({"code":"NUMERIC","type_annotation":"PG_NUMERIC"})),
            column_type_from_spanner_type("numeric")
        );
        assert_eq!(
            column_type_from_record_type(&json!({"code":"JSON","type_annotation":"PG_JSONB"})),
            Some(DataType::Jsonb)
        );
        assert_eq!(
            column_type_from_record_type(&json!({"code":"NUMERIC"})),
            Some(GOOGLE_SQL_NUMERIC)
        );
    }

    #[test] // allow(test-attribute)
    fn offsets() {
        let o = parse_offset("2026-12-03T05:22:01.062124Z").unwrap();
        assert_eq!(CommitTs(o).to_string(), "2026-12-03T05:22:01.062124Z");
        assert_eq!(offset_from_timestamp(&offset_to_timestamp(o).unwrap()), o);
        assert!(offset_to_timestamp(Offset(u64::MAX)).is_err());
    }

    #[test] // allow(test-attribute)
    fn keys_have_a_total_order() {
        let nan = Value::Float64(f64::NAN);
        assert_eq!(total_cmp(&nan, &nan), Ordering::Equal);
        assert_eq!(
            cmp_values(
                &[Value::Int64(1), Value::Text("b".into())],
                &[Value::Int64(1), Value::Text("a".into())]
            ),
            Ordering::Greater
        );
        assert_eq!(total_cmp(&Value::Null, &Value::Int64(0)), Ordering::Less);
    }
}
