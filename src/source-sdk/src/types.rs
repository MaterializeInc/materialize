// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The types and values a connector produces.
//!
//! This type system is small and independent of Materialize's internal one, so the contract stays
//! stable while Materialize's types evolve. Materialize maps each [`DataType`] onto one of its own
//! column types and converts each [`Value`] when it ingests it. A value Materialize cannot
//! represent, such as a numeric with more than 39 significant digits, becomes an error for that row
//! and leaves the rest of the table intact.

use serde::{Deserialize, Serialize};

/// The type of a column.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DataType {
    Bool,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    /// An exact decimal. `None` means unbounded.
    Numeric {
        precision: Option<u8>,
        scale: Option<u8>,
    },
    Text,
    Bytes,
    Date,
    Time,
    /// A date and time of day with no time zone.
    Timestamp,
    /// An instant in time.
    TimestampTz,
    Interval,
    Uuid,
    Jsonb,
    /// A one-dimensional array with nullable elements. The element type is never an array.
    Array(Box<DataType>),
    /// An upstream type Materialize cannot represent. Users can ingest such a column only as
    /// text, in which case the connector sends [`Value::Text`] for it.
    Unsupported {
        upstream_type: String,
    },
}

impl DataType {
    /// Whether `value` is a value of this type. [`Value::Null`] is a value of every type.
    /// Nullability is a property of the column, see [`Column`](crate::catalog::Column).
    pub fn admits(&self, value: &Value) -> bool {
        match (self, value) {
            (_, Value::Null) => true,
            (DataType::Bool, Value::Bool(_))
            | (DataType::Int16, Value::Int16(_))
            | (DataType::Int32, Value::Int32(_))
            | (DataType::Int64, Value::Int64(_))
            | (DataType::Float32, Value::Float32(_))
            | (DataType::Float64, Value::Float64(_))
            | (DataType::Numeric { .. }, Value::Numeric(_))
            | (DataType::Text, Value::Text(_))
            | (DataType::Bytes, Value::Bytes(_))
            | (DataType::Date, Value::Date(_))
            | (DataType::Time, Value::Time(_))
            | (DataType::Timestamp, Value::Timestamp(_))
            | (DataType::TimestampTz, Value::TimestampTz(_))
            | (DataType::Interval, Value::Interval(_))
            | (DataType::Uuid, Value::Uuid(_))
            | (DataType::Jsonb, Value::Jsonb(_))
            | (DataType::Unsupported { .. }, Value::Text(_)) => true,
            (DataType::Array(element), Value::Array(values)) => {
                values.iter().all(|value| element.admits(value))
            }
            _ => false,
        }
    }
}

/// A single value.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    /// Decimal text such as `-12.50` or `NaN`.
    Numeric(String),
    Text(String),
    Bytes(Vec<u8>),
    Date(Date),
    Time(Time),
    Timestamp(Timestamp),
    TimestampTz(Timestamp),
    Interval(Interval),
    Uuid([u8; 16]),
    /// JSON text, which Materialize parses and normalizes.
    Jsonb(String),
    Array(Vec<Value>),
}

/// Days since 1970-01-01 in the proleptic Gregorian calendar.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date {
    pub days: i32,
}

/// Nanoseconds since midnight, below 86,400,000,000,000.
///
/// Materialize stores microseconds and truncates `nanos` to them, so connectors pass the
/// upstream's precision through unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Time {
    pub nanos: u64,
}

/// Seconds and nanoseconds since 1970-01-01T00:00:00, in UTC for
/// [`TimestampTz`](Value::TimestampTz) and in no particular time zone for
/// [`Timestamp`](Value::Timestamp).
///
/// Materialize stores microseconds and truncates toward negative infinity to them, so connectors
/// pass the upstream's precision through unchanged. Truncating keeps every value in its second,
/// day and year.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp {
    pub seconds: i64,
    /// Below 1,000,000,000.
    pub nanos: u32,
}

/// A PostgreSQL-style interval, whose months, days and microseconds are independent fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Interval {
    pub months: i32,
    pub days: i32,
    pub micros: i64,
}

/// The values of one row, in the order of the table's current row schema (see
/// [`ChangeWriter::schema`](crate::reader::ChangeWriter::schema)).
#[derive(Clone, Debug, PartialEq)]
pub struct Row(pub Vec<Value>);

/// The values of a table's key columns, in the order the table's
/// [`ChangeShape`](crate::catalog::ChangeShape) lists them.
#[derive(Clone, Debug, PartialEq)]
pub struct Key(pub Vec<Value>);
