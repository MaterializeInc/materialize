// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! A total order on values, for connectors that keep upstream rows in ordered maps or sort them.

use std::cmp::Ordering;

use crate::types::Value;

impl Value {
    /// Compares by a total order. Values of different variants order by variant, and arrays
    /// compare element by element.
    ///
    /// Floats compare by bit pattern ([`f64::total_cmp`]), so `-0.0` and `0.0` differ and every
    /// NaN equals itself.
    pub fn total_cmp(&self, other: &Value) -> Ordering {
        use Value::*;
        match (self, other) {
            (Null, Null) => Ordering::Equal,
            (Bool(x), Bool(y)) => x.cmp(y),
            (Int16(x), Int16(y)) => x.cmp(y),
            (Int32(x), Int32(y)) => x.cmp(y),
            (Int64(x), Int64(y)) => x.cmp(y),
            (Float32(x), Float32(y)) => x.total_cmp(y),
            (Float64(x), Float64(y)) => x.total_cmp(y),
            (Numeric(x), Numeric(y)) | (Text(x), Text(y)) | (Jsonb(x), Jsonb(y)) => x.cmp(y),
            (Bytes(x), Bytes(y)) => x.cmp(y),
            (Date(x), Date(y)) => x.cmp(y),
            (Time(x), Time(y)) => x.cmp(y),
            (Timestamp(x), Timestamp(y)) | (TimestampTz(x), TimestampTz(y)) => x.cmp(y),
            (Interval(x), Interval(y)) => {
                (x.months, x.days, x.micros).cmp(&(y.months, y.days, y.micros))
            }
            (Uuid(x), Uuid(y)) => x.cmp(y),
            (Array(x), Array(y)) => cmp_slices(x, y),
            _ => rank(self).cmp(&rank(other)),
        }
    }
}

/// Values compared element by element with [`Value::total_cmp`], for example the key of a
/// `BTreeMap` that holds an upstream table's rows by primary key.
#[derive(Clone, Debug)]
pub struct OrderedValues(pub Vec<Value>);

impl PartialEq for OrderedValues {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for OrderedValues {}

impl PartialOrd for OrderedValues {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedValues {
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_slices(&self.0, &other.0)
    }
}

fn cmp_slices(a: &[Value], b: &[Value]) -> Ordering {
    for (i, x) in a.iter().enumerate() {
        let Some(y) = b.get(i) else {
            return Ordering::Greater;
        };
        match x.total_cmp(y) {
            Ordering::Equal => {}
            ordering => return ordering,
        }
    }
    a.len().cmp(&b.len())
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test] // allow(test-attribute)
    fn orders_within_and_across_variants() {
        assert_eq!(Value::Null.total_cmp(&Value::Bool(false)), Ordering::Less);
        assert_eq!(Value::Int64(2).total_cmp(&Value::Int64(10)), Ordering::Less);
        assert_eq!(
            Value::Float64(f64::NAN).total_cmp(&Value::Float64(f64::NAN)),
            Ordering::Equal
        );
        assert_ne!(
            Value::Float64(-0.0).total_cmp(&Value::Float64(0.0)),
            Ordering::Equal
        );
        let short = Value::Array(vec![Value::Int32(1)]);
        let long = Value::Array(vec![Value::Int32(1), Value::Null]);
        assert_eq!(short.total_cmp(&long), Ordering::Less);
    }

    #[test] // allow(test-attribute)
    fn agrees_with_the_validator_order() {
        use crate::types::{Date, Interval, Time, Timestamp};
        use crate::validate::Values;

        let ts = |seconds, nanos| Timestamp { seconds, nanos };
        let interval = |months, days, micros| Interval {
            months,
            days,
            micros,
        };
        let samples = vec![
            Value::Null,
            Value::Bool(false),
            Value::Bool(true),
            Value::Int16(-1),
            Value::Int16(3),
            Value::Int32(-1),
            Value::Int32(3),
            Value::Int64(i64::MIN),
            Value::Int64(3),
            Value::Float32(-0.0),
            Value::Float32(0.0),
            Value::Float32(f32::NAN),
            Value::Float64(f64::NEG_INFINITY),
            Value::Float64(-0.0),
            Value::Float64(0.0),
            Value::Float64(f64::NAN),
            Value::Numeric("1.5".into()),
            Value::Numeric("10".into()),
            Value::Text(String::new()),
            Value::Text("a".into()),
            Value::Text("ab".into()),
            Value::Bytes(vec![]),
            Value::Bytes(vec![0, 1]),
            Value::Date(Date { days: -1 }),
            Value::Date(Date { days: 1 }),
            Value::Time(Time { nanos: 0 }),
            Value::Time(Time { nanos: 1_000 }),
            Value::Timestamp(ts(0, 1)),
            Value::Timestamp(ts(1, 0)),
            Value::TimestampTz(ts(-1, 0)),
            Value::TimestampTz(ts(0, 0)),
            Value::Interval(interval(1, 0, 0)),
            Value::Interval(interval(0, 30, 0)),
            Value::Interval(interval(0, 0, 1)),
            Value::Uuid([0; 16]),
            Value::Uuid([1; 16]),
            Value::Jsonb("{\"a\":1}".into()),
            Value::Jsonb("[]".into()),
            Value::Array(vec![]),
            Value::Array(vec![Value::Int32(1)]),
            Value::Array(vec![Value::Int32(1), Value::Null]),
            Value::Array(vec![Value::Text("a".into())]),
        ];
        for a in &samples {
            for b in &samples {
                assert_eq!(
                    OrderedValues(vec![a.clone()]).cmp(&OrderedValues(vec![b.clone()])),
                    Values(vec![a.clone()]).cmp(&Values(vec![b.clone()])),
                    "{a:?} vs {b:?}"
                );
            }
        }
    }

    #[test] // allow(test-attribute)
    fn ordered_values_key_a_map() {
        let key =
            |id: i64, name: &str| OrderedValues(vec![Value::Int64(id), Value::Text(name.into())]);
        let mut rows = BTreeMap::new();
        rows.insert(key(2, "b"), "second");
        rows.insert(key(1, "z"), "first");
        rows.insert(key(2, "b"), "replaced");
        assert_eq!(
            rows.values().copied().collect::<Vec<_>>(),
            ["first", "replaced"]
        );
    }
}
