// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Random upstream transactions for the conformance checks.
//!
//! Values stay in ranges any upstream accepts and round-trips: no NaN or infinities, no null array
//! elements, timestamps at microsecond precision. Connector tests cover extreme values themselves.
//! Key values come from a small space so that transactions update and delete existing rows, and
//! sometimes write one key twice.

use std::collections::BTreeMap;

use crate::catalog::{ChangeShape, Column, TableDesc, TableRef};
use crate::order::OrderedValues;
use crate::reader::ChangeKind;
use crate::testkit::Mutation;
use crate::testkit::rng::Rng;
use crate::types::{DataType, Date, Interval, Key, Row, Time, Timestamp, Value};

pub(crate) struct Workload {
    tables: Vec<TableDesc>,
    key_space: u64,
    max_mutations: u64,
}

impl Workload {
    /// A workload over the tables of `tables` whose every column it can generate values for.
    pub(crate) fn new(tables: &[TableDesc], key_space: u64, max_mutations: usize) -> Self {
        let mut probe = Rng::new(0);
        let tables = tables
            .iter()
            .filter(|t| {
                let key = key_columns(&t.shape);
                t.columns.iter().enumerate().all(|(i, column)| {
                    if key.contains(&i) {
                        key_value(&column.ty, 0).is_some()
                    } else {
                        column.nullable || random_value(&column.ty, &mut probe).is_some()
                    }
                })
            })
            .cloned()
            .collect();
        Workload {
            tables,
            // Every key type, `Int16` included, has this many distinct values.
            key_space: key_space.clamp(1, 1 << 15),
            max_mutations: u64::try_from(max_mutations.max(1)).expect("usize fits u64"),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    /// One transaction against tables whose current contents are `truth`.
    pub(crate) fn transaction(
        &self,
        rng: &mut Rng,
        truth: &BTreeMap<TableRef, Vec<Row>>,
    ) -> Vec<Mutation> {
        let mut models: BTreeMap<TableRef, Vec<Row>> = BTreeMap::new();
        let mut txn = vec![];
        let count = 1 + rng.below(self.max_mutations);
        for _ in 0..count {
            let table = &self.tables[rng.index(self.tables.len())];
            let rows = models
                .entry(table.reference.clone())
                .or_insert_with(|| truth.get(&table.reference).cloned().unwrap_or_default());
            let mut push = |kind: ChangeKind, rows: &mut Vec<Row>| {
                apply(table, rows, &kind);
                txn.push(Mutation {
                    table: table.clone(),
                    kind,
                });
            };
            let k = rng.below(self.key_space);
            match &table.shape {
                ChangeShape::Upsert { key } => {
                    let key_values = OrderedValues(key_of(table, k));
                    let exists = rows.iter().any(|r| project(r, key) == key_values);
                    if (exists && rng.one_in(3)) || (!exists && rng.one_in(10)) {
                        push(ChangeKind::Delete(Key(key_values.0)), rows);
                    } else {
                        push(ChangeKind::Upsert(row(table, k, rng)), rows);
                        if rng.one_in(4) {
                            push(ChangeKind::Upsert(row(table, k, rng)), rows);
                        }
                    }
                }
                ChangeShape::Differential { key: Some(key) } => {
                    let key_values = OrderedValues(key_of(table, k));
                    match rows.iter().find(|r| project(r, key) == key_values).cloned() {
                        Some(old) => {
                            push(ChangeKind::Retract(old), rows);
                            if !rng.one_in(3) {
                                push(ChangeKind::Insert(row(table, k, rng)), rows);
                            }
                        }
                        None => push(ChangeKind::Insert(row(table, k, rng)), rows),
                    }
                }
                ChangeShape::Differential { key: None } => {
                    if !rows.is_empty() && rng.one_in(3) {
                        let old = rows[rng.index(rows.len())].clone();
                        push(ChangeKind::Retract(old), rows);
                    } else {
                        push(ChangeKind::Insert(row(table, k, rng)), rows);
                    }
                }
            }
        }
        txn
    }

    /// Transactions for one offset whose order matters: if there is an `Upsert` table, the first
    /// upserts one of its keys and the last deletes it.
    pub(crate) fn tie(
        &self,
        rng: &mut Rng,
        truth: &BTreeMap<TableRef, Vec<Row>>,
    ) -> Vec<Vec<Mutation>> {
        let mut model = truth.clone();
        let upsert = self
            .tables
            .iter()
            .find(|t| matches!(t.shape, ChangeShape::Upsert { .. }));
        let k = rng.below(self.key_space);
        let mut first = self.transaction(rng, &model);
        if let Some(table) = upsert {
            first.push(Mutation {
                table: table.clone(),
                kind: ChangeKind::Upsert(row(table, k, rng)),
            });
        }
        for mutation in &first {
            let rows = model.entry(mutation.table.reference.clone()).or_default();
            apply(&mutation.table, rows, &mutation.kind);
        }
        let mut last = self.transaction(rng, &model);
        if let Some(table) = upsert {
            last.push(Mutation {
                table: table.clone(),
                kind: ChangeKind::Delete(Key(key_of(table, k))),
            });
        }
        vec![first, last]
    }

    /// A transaction that writes a new row to the first table, replacing the row with its key if
    /// the table is keyed.
    pub(crate) fn row_write(
        &self,
        rng: &mut Rng,
        truth: &BTreeMap<TableRef, Vec<Row>>,
    ) -> Vec<Mutation> {
        let table = &self.tables[0];
        let k = rng.below(self.key_space);
        let mut txn = vec![];
        let mut push = |kind| {
            txn.push(Mutation {
                table: table.clone(),
                kind,
            })
        };
        match &table.shape {
            ChangeShape::Upsert { .. } => push(ChangeKind::Upsert(row(table, k, rng))),
            ChangeShape::Differential { key } => {
                let key_values = OrderedValues(key_of(table, k));
                let old = key.as_ref().and_then(|key| {
                    truth
                        .get(&table.reference)?
                        .iter()
                        .find(|r| project(r, key) == key_values)
                });
                if let Some(old) = old {
                    push(ChangeKind::Retract(old.clone()));
                }
                push(ChangeKind::Insert(row(table, k, rng)));
            }
        }
        txn
    }
}

/// The sorted contents of `descs` after `txn`, given their contents `truth`.
pub(crate) fn applied(
    descs: &[TableDesc],
    truth: Vec<Vec<OrderedValues>>,
    txn: &[Mutation],
) -> Vec<Vec<OrderedValues>> {
    let mut tables: Vec<Vec<Row>> = truth
        .into_iter()
        .map(|rows| rows.into_iter().map(|v| Row(v.0)).collect())
        .collect();
    for mutation in txn {
        if let Some(i) = descs
            .iter()
            .position(|d| d.reference == mutation.table.reference)
        {
            apply(&descs[i], &mut tables[i], &mutation.kind);
        }
    }
    tables
        .into_iter()
        .map(|rows| {
            let mut rows: Vec<OrderedValues> =
                rows.into_iter().map(|r| OrderedValues(r.0)).collect();
            rows.sort();
            rows
        })
        .collect()
}

fn key_columns(shape: &ChangeShape) -> Vec<usize> {
    match shape {
        ChangeShape::Upsert { key } => key.clone(),
        ChangeShape::Differential { key } => key.clone().unwrap_or_default(),
    }
}

fn key_of(table: &TableDesc, k: u64) -> Vec<Value> {
    key_columns(&table.shape)
        .iter()
        .map(|&i| key_value(&table.columns[i].ty, k).expect("checked by Workload::new"))
        .collect()
}

fn project(row: &Row, key: &[usize]) -> OrderedValues {
    OrderedValues(key.iter().map(|&i| row.0[i].clone()).collect())
}

fn row(table: &TableDesc, k: u64, rng: &mut Rng) -> Row {
    let key = key_columns(&table.shape);
    Row(table
        .columns
        .iter()
        .enumerate()
        .map(|(i, column)| {
            if key.contains(&i) {
                key_value(&column.ty, k).expect("checked by Workload::new")
            } else {
                nullable_value(column, rng)
            }
        })
        .collect())
}

/// Mirrors the mutation on the transaction's working copy of a table.
fn apply(table: &TableDesc, rows: &mut Vec<Row>, kind: &ChangeKind) {
    let position = |rows: &[Row], target: &OrderedValues, columns: &[usize]| {
        rows.iter().position(|r| &project(r, columns) == target)
    };
    match (&table.shape, kind) {
        (ChangeShape::Upsert { key }, ChangeKind::Upsert(row)) => {
            if let Some(i) = position(rows, &project(row, key), key) {
                rows.remove(i);
            }
            rows.push(row.clone());
        }
        (ChangeShape::Upsert { key }, ChangeKind::Delete(values)) => {
            if let Some(i) = position(rows, &OrderedValues(values.0.clone()), key) {
                rows.remove(i);
            }
        }
        (_, ChangeKind::Insert(row)) => rows.push(row.clone()),
        (_, ChangeKind::Retract(row)) => {
            let all: Vec<usize> = (0..table.columns.len()).collect();
            if let Some(i) = position(rows, &project(row, &all), &all) {
                rows.remove(i);
            }
        }
        _ => {}
    }
}

fn nullable_value(column: &Column, rng: &mut Rng) -> Value {
    if column.nullable && rng.one_in(5) {
        return Value::Null;
    }
    random_value(&column.ty, rng).unwrap_or(Value::Null)
}

/// A value of type `ty` determined by `k`, so equal `k`s give equal keys.
fn key_value(ty: &DataType, k: u64) -> Option<Value> {
    let small = i32::try_from(k).ok()?;
    Some(match ty {
        DataType::Bool => Value::Bool(k % 2 == 1),
        DataType::Int16 => Value::Int16(i16::try_from(k).ok()?),
        DataType::Int32 => Value::Int32(small),
        DataType::Int64 => Value::Int64(i64::from(small)),
        DataType::Float32 => Value::Float32(f32::from(i16::try_from(k).ok()?)),
        DataType::Float64 => Value::Float64(f64::from(small)),
        DataType::Numeric { .. } => Value::Numeric(k.to_string()),
        DataType::Text => Value::Text(format!("k{k}")),
        DataType::Bytes => Value::Bytes(k.to_be_bytes().to_vec()),
        DataType::Date => Value::Date(Date { days: small }),
        DataType::Time => Value::Time(Time {
            nanos: (k % 86_400) * 1_000_000_000,
        }),
        DataType::Timestamp => Value::Timestamp(Timestamp {
            seconds: 1_600_000_000 + i64::from(small),
            nanos: 0,
        }),
        DataType::TimestampTz => Value::TimestampTz(Timestamp {
            seconds: 1_600_000_000 + i64::from(small),
            nanos: 0,
        }),
        DataType::Interval => Value::Interval(Interval {
            months: 0,
            days: small,
            micros: 0,
        }),
        DataType::Uuid => {
            let mut bytes = [0; 16];
            bytes[8..].copy_from_slice(&k.to_be_bytes());
            Value::Uuid(bytes)
        }
        DataType::Jsonb => Value::Jsonb(format!("{{\"k\":{k}}}")),
        DataType::Array(element) => Value::Array(vec![key_value(element, k)?]),
        DataType::Unsupported { .. } => return None,
    })
}

/// A number in `-range/2..range/2`.
fn signed(rng: &mut Rng, range: u64) -> i64 {
    let half = i64::try_from(range / 2).expect("small range");
    i64::try_from(rng.below(range)).expect("small range") - half
}

/// A random non-null value of type `ty`, or `None` for unsupported types. [`Upstream`] documents
/// the range of values for connector authors.
///
/// [`Upstream`]: crate::testkit::Upstream
fn random_value(ty: &DataType, rng: &mut Rng) -> Option<Value> {
    Some(match ty {
        DataType::Bool => Value::Bool(rng.one_in(2)),
        DataType::Int16 => Value::Int16(i16::try_from(signed(rng, 2_000)).expect("in range")),
        DataType::Int32 => Value::Int32(i32::try_from(signed(rng, 2_000_000)).expect("in range")),
        DataType::Int64 => Value::Int64(signed(rng, 2_000_000_000_000)),
        // Quarters are exact in binary floating point.
        DataType::Float32 => {
            Value::Float32(f32::from(i16::try_from(signed(rng, 4_000)).expect("in range")) / 4.0)
        }
        DataType::Float64 => Value::Float64(
            f64::from(i32::try_from(signed(rng, 4_000_000)).expect("in range")) / 4.0,
        ),
        DataType::Numeric { scale, .. } => {
            let whole = signed(rng, 20_000);
            if *scale == Some(0) {
                Value::Numeric(whole.to_string())
            } else {
                Value::Numeric(format!("{whole}.{}", 1 + rng.below(9)))
            }
        }
        DataType::Text => {
            let len = rng.below(8);
            Value::Text(
                (0..len)
                    .map(|_| char::from(b'a' + u8::try_from(rng.below(26)).expect("below 26")))
                    .collect(),
            )
        }
        DataType::Bytes => {
            let len = rng.below(8);
            Value::Bytes(
                (0..len)
                    .map(|_| u8::try_from(rng.below(256)).expect("below 256"))
                    .collect(),
            )
        }
        DataType::Date => Value::Date(Date {
            days: i32::try_from(rng.below(40_000)).expect("in range"),
        }),
        DataType::Time => Value::Time(Time {
            nanos: rng.below(86_400_000_000) * 1_000,
        }),
        DataType::Timestamp | DataType::TimestampTz => {
            let ts = Timestamp {
                seconds: i64::try_from(rng.below(2_000_000_000)).expect("in range"),
                nanos: u32::try_from(rng.below(1_000_000) * 1_000).expect("in range"),
            };
            if *ty == DataType::Timestamp {
                Value::Timestamp(ts)
            } else {
                Value::TimestampTz(ts)
            }
        }
        DataType::Interval => Value::Interval(Interval {
            months: i32::try_from(rng.below(24)).expect("in range"),
            days: i32::try_from(rng.below(60)).expect("in range"),
            micros: i64::try_from(rng.below(1_000_000_000)).expect("in range"),
        }),
        DataType::Uuid => {
            let mut bytes = [0; 16];
            bytes[..8].copy_from_slice(&rng.next().to_be_bytes());
            bytes[8..].copy_from_slice(&rng.next().to_be_bytes());
            Value::Uuid(bytes)
        }
        DataType::Jsonb => Value::Jsonb(format!("{{\"a\":{}}}", rng.below(100))),
        DataType::Array(element) => {
            let len = rng.below(3);
            let mut values = vec![];
            for _ in 0..len {
                values.push(random_value(element, rng)?);
            }
            Value::Array(values)
        }
        DataType::Unsupported { .. } => return None,
    })
}
