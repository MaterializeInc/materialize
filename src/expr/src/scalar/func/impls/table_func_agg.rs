// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeSet;
use std::fmt;
use std::ops::Deref;

use mz_ore::str::separated;
use mz_repr::adt::numeric::{self, NumericAgg};
use mz_repr::{Datum, Diff, Row, RowArena, SqlColumnType};
use serde::{Deserialize, Serialize};

use crate::scalar::func::LazyUnaryFunc;
use crate::{AggregateFunc, Eval, EvalError, MirScalarExpr, TableFunc};

/// Aggregates the rows a table function produces for one input row.
///
/// This is the scalar form of a `Reduce` with an empty key over a `Filter`
/// over a `FlatMap`, for one input row. The argument carries the columns of
/// that row which the nested expressions refer to: the column itself when
/// `captures` is 1, and a record of the columns otherwise.
///
/// The nested expressions are closed. `args` range over the captured columns.
/// `predicates` and `expr` range over the captured columns followed by the
/// output columns of `table_func`.
///
/// When no output row of the table function passes the predicates, the
/// result is [`AggregateFunc::default`]. `aggregate` must be one that
/// [`TableFuncAgg::supports`].
#[derive(
    Ord,
    PartialOrd,
    Clone,
    Debug,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    Hash
)]
pub struct TableFuncAgg<E = MirScalarExpr>(Box<TableFuncAggParts<E>>);

/// The parts of a [`TableFuncAgg`], boxed so that `UnaryFunc` stays small.
#[derive(
    Ord,
    PartialOrd,
    Clone,
    Debug,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    Hash
)]
pub struct TableFuncAggParts<E = MirScalarExpr> {
    pub table_func: TableFunc,
    pub captures: usize,
    pub args: Vec<E>,
    pub predicates: Vec<E>,
    pub aggregate: AggregateFunc,
    pub distinct: bool,
    pub expr: E,
    pub return_ty: SqlColumnType,
}

impl<E> TableFuncAgg<E> {
    /// Boxes `parts`.
    pub fn new(parts: TableFuncAggParts<E>) -> Self {
        TableFuncAgg(Box::new(parts))
    }
}

impl<E> Deref for TableFuncAgg<E> {
    type Target = TableFuncAggParts<E>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<E: Eval> LazyUnaryFunc for TableFuncAgg<E> {
    fn eval<'a>(
        &'a self,
        datums: &[Datum<'a>],
        temp_storage: &'a RowArena,
        a: &'a impl Eval,
    ) -> Result<Datum<'a>, EvalError> {
        // Temporaries live in a scratch arena that is freed on return.
        // `temp_storage` only receives the result, as it outlives the
        // evaluation of the whole input row.
        let scratch = RowArena::new();
        let captured = a.eval(datums, &scratch)?;
        let mut frame: Vec<Datum<'_>> = if self.captures == 1 {
            vec![captured]
        } else {
            captured.unwrap_list().iter().collect()
        };
        let args = self
            .args
            .iter()
            .map(|arg| arg.eval(&frame, &scratch))
            .collect::<Result<Vec<_>, _>>()?;
        let rows: Vec<_> = self.table_func.eval(&args, &scratch)?.collect();

        let mut inputs = Vec::with_capacity(rows.len());
        'rows: for (row, diff) in &rows {
            frame.truncate(self.captures);
            frame.extend(row.iter());
            for predicate in &self.predicates {
                if predicate.eval(&frame, &scratch)? != Datum::True {
                    continue 'rows;
                }
            }
            inputs.push((self.expr.eval(&frame, &scratch)?, *diff));
        }
        if inputs.is_empty() {
            return Ok(self.aggregate.default());
        }

        let distinct: BTreeSet<Row>;
        let inputs = if self.distinct {
            // As in the dataflow, values are distinct by their encoding, which
            // tells `-0.0` from `0.0`.
            distinct = inputs
                .iter()
                .map(|(d, _diff)| Row::pack_slice(&[*d]))
                .collect();
            distinct
                .iter()
                .map(|row| (row.unpack_first(), Diff::ONE))
                .collect()
        } else {
            inputs
        };
        let result = match self.aggregate {
            AggregateFunc::SumNumeric => sum_numeric(inputs),
            _ => self.aggregate.eval(inputs, &scratch),
        };
        Ok(temp_storage.make_datum(|packer| packer.push(result)))
    }

    fn output_sql_type(&self, _input_type: SqlColumnType) -> SqlColumnType {
        self.return_ty.clone()
    }

    fn propagates_nulls(&self) -> bool {
        // A table function that is empty on a null argument still yields the
        // aggregate's default, which for `count` is 0.
        false
    }

    fn introduces_nulls(&self) -> bool {
        self.return_ty.nullable
    }

    fn preserves_uniqueness(&self) -> bool {
        false
    }

    fn inverse(&self) -> Option<crate::UnaryFunc> {
        None
    }

    fn is_monotone(&self) -> bool {
        false
    }

    fn is_eliminable_cast(&self) -> bool {
        false
    }
}

/// Sums numerics as the dataflow's accumulable `Reduce` does: in the wider
/// aggregation context, rounding to the precision of a datum once, at the end.
/// [`AggregateFunc::eval`] rounds after every addition instead.
///
/// TODO: Share the accumulator with `mz_compute::render::reduce`.
fn sum_numeric<'a>(inputs: Vec<(Datum<'a>, Diff)>) -> Datum<'a> {
    let mut cx_agg = numeric::cx_agg();
    let mut sum = NumericAgg::zero();
    let mut empty = true;
    for (datum, diff) in inputs {
        if let Datum::Numeric(n) = datum {
            empty = false;
            let mut n = cx_agg.to_width(n.0);
            cx_agg.mul(&mut n, &NumericAgg::from(diff.into_inner()));
            cx_agg.add(&mut sum, &n);
        }
    }
    if empty {
        Datum::Null
    } else {
        Datum::from(numeric::cx_datum().to_width(sum))
    }
}

impl TableFuncAgg {
    /// Whether this function computes `aggregate` as the dataflow `Reduce`
    /// does. [`AggregateFunc::eval`] sums floats without the `Reduce`'s
    /// fixed-point accumulator and yields NULL on an interval overflow that the
    /// `Reduce` reports. Its float, array and list `min` and `max` keep whichever
    /// of `0` and `-0` comes last, which depends on the element order.
    ///
    /// TODO: Check whether unsigned sums match.
    pub fn supports(aggregate: &AggregateFunc) -> bool {
        use AggregateFunc::*;
        matches!(
            aggregate,
            SumInt16
                | SumInt32
                | SumInt64
                | SumNumeric
                | Count
                | Any
                | All
                | JsonbAgg { .. }
                | JsonbObjectAgg { .. }
                | MapAgg { .. }
                | ArrayConcat { .. }
                | ListConcat { .. }
                | StringAgg { .. }
                | MaxNumeric
                | MaxInt16
                | MaxInt32
                | MaxInt64
                | MaxUInt16
                | MaxUInt32
                | MaxUInt64
                | MaxMzTimestamp
                | MaxBool
                | MaxString
                | MaxDate
                | MaxTimestamp
                | MaxTimestampTz
                | MaxInterval
                | MaxTime
                | MinNumeric
                | MinInt16
                | MinInt32
                | MinInt64
                | MinUInt16
                | MinUInt32
                | MinUInt64
                | MinMzTimestamp
                | MinBool
                | MinString
                | MinDate
                | MinTimestamp
                | MinTimestampTz
                | MinInterval
                | MinTime
        )
    }
}

impl<E> TableFuncAgg<E> {
    /// Writes the function with the given rendering of its aggregate call and
    /// its other nested expressions formatted by `fmt_expr`.
    pub fn fmt_with<'s, D: fmt::Display>(
        &'s self,
        f: &mut fmt::Formatter,
        aggregate: impl fmt::Display,
        fmt_expr: impl Fn(&'s E) -> D,
    ) -> fmt::Result {
        write!(
            f,
            "table_func_agg[{aggregate} over {}({})",
            self.table_func,
            separated(", ", self.args.iter().map(&fmt_expr)),
        )?;
        if !self.predicates.is_empty() {
            let predicates = self.predicates.iter().map(&fmt_expr);
            write!(f, " where {}", separated(" AND ", predicates))?;
        }
        f.write_str("]")
    }

    /// Rebuilds this function with the nested expressions converted to `E2`.
    pub fn try_map_expr<'a, E2: TryFrom<&'a E>>(&'a self) -> Result<TableFuncAgg<E2>, E2::Error> {
        Ok(TableFuncAgg::new(TableFuncAggParts {
            table_func: self.table_func.clone(),
            captures: self.captures,
            args: self
                .args
                .iter()
                .map(E2::try_from)
                .collect::<Result<_, _>>()?,
            predicates: self
                .predicates
                .iter()
                .map(E2::try_from)
                .collect::<Result<_, _>>()?,
            aggregate: self.aggregate.clone(),
            distinct: self.distinct,
            expr: E2::try_from(&self.expr)?,
            return_ty: self.return_ty.clone(),
        }))
    }

    /// Rebuilds this function with the nested expressions converted to `E2`.
    pub fn map_expr<'a, E2: From<&'a E>>(&'a self) -> TableFuncAgg<E2> {
        TableFuncAgg::new(TableFuncAggParts {
            table_func: self.table_func.clone(),
            captures: self.captures,
            args: self.args.iter().map(E2::from).collect(),
            predicates: self.predicates.iter().map(E2::from).collect(),
            aggregate: self.aggregate.clone(),
            distinct: self.distinct,
            expr: E2::from(&self.expr),
            return_ty: self.return_ty.clone(),
        })
    }
}

impl<E> fmt::Display for TableFuncAgg<E> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "table_func_agg[{} over {}]",
            self.aggregate.name(),
            self.table_func
        )
    }
}
