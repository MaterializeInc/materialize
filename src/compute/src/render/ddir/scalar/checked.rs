// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Correctness-first MFP kernel for nullable and fallible scalar operations.
//!
//! The simple, total case uses the directly compiled Corgi graph. This
//! deliberately separate path uses the existing scalar evaluator over typed
//! columns (not packed Row). Its purpose is SQL semantic coverage, not yet
//! vectorized checked arithmetic. Its output is an explicit disjoint sum:
//!
//! - Unit = filtered out;
//! - (key, val) = successful row;
//! - List<Int> = canonical protobuf DataflowError bytes.
//!
//! An error is just another incremental update, never a Corgi shape error.
//! A consuming renderer MUST export the error branch with unchanged times
//! and diffs, even for unused outputs.

use std::borrow::Cow;
use std::sync::Arc;

use ddir::embedding::corgi::{Builder, HostKernel, HostOp, NumOp, Op, Shape, Tags, Value};
use ddir::ir::{Lambda, LinearOp};
use mz_compute_types::plan::scalar::LirScalarExpr;
use mz_expr::{BinaryFunc, SafeMfpPlan, UnaryFunc, VariadicFunc};
use mz_proto::{ProtoType, RustType};
use mz_repr::{Datum, ReprColumnType, ReprScalarType, RowArena};
use mz_storage_types::errors::{DataflowError, ProtoDataflowError};
use prost::Message;

use super::column_shape;
use crate::render::errors::DataflowErrorSer;

pub(in crate::render::ddir) struct CheckedMfp {
    pub(in crate::render::ddir) evaluate: Lambda,
    pub(in crate::render::ddir) ok: Vec<LinearOp>,
    pub(in crate::render::ddir) err: Vec<LinearOp>,
    pub(in crate::render::ddir) output: Vec<ReprColumnType>,
}

/// Explicit allowlist. New scalar functions belong here only after establishing
/// that their datum output can be represented and their evaluation is row-local
/// and deterministic. Crucially, this does NOT use could_error() to discard
/// errors, nor use an eager expression graph for lazy and guarded expressions.
fn expression_type(
    expr: &LirScalarExpr,
    cols: &[ReprColumnType],
) -> Result<ReprColumnType, String> {
    use ReprScalarType::*;
    let ty = match expr {
        LirScalarExpr::Column(i, _) => cols
            .get(*i)
            .ok_or_else(|| format!("column {i} is unavailable"))?
            .clone(),
        LirScalarExpr::Literal(value, ty) => {
            if let Ok(row) = value {
                // Also validate the actual literal type. An error literal is
                // intentionally representable, irrespective of nullability.
                datum_to_int(row.unpack_first(), ty)?;
            }
            ty.clone()
        }
        LirScalarExpr::CallUnary { func, expr } => {
            let input = expression_type(expr, cols)?;
            match (func, &input.scalar_type) {
                (UnaryFunc::Not(_), Bool)
                | (UnaryFunc::IsNull(_), _)
                | (UnaryFunc::NegInt16(_), Int16)
                | (UnaryFunc::NegInt32(_), Int32)
                | (UnaryFunc::NegInt64(_), Int64)
                | (UnaryFunc::CastInt16ToInt32(_), Int16)
                | (UnaryFunc::CastInt16ToInt64(_), Int16)
                | (UnaryFunc::CastInt32ToInt64(_), Int32)
                | (UnaryFunc::CastInt64ToInt32(_), Int64)
                | (UnaryFunc::CastInt64ToInt16(_), Int64)
                | (UnaryFunc::CastInt32ToInt16(_), Int32) => func.output_type(input),
                _ => return Err(format!("unsupported checked unary function {func:?}")),
            }
        }
        LirScalarExpr::CallBinary { func, expr1, expr2 } => {
            let a = expression_type(expr1, cols)?;
            let b = expression_type(expr2, cols)?;
            if a.scalar_type != b.scalar_type {
                return Err("mixed checked scalar operand types".into());
            }
            match (func, &a.scalar_type) {
                (BinaryFunc::Eq(_), _)
                | (BinaryFunc::NotEq(_), _)
                | (BinaryFunc::Lt(_), Int16 | Int32 | Int64)
                | (BinaryFunc::Lte(_), Int16 | Int32 | Int64)
                | (BinaryFunc::Gt(_), Int16 | Int32 | Int64)
                | (BinaryFunc::Gte(_), Int16 | Int32 | Int64)
                | (BinaryFunc::AddInt16(_), Int16)
                | (BinaryFunc::AddInt32(_), Int32)
                | (BinaryFunc::AddInt64(_), Int64)
                | (BinaryFunc::SubInt16(_), Int16)
                | (BinaryFunc::SubInt32(_), Int32)
                | (BinaryFunc::SubInt64(_), Int64)
                | (BinaryFunc::MulInt16(_), Int16)
                | (BinaryFunc::MulInt32(_), Int32)
                | (BinaryFunc::MulInt64(_), Int64)
                | (BinaryFunc::DivInt16(_), Int16)
                | (BinaryFunc::DivInt32(_), Int32)
                | (BinaryFunc::DivInt64(_), Int64)
                | (BinaryFunc::ModInt16(_), Int16)
                | (BinaryFunc::ModInt32(_), Int32)
                | (BinaryFunc::ModInt64(_), Int64)
                | (BinaryFunc::BitAndInt16(_), Int16)
                | (BinaryFunc::BitAndInt32(_), Int32)
                | (BinaryFunc::BitAndInt64(_), Int64)
                | (BinaryFunc::BitOrInt16(_), Int16)
                | (BinaryFunc::BitOrInt32(_), Int32)
                | (BinaryFunc::BitOrInt64(_), Int64)
                | (BinaryFunc::BitXorInt16(_), Int16)
                | (BinaryFunc::BitXorInt32(_), Int32)
                | (BinaryFunc::BitXorInt64(_), Int64) => func.output_type(&[a, b]),
                _ => return Err(format!("unsupported checked binary function {func:?}")),
            }
        }
        LirScalarExpr::CallVariadic { func, exprs } => {
            let input = exprs
                .iter()
                .map(|e| expression_type(e, cols))
                .collect::<Result<Vec<_>, _>>()?;
            if !matches!(func, VariadicFunc::And(_) | VariadicFunc::Or(_))
                || input.iter().any(|ty| ty.scalar_type != Bool)
            {
                return Err(format!("unsupported checked variadic function {func:?}"));
            }
            // And/Or are lazy, including their particular choice of error and
            // NULL semantics. SafeMfpPlan evaluates them as before.
            ReprColumnType {
                scalar_type: Bool,
                nullable: input.iter().any(|ty| ty.nullable),
            }
        }
        LirScalarExpr::If { cond, then, els } => {
            let cond = expression_type(cond, cols)?;
            let then = expression_type(then, cols)?;
            let els = expression_type(els, cols)?;
            if cond.scalar_type != Bool || then.scalar_type != els.scalar_type {
                return Err("unsupported checked conditional operand types".into());
            }
            ReprColumnType {
                scalar_type: then.scalar_type,
                nullable: then.nullable || els.nullable,
            }
        }
    };
    column_shape(&ty)?;
    Ok(ty)
}

fn output_types(
    mfp: &SafeMfpPlan<LirScalarExpr>,
    input: &[ReprColumnType],
) -> Result<Vec<ReprColumnType>, String> {
    if input.len() != mfp.input_arity {
        return Err("checked MFP input arity mismatch".into());
    }
    for ty in input {
        column_shape(ty)?;
    }
    let mut cols = input.to_vec();
    let mut appended = 0;

    // Validate references in the same schedule as execution, including all
    // unused map expressions even though some rows may filter early.
    for (support, predicate) in &mfp.predicates {
        if *support > input.len() + mfp.expressions.len() {
            return Err("invalid checked MFP predicate support".into());
        }
        let target = support.saturating_sub(input.len());
        if target < appended {
            return Err("checked MFP predicates out of schedule order".into());
        }
        for expr in &mfp.expressions[appended..target] {
            cols.push(expression_type(expr, &cols)?);
        }
        appended = target;
        if expression_type(predicate, &cols)?.scalar_type != ReprScalarType::Bool {
            return Err("checked MFP predicate is not Boolean".into());
        }
    }
    for expr in &mfp.expressions[appended..] {
        cols.push(expression_type(expr, &cols)?);
    }
    mfp.projection
        .iter()
        .map(|&i| {
            cols.get(i)
                .cloned()
                .ok_or_else(|| format!("checked MFP projects unavailable column {i}"))
        })
        .collect()
}

fn product(shapes: Vec<Shape>) -> Shape {
    if shapes.is_empty() {
        Shape::Unit
    } else {
        Shape::Prod(shapes)
    }
}

fn physical_product(columns: Vec<Value>, count: usize) -> Value {
    if columns.is_empty() {
        Value::Unit(count)
    } else {
        Value::Prod(columns)
    }
}

/// Read directly from Corgi leaves (widen small leaves once per batch). A
/// nullable column has a shared tag vector and a compact values lane, so
/// NULL occupies no dummy integer payload.
struct ReadColumn<'a> {
    tags: Option<&'a Tags>,
    values: Cow<'a, [i64]>,
}

impl<'a> ReadColumn<'a> {
    fn new(value: &'a Value, ty: &ReprColumnType) -> Result<Self, String> {
        let (tags, vals) = if ty.nullable {
            match value {
                Value::Sum(tags, lanes) if lanes.len() == 2 => (Some(tags), &lanes[1]),
                _ => return Err("expected nullable sum".into()),
            }
        } else {
            (None, value)
        };
        Ok(Self {
            tags,
            values: vals.as_i64("Materialize input column")?,
        })
    }

    fn datum(&self, ty: &ReprColumnType, index: usize) -> Result<Datum<'static>, String> {
        let offset = match self.tags {
            Some(tags) if tags.tag_at(index) == 0 => return Ok(Datum::Null),
            Some(tags) => tags.offset_at(index),
            None => index,
        };
        let value = self.values[offset];
        Ok(match &ty.scalar_type {
            ReprScalarType::Int16 => {
                Datum::Int16(i16::try_from(value).map_err(|_| "invalid smallint column value")?)
            }
            ReprScalarType::Int32 => {
                Datum::Int32(i32::try_from(value).map_err(|_| "invalid integer column value")?)
            }
            ReprScalarType::Int64 => Datum::Int64(value),
            ReprScalarType::Bool if value == 0 => Datum::False,
            ReprScalarType::Bool if value == 1 => Datum::True,
            other => return Err(format!("invalid value for {other:?}")),
        })
    }
}

fn datum_to_int(datum: Datum<'_>, ty: &ReprColumnType) -> Result<Option<i64>, String> {
    Ok(Some(match (&ty.scalar_type, datum) {
        (_, Datum::Null) if ty.nullable => return Ok(None),
        (ReprScalarType::Int16, Datum::Int16(v)) => v.into(),
        (ReprScalarType::Int32, Datum::Int32(v)) => v.into(),
        (ReprScalarType::Int64, Datum::Int64(v)) => v,
        (ReprScalarType::Bool, Datum::True) => 1,
        (ReprScalarType::Bool, Datum::False) => 0,
        _ => return Err(format!("scalar value does not agree with type {ty}")),
    }))
}

fn write_column(vals: Vec<Option<i64>>, ty: &ReprColumnType) -> Result<Value, String> {
    if ty.nullable {
        let tags = vals
            .iter()
            .map(|val| usize::from(val.is_some()))
            .collect::<Vec<_>>();
        let nulls = tags.iter().filter(|&&t| t == 0).count();
        Ok(Value::sum(
            tags,
            vec![Value::Unit(nulls), Value::int(vals.into_iter().flatten())],
        ))
    } else {
        let vals = vals
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or("NULL returned for nonnullable scalar")?;
        Ok(Value::int(vals.into_iter()))
    }
}

struct Evaluate {
    mfp: SafeMfpPlan<LirScalarExpr>,
    input: Vec<ReprColumnType>,
    output: Vec<ReprColumnType>,
    keys: Vec<usize>,
    vals: Vec<usize>,
    input_shape: Shape,
    output_shape: Shape,
}

impl HostKernel for Evaluate {
    fn name(&self) -> &str {
        "materialize_checked_mfp"
    }

    fn input(&self) -> &Shape {
        &self.input_shape
    }

    fn output(&self) -> &Shape {
        &self.output_shape
    }

    fn eval(&self, input: Value) -> Result<Value, String> {
        let count = input.len();
        let cols = match &input {
            Value::Prod(cols) => cols.as_slice(),
            Value::Unit(_) if self.input.is_empty() => &[],
            _ => return Err("checked MFP expects a product of logical fields".into()),
        };
        let cols = cols
            .iter()
            .zip(&self.input)
            .map(|(val, ty)| ReadColumn::new(val, ty))
            .collect::<Result<Vec<_>, _>>()?;

        let mut tags = Vec::with_capacity(count);
        let mut out = vec![Vec::new(); self.output.len()];
        let mut error_ends = Vec::new();
        let mut error_bytes = Vec::new();
        let mut successes = 0;
        let mut filtered = 0;
        let arena = RowArena::new();
        let mut datums = Vec::with_capacity(self.input.len() + self.mfp.expressions.len());
        for row in 0..count {
            datums.clear();
            for (col, ty) in cols.iter().zip(&self.input) {
                datums.push(col.datum(ty, row)?);
            }

            // The existing MFP evaluator preserves its predicate schedule,
            // and scalar evaluation preserves lazy If/And/Or. The iterator
            // returns datums directly, without packing/unpacking a Row.
            match self.mfp.evaluate_iter(&mut datums, &arena) {
                Ok(None) => {
                    tags.push(0);
                    filtered += 1;
                }
                Ok(Some(values)) => {
                    for ((datum, ty), col) in values.zip(&self.output).zip(&mut out) {
                        col.push(datum_to_int(datum, ty)?);
                    }
                    tags.push(1);
                    successes += 1;
                }
                Err(err) => {
                    tags.push(2);
                    let bytes = DataflowError::from(err).into_proto().encode_to_vec();
                    error_bytes.extend(bytes);
                    error_ends.push(error_bytes.len());
                }
            }
        }

        let out = out
            .into_iter()
            .zip(&self.output)
            .map(|(vals, ty)| write_column(vals, ty))
            .collect::<Result<Vec<_>, _>>()?;
        let key = physical_product(
            self.keys.iter().map(|&i| out[i].clone()).collect(),
            successes,
        );
        let val = physical_product(
            self.vals.iter().map(|&i| out[i].clone()).collect(),
            successes,
        );
        let errors = Value::List(error_ends.into(), Box::new(Value::u8(error_bytes)));
        Ok(Value::sum(
            tags,
            vec![Value::Unit(filtered), Value::Prod(vec![key, val]), errors],
        ))
    }
}

#[derive(Clone, Copy)]
enum LaneOp {
    Mask,
    Extract,
}

struct Lane {
    input: Shape,
    output: Shape,
    tag: usize,
    op: LaneOp,
}

impl HostKernel for Lane {
    fn name(&self) -> &str {
        match self.op {
            LaneOp::Mask => "materialize_outcome_mask",
            LaneOp::Extract => "materialize_outcome_extract",
        }
    }

    fn input(&self) -> &Shape {
        &self.input
    }

    fn output(&self) -> &Shape {
        &self.output
    }

    fn eval(&self, input: Value) -> Result<Value, String> {
        let Value::Sum(tags, mut lanes) = input else {
            return Err("checked MFP outcome sum expected".into());
        };
        match self.op {
            LaneOp::Mask => Ok(Value::u8(
                (0..tags.len())
                    .map(|i| u8::from(tags.tag_at(i) == self.tag))
                    .collect(),
            )),
            LaneOp::Extract => {
                // Filter has already selected exactly this lane. Returning a
                // different number of rows here would lose timestamps/diffs.
                if lanes[self.tag].len() != tags.len() {
                    return Err("attempted to extract mixed MFP outcomes".into());
                }
                Ok(lanes.swap_remove(self.tag))
            }
        }
    }
}

fn branch(shape: &Shape, lane: Shape, tag: usize, err: bool) -> Vec<LinearOp> {
    let mk = |op, output| {
        let mut b = Builder::<NumOp>::default();
        let root = b.input();
        let sum = b.add(Op::Field(1), vec![root]);
        let node = b.add(
            NumOp::Host(HostOp(Arc::new(Lane {
                input: shape.clone(),
                output,
                tag,
                op,
            }))),
            vec![sum],
        );
        (b, node)
    };
    let (b, mask) = mk(LaneOp::Mask, Shape::Int);
    let filter = LinearOp::Filter(Lambda::from_graph(b.finish(mask)));
    let (mut b, mut node) = mk(LaneOp::Extract, lane);
    if err {
        let unit = b.tuple(vec![]);
        node = b.tuple(vec![unit, node]);
    }
    let projection = LinearOp::Project(Lambda::from_graph(b.finish(node)));
    vec![filter, projection]
}

/// Lower nullable/checked MFPs whose scalars are in the explicit allowlist.
/// The caller must install BOTH returned branches and carry forward all
/// existing error streams as well. Never call this from a join closure: the
/// existing join-stage error multiplicity semantics require extra care.
pub(in crate::render::ddir) fn compile_checked_mfp(
    mfp: &SafeMfpPlan<LirScalarExpr>,
    input: &[ReprColumnType],
    input_paths: &[Vec<usize>],
    output_keys: &[usize],
) -> Result<CheckedMfp, String> {
    if input.len() != input_paths.len() {
        return Err("checked MFP physical path arity mismatch".into());
    }
    let output = output_types(mfp, input)?;
    let mut is_key = vec![false; output.len()];
    for &i in output_keys {
        if i >= output.len() || is_key[i] {
            return Err("invalid checked MFP output key".into());
        }
        is_key[i] = true;
    }
    let keys = output_keys.to_vec();
    let vals = (0..output.len())
        .filter(|&i| !is_key[i])
        .collect::<Vec<_>>();
    let shapes = |ids: &[usize]| -> Result<Shape, String> {
        Ok(product(
            ids.iter()
                .map(|&i| column_shape(&output[i]))
                .collect::<Result<Vec<_>, _>>()?,
        ))
    };
    let ok = Shape::Prod(vec![shapes(&keys)?, shapes(&vals)?]);
    let err = Shape::List(Box::new(Shape::Int));
    let sum = Shape::Sum(vec![Shape::Unit, ok.clone(), err.clone()]);
    let input_shape = product(
        input
            .iter()
            .map(column_shape)
            .collect::<Result<Vec<_>, _>>()?,
    );

    let mut b = Builder::<NumOp>::default();
    let root = b.input();
    let cols = input_paths
        .iter()
        .map(|path| path.iter().fold(root, |n, &i| b.add(Op::Field(i), vec![n])))
        .collect();
    let data = b.tuple(cols);
    let eval = b.add(
        NumOp::Host(HostOp(Arc::new(Evaluate {
            mfp: mfp.clone(),
            input: input.to_vec(),
            output: output.clone(),
            keys,
            vals,
            input_shape,
            output_shape: sum.clone(),
        }))),
        vec![data],
    );
    let unit = b.tuple(vec![]);
    let pair = b.tuple(vec![unit, eval]);
    Ok(CheckedMfp {
        evaluate: Lambda::from_graph(b.finish(pair)),
        ok: branch(&sum, ok, 1, false),
        err: branch(&sum, err, 2, true),
        output,
    })
}

/// The error branch is a unit key and a bare byte list as its value.
/// No stringify/parse round trip: decode the canonical DataflowError proto
/// bytes, exactly the encoding used by the legacy renderer.
pub(in crate::render::ddir) fn decode_error_column(value: &Value, row: usize) -> DataflowErrorSer {
    let Value::List(bounds, bytes) = value else {
        panic!("invalid DDIR error export")
    };
    // Bounds::span is private, so use the public one-row gather: this occurs
    // only on the (typically very rare) error path.
    let _ = (bounds, bytes);
    let val = ddir::embedding::corgi::arrange::gather(value, &[row]);
    let (_, bytes) = val.into_list("DDIR error bytes").expect("validated shape");
    let raw = bytes.as_i64("DDIR error bytes").expect("validated shape");
    let raw = raw
        .iter()
        .copied()
        .map(|v| u8::try_from(v).expect("error payload is bytes"))
        .collect::<Vec<_>>();
    let proto = ProtoDataflowError::decode(raw.as_slice()).expect("canonical MFP error proto");
    let error: DataflowError = proto.into_rust().expect("canonical MFP error");
    DataflowErrorSer::from(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ddir::embedding::corgi::{arrange::gather, eval_graph, shape_of};
    use mz_expr::{MapFilterProject, func};

    fn bigint(nullable: bool) -> ReprColumnType {
        ReprColumnType {
            scalar_type: ReprScalarType::Int64,
            nullable,
        }
    }

    fn lit(v: i64) -> LirScalarExpr {
        LirScalarExpr::literal_ok(Datum::Int64(v), ReprScalarType::Int64)
    }

    fn input(values: &[Option<i64>], divisors: &[Option<i64>]) -> Value {
        Value::Prod(vec![
            Value::Unit(values.len()),
            Value::Prod(vec![
                write_column(values.to_vec(), &bigint(true)).unwrap(),
                write_column(divisors.to_vec(), &bigint(true)).unwrap(),
            ]),
        ])
    }

    fn run_branch(mut val: Value, ops: &[LinearOp]) -> Value {
        for op in ops {
            val = match op {
                LinearOp::Project(lambda) => eval_graph(lambda.graph().unwrap(), val),
                LinearOp::Filter(lambda) => {
                    let mask = eval_graph(lambda.graph().unwrap(), val.clone());
                    let mask = mask.as_i64("predicate").unwrap();
                    gather(
                        &val,
                        &mask
                            .iter()
                            .enumerate()
                            .filter_map(|(i, x)| (*x != 0).then_some(i))
                            .collect::<Vec<_>>(),
                    )
                }
                _ => panic!("unexpected branch op"),
            }
        }
        val
    }

    fn compile_division(guard: bool) -> CheckedMfp {
        let div = LirScalarExpr::column(0).call_binary(LirScalarExpr::column(1), func::DivInt64);
        let predicate = LirScalarExpr::column(1).call_binary(lit(0), func::NotEq);
        let mfp = SafeMfpPlan::from_mfp(MapFilterProject {
            input_arity: 2,
            expressions: vec![div],
            predicates: if guard { vec![(2, predicate)] } else { vec![] },
            projection: vec![2],
        });
        compile_checked_mfp(
            &mfp,
            &[bigint(true), bigint(true)],
            &[vec![1, 0], vec![1, 1]],
            &[],
        )
        .unwrap()
    }

    #[mz_ore::test]
    fn checked_nullable_division_and_error_exports() {
        // 12/3 = 4, NULL/0 = NULL, 12/0 = error, 12/NULL = NULL.
        // Use the real LIR evaluator as the semantics, not an invented
        // divide-by-zero rule. NULL operand suppresses this binary error.
        let plan = compile_division(false);
        assert_eq!(plan.output, vec![bigint(true)]);
        let input = input(
            &[Some(12), None, Some(12), Some(12)],
            &[Some(3), Some(0), Some(0), None],
        );
        let expr = plan.evaluate.graph().unwrap();
        assert!(shape_of(expr, &ddir::embedding::corgi::shape_of_value(&input)).is_ok());
        let result = eval_graph(expr, input);
        let ok = run_branch(result.clone(), &plan.ok);
        assert_eq!(
            ok,
            Value::Prod(vec![
                Value::Unit(3),
                Value::Prod(vec![
                    write_column(vec![Some(4), None, None], &bigint(true)).unwrap()
                ])
            ])
        );
        let err = run_branch(result, &plan.err)
            .into_prod("error pair")
            .unwrap();
        assert_eq!(err[0], Value::Unit(1));
        assert_eq!(
            decode_error_column(&err[1], 0),
            DataflowErrorSer::from(mz_expr::EvalError::DivisionByZero)
        );
    }

    #[mz_ore::test]
    fn guarded_division_preserves_mfp_predicate_schedule() {
        let plan = compile_division(true);
        let result = eval_graph(
            plan.evaluate.graph().unwrap(),
            input(&[Some(12), Some(12), Some(12)], &[Some(0), Some(3), None]),
        );
        let ok = run_branch(result.clone(), &plan.ok);
        assert_eq!(
            ok,
            Value::Prod(vec![
                Value::Unit(1),
                Value::Prod(vec![write_column(vec![Some(4)], &bigint(true)).unwrap()])
            ])
        );
        assert_eq!(run_branch(result, &plan.err).len(), 0);
    }

    #[mz_ore::test]
    fn checked_retractions_match_by_error_identity() {
        // The same input error in different batches must serialize to
        // exactly the same dataflow error, so a negative update retracts it.
        let plan = compile_division(false);
        let error_for_batch = |xs: &[Option<i64>], ys: &[Option<i64>]| {
            let result = eval_graph(plan.evaluate.graph().unwrap(), input(xs, ys));
            let err = run_branch(result, &plan.err).into_prod("errors").unwrap();
            assert_eq!(err[1].len(), 1);
            decode_error_column(&err[1], 0)
        };
        let insert = error_for_batch(&[Some(12), Some(10)], &[Some(3), Some(0)]);
        let retract = error_for_batch(&[Some(10)], &[Some(0)]);
        assert_eq!(insert, retract);
        let mut errors = std::collections::BTreeMap::<DataflowErrorSer, i64>::new();
        *errors.entry(insert).or_default() += 1;
        *errors.entry(retract).or_default() -= 1;
        errors.retain(|_, diff| *diff != 0);
        assert!(errors.is_empty());
    }
}
