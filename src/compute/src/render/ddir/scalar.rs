// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Typed lowering of the existing LIR scalar expressions to Corgi graphs.
//!
//! This path may only compile expressions whose evaluation is total on ALL
//! possible input values. A packed-row evaluator may produce an error update
//! even when an expression's result is unused; silently eliding such an error
//! would be incorrect. Do not use sampled input ranges as proofs.

use ddir::embedding::corgi::{
    ArithOp, BinOp, BitOp, Builder, CmpOp, Graph, NumOp, Op, Pred, Shape, Value,
};
use ddir::ir::{Lambda, LinearOp};
use mz_compute_types::plan::scalar::LirScalarExpr;
use mz_expr::{BinaryFunc, SafeMfpPlan, UnaryFunc, VariadicFunc};
use mz_repr::{Datum, ReprColumnType, ReprScalarType};

mod checked;
pub(super) use checked::{compile_checked_mfp, decode_error_column};

/// Physical column representation. Boolean is logically distinct from an
/// integer even though the representation of false/true is 0/1.
pub(super) fn column_shape(ty: &ReprColumnType) -> Result<Shape, String> {
    Range::for_type(&ty.scalar_type)?;
    Ok(if ty.nullable {
        Shape::Sum(vec![Shape::Unit, Shape::Int])
    } else {
        Shape::Int
    })
}

/// Integer bounds proved from the type and already-validated expressions, not
/// from data. i128 holds the sum, difference and product of any pair of i64s.
#[derive(Clone, Copy)]
struct Range {
    lo: i128,
    hi: i128,
}

impl Range {
    fn for_type(ty: &ReprScalarType) -> Result<Self, String> {
        let (lo, hi) = match ty {
            ReprScalarType::Bool => (0, 1),
            ReprScalarType::Int16 => (i16::MIN.into(), i16::MAX.into()),
            ReprScalarType::Int32 => (i32::MIN.into(), i32::MAX.into()),
            ReprScalarType::Int64 => (i64::MIN.into(), i64::MAX.into()),
            other => return Err(format!("unsupported scalar type {other:?}")),
        };
        Ok(Self { lo, hi })
    }

    fn literal(value: i64) -> Self {
        Self {
            lo: value.into(),
            hi: value.into(),
        }
    }

    fn union(self, rhs: Self) -> Self {
        Self {
            lo: self.lo.min(rhs.lo),
            hi: self.hi.max(rhs.hi),
        }
    }

    fn check(self, ty: &ReprScalarType) -> Result<Self, String> {
        let bound = Self::for_type(ty)?;
        if self.lo >= bound.lo && self.hi <= bound.hi {
            Ok(self)
        } else {
            Err(format!("arithmetic may overflow {ty:?}"))
        }
    }

    fn binary(self, rhs: Self, op: BinOp, ty: &ReprScalarType) -> Result<Self, String> {
        let result = match op {
            BinOp::Add => Self {
                lo: self.lo + rhs.lo,
                hi: self.hi + rhs.hi,
            },
            BinOp::Sub => Self {
                lo: self.lo - rhs.hi,
                hi: self.hi - rhs.lo,
            },
            BinOp::Mul => {
                let extremes = [
                    self.lo * rhs.lo,
                    self.lo * rhs.hi,
                    self.hi * rhs.lo,
                    self.hi * rhs.hi,
                ];
                Self {
                    lo: *extremes.iter().min().unwrap(),
                    hi: *extremes.iter().max().unwrap(),
                }
            }
            // Deliberately conservative; division by zero and MIN/-1 must
            // not acquire Corgi's totalized behavior.
            BinOp::Div => return Err("division is not in the total subset".into()),
            // Materialize uses signed remainder, and returns zero for
            // MIN % -1. Corgi implements signed wrapping remainder too.
            BinOp::Rem if rhs.lo > 0 || rhs.hi < 0 => {
                let abs = rhs.lo.abs().max(rhs.hi.abs()) - 1;
                Self {
                    lo: self.lo.min(0).max(-abs),
                    hi: self.hi.max(0).min(abs),
                }
            }
            BinOp::Rem => return Err("divisor may be zero".into()),
        };
        result.check(ty)
    }
}

#[derive(Clone)]
struct Column {
    ty: ReprColumnType,
    range: Range,
}

impl Column {
    fn new(ty: &ReprColumnType) -> Result<Self, String> {
        column_shape(ty)?;
        Ok(Self {
            range: Range::for_type(&ty.scalar_type)?,
            ty: ty.clone(),
        })
    }

    fn nonnull(ty: ReprScalarType, range: Range) -> Self {
        Self {
            ty: ReprColumnType {
                scalar_type: ty,
                nullable: false,
            },
            range,
        }
    }
}

#[derive(Clone)]
struct Slot {
    node: usize,
    column: Column,
}

struct ScalarGraph {
    b: Builder<NumOp>,
    root: usize,
    fields: Vec<Slot>,
}

impl ScalarGraph {
    fn new(columns: &[Column], paths: &[Vec<usize>]) -> Result<Self, String> {
        if columns.len() != paths.len() {
            return Err("scalar input arity and physical paths disagree".into());
        }
        let mut b = Builder::default();
        let root = b.input();
        let fields = columns
            .iter()
            .zip(paths)
            .map(|(column, path)| {
                let node = path.iter().fold(root, |n, &i| b.add(Op::Field(i), vec![n]));
                Slot {
                    node,
                    column: column.clone(),
                }
            })
            .collect();
        Ok(Self { b, root, fields })
    }

    fn literal(&mut self, v: i64) -> usize {
        self.b.add(Op::Lit(Value::i64(vec![v])), vec![self.root])
    }

    fn binary(&mut self, op: impl Into<NumOp>, lhs: usize, rhs: usize) -> usize {
        let pair = self.b.tuple(vec![lhs, rhs]);
        self.b.add(op, vec![pair])
    }

    fn expr(&mut self, expr: &LirScalarExpr) -> Result<Slot, String> {
        use ReprScalarType::*;
        let boolean = |node| Slot {
            node,
            column: Column::nonnull(Bool, Range { lo: 0, hi: 1 }),
        };
        match expr {
            LirScalarExpr::Column(i, _) => self
                .fields
                .get(*i)
                .cloned()
                .ok_or_else(|| format!("column {i} is not available")),
            LirScalarExpr::Literal(Ok(row), ty) => {
                let mut column = Column::new(ty)?;
                let datum = row.unpack_first();
                if datum == Datum::Null && ty.nullable {
                    let node = self.b.add(
                        Op::Lit(Value::sum(
                            vec![0],
                            vec![Value::Unit(1), Value::i64(vec![])],
                        )),
                        vec![self.root],
                    );
                    return Ok(Slot { node, column });
                }
                let value = match (&ty.scalar_type, datum) {
                    (Bool, Datum::True) => 1,
                    (Bool, Datum::False) => 0,
                    (Int16, Datum::Int16(v)) => v.into(),
                    (Int32, Datum::Int32(v)) => v.into(),
                    (Int64, Datum::Int64(v)) => v,
                    _ => return Err(format!("unsupported scalar literal {ty}")),
                };
                column.range = Range::literal(value);
                let node = if ty.nullable {
                    self.b.add(
                        Op::Lit(Value::sum(
                            vec![1],
                            vec![Value::Unit(0), Value::i64(vec![value])],
                        )),
                        vec![self.root],
                    )
                } else {
                    self.literal(value)
                };
                Ok(Slot { node, column })
            }
            LirScalarExpr::Literal(Err(_), _) => Err("error literal".into()),
            LirScalarExpr::CallUnary { func, expr } => {
                let arg = self.expr(expr)?;
                if arg.column.ty.nullable {
                    return Err("nullable scalar function requires checked MFP".into());
                }
                let t = &arg.column.ty.scalar_type;
                let range = arg.column.range;
                match (func, t) {
                    (UnaryFunc::Not(_), Bool) => {
                        let node = self.b.add(
                            CmpOp::RelImm(Pred::Eq, ddir::embedding::corgi::Scalar::Int(0)),
                            vec![arg.node],
                        );
                        Ok(boolean(node))
                    }
                    (UnaryFunc::IsNull(_), _) => Ok(boolean(self.literal(0))),
                    (UnaryFunc::CastInt16ToInt32(_), Int16) => Ok(Slot {
                        node: arg.node,
                        column: Column::nonnull(Int32, range),
                    }),
                    (UnaryFunc::CastInt16ToInt64(_), Int16)
                    | (UnaryFunc::CastInt32ToInt64(_), Int32) => Ok(Slot {
                        node: arg.node,
                        column: Column::nonnull(Int64, range),
                    }),
                    (UnaryFunc::NegInt16(_), Int16)
                    | (UnaryFunc::NegInt32(_), Int32)
                    | (UnaryFunc::NegInt64(_), Int64) => {
                        let range = Range {
                            lo: -range.hi,
                            hi: -range.lo,
                        }
                        .check(t)?;
                        Ok(Slot {
                            node: self.b.add(ArithOp::Neg, vec![arg.node]),
                            column: Column::nonnull(t.clone(), range),
                        })
                    }
                    _ => Err(format!("unsupported unary function {func:?}")),
                }
            }
            LirScalarExpr::CallBinary { func, expr1, expr2 } => {
                let lhs = self.expr(expr1)?;
                let rhs = self.expr(expr2)?;
                if lhs.column.ty.nullable || rhs.column.ty.nullable {
                    return Err("nullable scalar function requires checked MFP".into());
                }
                let t = &lhs.column.ty.scalar_type;
                if t != &rhs.column.ty.scalar_type {
                    return Err("mixed scalar operand types".into());
                }

                // Only integer/Boolean ordering enters this subset. SQL's
                // ordering of other types need not be Corgi structural order.
                let pred = match func {
                    BinaryFunc::Eq(_) => Some(Pred::Eq),
                    BinaryFunc::NotEq(_) => Some(Pred::Ne),
                    BinaryFunc::Lt(_) if *t != Bool => Some(Pred::Lt),
                    BinaryFunc::Lte(_) if *t != Bool => Some(Pred::Le),
                    BinaryFunc::Gt(_) if *t != Bool => Some(Pred::Gt),
                    BinaryFunc::Gte(_) if *t != Bool => Some(Pred::Ge),
                    _ => None,
                };
                if let Some(pred) = pred {
                    let node = self.binary(CmpOp::Rel(pred), lhs.node, rhs.node);
                    return Ok(boolean(node));
                }

                let arith = match (func, t) {
                    (BinaryFunc::AddInt16(_), Int16)
                    | (BinaryFunc::AddInt32(_), Int32)
                    | (BinaryFunc::AddInt64(_), Int64) => Some(BinOp::Add),
                    (BinaryFunc::SubInt16(_), Int16)
                    | (BinaryFunc::SubInt32(_), Int32)
                    | (BinaryFunc::SubInt64(_), Int64) => Some(BinOp::Sub),
                    (BinaryFunc::MulInt16(_), Int16)
                    | (BinaryFunc::MulInt32(_), Int32)
                    | (BinaryFunc::MulInt64(_), Int64) => Some(BinOp::Mul),
                    (BinaryFunc::ModInt16(_), Int16)
                    | (BinaryFunc::ModInt32(_), Int32)
                    | (BinaryFunc::ModInt64(_), Int64) => Some(BinOp::Rem),
                    _ => None,
                };
                if let Some(op) = arith {
                    let range = lhs.column.range.binary(rhs.column.range, op, t)?;
                    let node = self.binary(ArithOp::Bin(op), lhs.node, rhs.node);
                    return Ok(Slot {
                        node,
                        column: Column::nonnull(t.clone(), range),
                    });
                }
                let bits = match (func, t) {
                    (BinaryFunc::BitAndInt16(_), Int16)
                    | (BinaryFunc::BitAndInt32(_), Int32)
                    | (BinaryFunc::BitAndInt64(_), Int64) => BitOp::And,
                    (BinaryFunc::BitOrInt16(_), Int16)
                    | (BinaryFunc::BitOrInt32(_), Int32)
                    | (BinaryFunc::BitOrInt64(_), Int64) => BitOp::Or,
                    (BinaryFunc::BitXorInt16(_), Int16)
                    | (BinaryFunc::BitXorInt32(_), Int32)
                    | (BinaryFunc::BitXorInt64(_), Int64) => BitOp::Xor,
                    _ => return Err(format!("unsupported binary function {func:?}")),
                };
                // Sign-extension commutes with these bitwise operations.
                let range = Range::for_type(t)?;
                let node = self.binary(ArithOp::Bits(bits), lhs.node, rhs.node);
                Ok(Slot {
                    node,
                    column: Column::nonnull(t.clone(), range),
                })
            }
            LirScalarExpr::CallVariadic { func, exprs } => {
                let (op, identity) = match func {
                    VariadicFunc::And(_) => (BitOp::And, 1),
                    VariadicFunc::Or(_) => (BitOp::Or, 0),
                    _ => return Err(format!("unsupported variadic function {func:?}")),
                };
                let mut node = self.literal(identity);
                for e in exprs {
                    let arg = self.expr(e)?;
                    if arg.column.ty.scalar_type != Bool || arg.column.ty.nullable {
                        return Err("boolean operation on non-boolean".into());
                    }
                    node = self.binary(ArithOp::Bits(op), node, arg.node);
                }
                // Materialize's short-circuiting error behavior does not matter:
                // every child has been proved total before it can appear here.
                Ok(boolean(node))
            }
            LirScalarExpr::If { cond, then, els } => {
                let cond = self.expr(cond)?;
                let then = self.expr(then)?;
                let els = self.expr(els)?;
                if cond.column.ty.scalar_type != Bool
                    || cond.column.ty.nullable
                    || then.column.ty != els.column.ty
                {
                    return Err("unsupported conditional operand types".into());
                }
                // As above, eager Select is safe ONLY for this total subset.
                let args = self.b.tuple(vec![cond.node, then.node, els.node]);
                let node = self.b.add(Op::Select, vec![args]);
                Ok(Slot {
                    node,
                    column: Column {
                        ty: then.column.ty,
                        range: then.column.range.union(els.column.range),
                    },
                })
            }
        }
    }

    fn append(&mut self, expr: &LirScalarExpr) -> Result<(), String> {
        let slot = self.expr(expr)?;
        self.fields.push(slot);
        Ok(())
    }

    fn project(
        mut self,
        projection: &[usize],
        output_keys: &[usize],
    ) -> Result<(Graph<NumOp>, Vec<Column>), String> {
        let cols = projection
            .iter()
            .map(|&i| {
                self.fields
                    .get(i)
                    .cloned()
                    .ok_or_else(|| format!("projection of unavailable column {i}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let n = cols.len();
        let mut is_key = vec![false; n];
        let mut keys = Vec::new();
        for &i in output_keys {
            if i >= n || is_key[i] {
                return Err(format!("invalid output key column {i}"));
            }
            is_key[i] = true;
            keys.push(cols[i].node);
        }
        let vals = cols
            .iter()
            .zip(is_key)
            .filter_map(|(col, is_key)| (!is_key).then_some(col.node))
            .collect();
        // The empty product is represented by Unit, a length-carrying
        // witness; a one-field product deliberately retains its wrapper.
        let key = self.b.tuple(keys);
        let val = self.b.tuple(vals);
        let pair = self.b.tuple(vec![key, val]);
        Ok((
            self.b.finish(pair),
            cols.into_iter().map(|c| c.column).collect(),
        ))
    }
}

fn logical_paths(arity: usize) -> Vec<Vec<usize>> {
    (0..arity).map(|i| vec![1, i]).collect()
}

fn input_columns(input: &[ReprColumnType], arity: usize) -> Result<Vec<Column>, String> {
    if input.len() != arity {
        return Err("MFP input arity mismatch".into());
    }
    input.iter().map(Column::new).collect()
}

/// Compile a predicate-free map/project, including a binary join's projection
/// over a triple (key, left value, right value), where physical field paths
/// describe the logical column order.
pub(super) fn compile_projection(
    mfp: &SafeMfpPlan<LirScalarExpr>,
    input: &[ReprColumnType],
    input_paths: &[Vec<usize>],
    output_keys: &[usize],
) -> Result<(Lambda, Vec<ReprColumnType>), String> {
    if !mfp.predicates.is_empty() {
        return Err("filtered join stage projection is unsupported".into());
    }
    let mut graph = ScalarGraph::new(&input_columns(input, mfp.input_arity)?, input_paths)?;
    // Even unused maps must be validated for totality.
    for expr in &mfp.expressions {
        graph.append(expr)?;
    }
    let (graph, cols) = graph.project(&mfp.projection, output_keys)?;
    Ok((
        Lambda::from_graph(graph),
        cols.into_iter().map(|c| c.ty).collect(),
    ))
}

/// Lower the existing MFP predicate schedule. After a map stage the logical
/// fields are stored in the value product with a unit key. The final
/// projection restores the chosen key/value split.
pub(super) fn compile_mfp(
    mfp: &SafeMfpPlan<LirScalarExpr>,
    input: &[ReprColumnType],
    input_paths: &[Vec<usize>],
    output_keys: &[usize],
) -> Result<(Vec<LinearOp>, Vec<ReprColumnType>), String> {
    let mut ops = Vec::new();
    let mut cols = input_columns(input, mfp.input_arity)?;
    let mut paths = input_paths.to_vec();
    let mut appended = 0;

    for (support, predicate) in &mfp.predicates {
        if *support > mfp.input_arity + mfp.expressions.len() {
            return Err("invalid MFP predicate support".into());
        }
        let target = support.saturating_sub(mfp.input_arity);
        if target < appended {
            return Err("MFP predicates out of schedule order".into());
        }
        if target > appended {
            let mut graph = ScalarGraph::new(&cols, &paths)?;
            for expr in &mfp.expressions[appended..target] {
                graph.append(expr)?;
            }
            let all = (0..graph.fields.len()).collect::<Vec<_>>();
            let (graph, projected) = graph.project(&all, &[])?;
            ops.push(LinearOp::Project(Lambda::from_graph(graph)));
            cols = projected;
            paths = logical_paths(cols.len());
            appended = target;
        }

        let mut graph = ScalarGraph::new(&cols, &paths)?;
        let mask = graph.expr(predicate)?;
        if mask.column.ty.scalar_type != ReprScalarType::Bool || mask.column.ty.nullable {
            return Err("MFP predicate is not boolean".into());
        }
        ops.push(LinearOp::Filter(Lambda::from_graph(
            graph.b.finish(mask.node),
        )));
    }

    let mut graph = ScalarGraph::new(&cols, &paths)?;
    for expr in &mfp.expressions[appended..] {
        graph.append(expr)?;
    }
    let (graph, output) = graph.project(&mfp.projection, output_keys)?;
    ops.push(LinearOp::Project(Lambda::from_graph(graph)));
    Ok((ops, output.into_iter().map(|c| c.ty).collect()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ddir::embedding::corgi::{arrange::gather, eval_graph, shape_of};
    use mz_expr::{MapFilterProject, func};

    fn int64() -> ReprColumnType {
        ReprColumnType {
            scalar_type: ReprScalarType::Int64,
            nullable: false,
        }
    }

    fn lit(v: i64) -> LirScalarExpr {
        LirScalarExpr::literal_ok(Datum::Int64(v), ReprScalarType::Int64)
    }

    fn run_ops(mut input: Value, ops: &[LinearOp]) -> Value {
        for op in ops {
            input = match op {
                LinearOp::Project(lambda) => eval_graph(lambda.graph().unwrap(), input),
                LinearOp::Filter(lambda) => {
                    let mask = eval_graph(lambda.graph().unwrap(), input.clone());
                    let mask = mask.as_i64("test bool").unwrap();
                    gather(
                        &input,
                        &mask
                            .iter()
                            .enumerate()
                            .filter_map(|(i, &v)| (v != 0).then_some(i))
                            .collect::<Vec<_>>(),
                    )
                }
                _ => panic!("unexpected scalar op"),
            };
        }
        input
    }

    #[mz_ore::test]
    fn signed_remainder_predicate_and_projection() {
        let rem = LirScalarExpr::column(0).call_binary(lit(7), func::ModInt64);
        let mfp = SafeMfpPlan::from_mfp(MapFilterProject {
            input_arity: 1,
            expressions: vec![rem],
            predicates: vec![(2, LirScalarExpr::column(1).call_binary(lit(0), func::NotEq))],
            projection: vec![0, 1],
        });
        let (ops, schema) = compile_mfp(&mfp, &[int64()], &[vec![1, 0]], &[0]).unwrap();
        assert_eq!(schema, vec![int64(), int64()]);
        let xs = vec![i64::MIN, -14, -8, -1, 0, 1, 7, 8, i64::MAX];
        let retained = xs
            .iter()
            .copied()
            .filter(|x| x % 7 != 0)
            .collect::<Vec<_>>();
        let expected = Value::Prod(vec![
            Value::Prod(vec![Value::i64(retained.clone())]),
            Value::Prod(vec![Value::i64(retained.iter().map(|x| x % 7).collect())]),
        ]);
        let input = Value::Prod(vec![
            Value::Unit(xs.len()),
            Value::Prod(vec![Value::i64(xs)]),
        ]);
        assert_eq!(run_ops(input, &ops), expected);
    }

    #[mz_ore::test]
    fn overflow_refused_even_for_unused_map() {
        let mfp = SafeMfpPlan::from_mfp(MapFilterProject {
            input_arity: 1,
            expressions: vec![LirScalarExpr::column(0).call_binary(lit(1), func::AddInt64)],
            predicates: Vec::new(),
            projection: vec![0],
        });
        let Err(reason) = compile_mfp(&mfp, &[int64()], &[vec![1, 0]], &[]) else {
            panic!("fallible dead map accepted")
        };
        assert!(reason.contains("overflow"), "{reason}");
    }

    #[mz_ore::test]
    fn widening_cast_proves_arithmetic_total() {
        let mfp = SafeMfpPlan::from_mfp(MapFilterProject {
            input_arity: 1,
            expressions: vec![
                LirScalarExpr::column(0)
                    .call_unary(func::CastInt32ToInt64)
                    .call_binary(lit(3), func::MulInt64),
            ],
            predicates: Vec::new(),
            projection: vec![1],
        });
        let input = [ReprColumnType {
            scalar_type: ReprScalarType::Int32,
            nullable: false,
        }];
        let (lambda, output) = compile_projection(&mfp, &input, &[vec![1, 0]], &[0]).unwrap();
        assert_eq!(output, vec![int64()]);
        let graph = lambda.graph().unwrap();
        assert_eq!(
            shape_of(
                graph,
                &Shape::Prod(vec![Shape::Unit, Shape::Prod(vec![Shape::Int])])
            ),
            Ok(Shape::Prod(vec![
                Shape::Prod(vec![Shape::Int]),
                Shape::Unit
            ]))
        );
        let xs = vec![i32::MIN.into(), 0i64, i32::MAX.into()];
        assert_eq!(
            eval_graph(
                graph,
                Value::Prod(vec![
                    Value::Unit(3),
                    Value::Prod(vec![Value::i64(xs.clone())])
                ])
            ),
            Value::Prod(vec![
                Value::Prod(vec![Value::i64(xs.iter().map(|x| x * 3).collect())]),
                Value::Unit(3)
            ])
        );
    }

    #[mz_ore::test]
    fn mixed_logical_physical_join_projection() {
        // Join argument is (key, left values, right values), while the LIR
        // expression references the permutation [left, key, right].
        let mfp = SafeMfpPlan::from_mfp(MapFilterProject {
            input_arity: 3,
            expressions: vec![],
            predicates: vec![],
            projection: vec![2, 1, 0, 2],
        });
        let (lambda, output) = compile_projection(
            &mfp,
            &[int64(), int64(), int64()],
            &[vec![1, 0], vec![0, 0], vec![2, 0]],
            &[1, 0],
        )
        .unwrap();
        assert_eq!(output, vec![int64(); 4]);
        let col = |v| Value::i64(vec![v]);
        let input = Value::Prod(vec![
            Value::Prod(vec![col(100)]),
            Value::Prod(vec![col(200)]),
            Value::Prod(vec![col(300)]),
        ]);
        assert_eq!(
            eval_graph(lambda.graph().unwrap(), input),
            Value::Prod(vec![
                Value::Prod(vec![col(100), col(300)]),
                Value::Prod(vec![col(200), col(300)])
            ])
        );
    }
    #[mz_ore::test]
    fn nullable_projection_retains_native_sum() {
        let ty = ReprColumnType {
            scalar_type: ReprScalarType::Int64,
            nullable: true,
        };
        let mfp = SafeMfpPlan::from_mfp(MapFilterProject::new(1));
        let (lambda, output) = compile_projection(&mfp, &[ty.clone()], &[vec![1, 0]], &[]).unwrap();
        assert_eq!(output, vec![ty]);
        let input = Value::Prod(vec![
            Value::Unit(2),
            Value::Prod(vec![Value::sum(
                vec![0, 1],
                vec![Value::Unit(1), Value::i64(vec![42])],
            )]),
        ]);
        assert_eq!(eval_graph(lambda.graph().unwrap(), input.clone()), input);
    }
}
