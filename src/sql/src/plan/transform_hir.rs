// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Transformations of SQL IR, before decorrelation.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;
use std::{iter, mem};

use itertools::Itertools;
use mz_expr::WindowFrame;
use mz_expr::func::variadic::RecordCreate;
use mz_expr::func::{TableFuncAgg, TableFuncAggParts};
use mz_expr::visit::{Visit, VisitChildren};
use mz_expr::{ColumnOrder, UnaryFunc, VariadicFunc};
use mz_ore::stack::{RecursionLimitError, maybe_grow};
use mz_repr::{ColumnName, ReprColumnType, SqlColumnType, SqlRelationType, SqlScalarType};

use crate::plan::hir::{
    AbstractExpr, AggregateFunc, AggregateWindowExpr, ColumnRef, HirRelationExpr, HirScalarExpr,
    ValueWindowExpr, ValueWindowFunc, WindowExpr,
};
use crate::plan::{AggregateExpr, WindowExprType};

/// Rewrites predicates that contain subqueries so that the subqueries
/// appear in their own later predicate when possible.
///
/// For example, this function rewrites this expression
///
/// ```text
/// Filter {
///     predicates: [a = b AND EXISTS (<subquery 1>) AND c = d AND (<subquery 2>) = e]
/// }
/// ```
///
/// like so:
///
/// ```text
/// Filter {
///     predicates: [
///         a = b AND c = d,
///         EXISTS (<subquery>),
///         (<subquery 2>) = e,
///     ]
/// }
/// ```
///
/// The rewrite causes decorrelation to incorporate prior predicates into
/// the outer relation upon which the subquery is evaluated. In the above
/// rewritten example, the `EXISTS (<subquery>)` will only be evaluated for
/// outer rows where `a = b AND c = d`. The second subquery, `(<subquery 2>)
/// = e`, will be further restricted to outer rows that match `A = b AND c =
/// d AND EXISTS(<subquery>)`. This can vastly reduce the cost of the
/// subquery, especially when the original conjunction contains join keys.
pub fn split_subquery_predicates(expr: &mut HirRelationExpr) -> Result<(), RecursionLimitError> {
    fn walk_relation(expr: &mut HirRelationExpr) -> Result<(), RecursionLimitError> {
        #[allow(deprecated)]
        expr.visit_mut_fallible(0, &mut |expr, _| {
            match expr {
                HirRelationExpr::Map { scalars, .. } => {
                    for scalar in scalars {
                        walk_scalar(scalar)?;
                    }
                }
                HirRelationExpr::CallTable { exprs, .. } => {
                    for expr in exprs {
                        walk_scalar(expr)?;
                    }
                }
                HirRelationExpr::Filter { predicates, .. } => {
                    let mut subqueries = vec![];
                    for predicate in &mut *predicates {
                        walk_scalar(predicate)?;
                        extract_conjuncted_subqueries(predicate, &mut subqueries)?;
                    }
                    // TODO(benesch): we could be smarter about the order in which
                    // we emit subqueries. At the moment we just emit in the order
                    // we discovered them, but ideally we'd emit them in an order
                    // that accounted for their cost/selectivity. E.g., low-cost,
                    // high-selectivity subqueries should go first.
                    for subquery in subqueries {
                        predicates.push(subquery);
                    }
                }
                _ => (),
            }
            Ok(())
        })
    }

    fn walk_scalar(expr: &mut HirScalarExpr) -> Result<(), RecursionLimitError> {
        expr.try_visit_direct_subqueries_mut(&mut walk_relation)
    }

    fn contains_subquery(expr: &HirScalarExpr) -> Result<bool, RecursionLimitError> {
        let mut found = false;
        expr.try_visit_direct_subqueries(|_| {
            found = true;
            Ok(())
        })?;
        Ok(found)
    }

    /// Extracts subqueries from a conjunction into `out`.
    ///
    /// For example, given an expression like
    ///
    /// ```text
    /// a = b AND EXISTS (<subquery 1>) AND c = d AND (<subquery 2>) = e
    /// ```
    ///
    /// this function rewrites the expression to
    ///
    /// ```text
    /// a = b AND true AND c = d AND true
    /// ```
    ///
    /// and returns the expression fragments `EXISTS (<subquery 1>)` and
    /// `(<subquery 2>) = e` in the `out` vector.
    fn extract_conjuncted_subqueries(
        expr: &mut HirScalarExpr,
        out: &mut Vec<HirScalarExpr>,
    ) -> Result<(), RecursionLimitError> {
        match expr {
            HirScalarExpr::CallVariadic {
                func: VariadicFunc::And(_),
                exprs,
                name: _,
            } => {
                exprs
                    .into_iter()
                    .try_for_each(|e| extract_conjuncted_subqueries(e, out))?;
            }
            expr if contains_subquery(expr)? => {
                out.push(mem::replace(expr, HirScalarExpr::literal_true()))
            }
            _ => (),
        }
        Ok(())
    }

    walk_relation(expr)
}

/// Rewrites quantified comparisons into simpler EXISTS operators.
///
/// Note that this transformation is only valid when the expression is
/// used in a context where the distinction between `FALSE` and `NULL`
/// is immaterial, e.g., in a `WHERE` clause or a `CASE` condition, or
/// when the inputs to the comparison are non-nullable. This function is careful
/// to only apply the transformation when it is valid to do so.
///
/// ```ignore
/// WHERE (SELECT any(<pred>) FROM <rel>)
/// =>
/// WHERE EXISTS(SELECT * FROM <rel> WHERE <pred>)
///
/// WHERE (SELECT all(<pred>) FROM <rel>)
/// =>
/// WHERE NOT EXISTS(SELECT * FROM <rel> WHERE (NOT <pred>) OR <pred> IS NULL)
/// ```
///
/// See Section 3.5 of "Execution Strategies for SQL Subqueries" by
/// M. Elhemali, et al.
pub fn try_simplify_quantified_comparisons(
    expr: &mut HirRelationExpr,
    simplify_join_on: bool,
) -> Result<(), RecursionLimitError> {
    // There is nothing to simplify unless the query contains a subquery. Bail
    // early in that common case: `walk_relation` recomputes `input.typ()` at
    // every level, which is O(depth^2) over a deep relation tree (e.g. a long
    // JOIN or CTE chain) and would wedge the coordinator.
    if !relation_contains_subquery(expr) {
        return Ok(());
    }

    fn walk_relation(
        expr: &mut HirRelationExpr,
        outers: &[SqlRelationType],
        simplify_join_on: bool,
    ) -> Result<(), RecursionLimitError> {
        // Grow the stack: recurses over a user-controlled-depth relation tree.
        maybe_grow(|| {
            match expr {
                HirRelationExpr::Map { scalars, input } => {
                    walk_relation(input, outers, simplify_join_on)?;
                    let mut outers = outers.to_vec();
                    outers.insert(0, input.typ(&outers, &NO_PARAMS));
                    for scalar in scalars {
                        walk_scalar(scalar, &outers, false, simplify_join_on)?;
                        let (inner, outers) = outers
                            .split_first_mut()
                            .expect("outers known to have at least one element");
                        let scalar_type = scalar.typ(outers, inner, &NO_PARAMS);
                        inner.column_types.push(scalar_type);
                    }
                }
                HirRelationExpr::Filter { predicates, input } => {
                    walk_relation(input, outers, simplify_join_on)?;
                    let mut outers = outers.to_vec();
                    outers.insert(0, input.typ(&outers, &NO_PARAMS));
                    for pred in predicates {
                        walk_scalar(pred, &outers, true, simplify_join_on)?;
                    }
                }
                HirRelationExpr::CallTable { exprs, .. } => {
                    let mut outers = outers.to_vec();
                    outers.insert(0, SqlRelationType::empty());
                    for scalar in exprs {
                        walk_scalar(scalar, &outers, false, simplify_join_on)?;
                    }
                }
                HirRelationExpr::Join {
                    left, right, on, ..
                } => {
                    walk_relation(left, outers, simplify_join_on)?;
                    let left_type = left.typ(outers, &NO_PARAMS);
                    let mut outers = outers.to_vec();
                    outers.insert(0, left_type);
                    walk_relation(right, &outers, simplify_join_on)?;
                    if simplify_join_on {
                        // Build outers with the full join output type, since the
                        // ON clause can reference columns from both sides.
                        let right_type = right.typ(&outers, &NO_PARAMS);
                        let mut join_columns = outers[0].column_types.clone();
                        join_columns.extend(right_type.column_types);
                        outers[0] = SqlRelationType::new(join_columns);
                        walk_scalar(on, &outers, true, simplify_join_on)?;
                    }
                }
                expr => {
                    #[allow(deprecated)]
                    let _ = expr.visit1_mut(0, &mut |expr, _| -> Result<(), RecursionLimitError> {
                        walk_relation(expr, outers, simplify_join_on)
                    });
                }
            }
            Ok(())
        })
    }

    fn walk_scalar(
        expr: &mut HirScalarExpr,
        outers: &[SqlRelationType],
        mut in_filter: bool,
        simplify_join_on: bool,
    ) -> Result<(), RecursionLimitError> {
        expr.try_visit_mut_pre(&mut |e| {
            match e {
                HirScalarExpr::Exists(input, _name) => {
                    walk_relation(input, outers, simplify_join_on)?
                }
                HirScalarExpr::Select(input, _name) => {
                    walk_relation(input, outers, simplify_join_on)?;

                    // We're inside a `(SELECT ...)` subquery. Now let's see if
                    // it has the form `(SELECT <any|all>(...) FROM <input>)`.
                    // Ideally we could do this with one pattern, but Rust's pattern
                    // matching engine is not powerful enough, so we have to do this
                    // in stages; the early returns avoid brutal nesting.

                    let (func, expr, input) = match &mut **input {
                        HirRelationExpr::Reduce {
                            group_key,
                            aggregates,
                            input,
                            expected_group_size: _,
                        } if group_key.is_empty() && aggregates.len() == 1 => {
                            let agg = &mut aggregates[0];
                            (&agg.func, &mut agg.expr, input)
                        }
                        _ => return Ok(()),
                    };

                    if !in_filter && column_type(outers, input, expr).nullable {
                        // Unless we're directly inside a WHERE, this
                        // transformation is only valid if the expression involved
                        // is non-nullable.
                        return Ok(());
                    }

                    match func {
                        AggregateFunc::Any => {
                            // Found `(SELECT any(<expr>) FROM <input>)`. Rewrite to
                            // `EXISTS(SELECT 1 FROM <input> WHERE <expr>)`.
                            *e = input.take().filter(vec![expr.take()]).exists();
                        }
                        AggregateFunc::All => {
                            // Found `(SELECT all(<expr>) FROM <input>)`. Rewrite to
                            // `NOT EXISTS(SELECT 1 FROM <input> WHERE NOT <expr> OR <expr> IS NULL)`.
                            //
                            // Note that negation of <expr> alone is insufficient.
                            // Consider that `WHERE <pred>` filters out rows if
                            // `<pred>` is false *or* null. To invert the test, we
                            // need `NOT <pred> OR <pred> IS NULL`.
                            let expr = expr.take();
                            let filter = expr.clone().not().or(expr.call_is_null());
                            *e = input.take().filter(vec![filter]).exists().not();
                        }
                        _ => (),
                    }
                }
                _ => {
                    // As soon as we see *any* scalar expression, we are no longer
                    // directly inside a filter.
                    in_filter = false;
                }
            }
            Ok(())
        })
    }

    walk_relation(expr, &[], simplify_join_on)
}

/// Collapses `EXISTS` over a FROM-less subquery into an equivalent scalar
/// predicate on the outer row, so that decorrelation produces a plain `Filter`
/// rather than a semijoin (for `EXISTS`) or an antijoin (for `NOT EXISTS`).
///
/// A FROM-less subquery is a chain of `Map`, `Project`, and `Filter` nodes over
/// a single-row `Constant` (the join identity of a query with no `FROM`
/// clause). Such a subquery yields exactly one row when every `Filter`
/// predicate is `TRUE` and zero rows otherwise, so
///
/// ```text
/// EXISTS(<from-less subquery with predicates p1, p2, ...>) == (p1 AND p2 AND ...) IS TRUE
/// ```
///
/// evaluated on the outer row. The `IS TRUE` is mandatory for null safety. An
/// empty subquery (some predicate `FALSE` or `NULL`) must make `EXISTS` return
/// `FALSE`, which `IS TRUE` reproduces while a bare predicate would leak `NULL`.
/// `NOT EXISTS` then becomes `NOT ((...) IS TRUE)`, which is `... IS NOT TRUE`
/// and likewise null-safe.
///
/// The rewrite fires only on correlated subqueries, where the predicate
/// references at least one outer column. This keeps it to the pure existence
/// check that a genuine anti/semi-join would otherwise be lowered to, and it
/// avoids changing whether an uncorrelated erroring subquery is evaluated when
/// the outer relation is empty.
///
/// This closes database-issues#2613 (`x IN (SELECT ... WHERE p)`, which
/// [`try_simplify_quantified_comparisons`] has already turned into an `EXISTS`)
/// and database-issues#2969 (`NOT EXISTS (SELECT ... WHERE p)`). It must run
/// after [`try_simplify_quantified_comparisons`].
pub fn simplify_from_less_existence_subqueries(
    expr: &mut HirRelationExpr,
) -> Result<(), RecursionLimitError> {
    // `try_visit_mut_post` walks every relation node, and because
    // `VisitChildren<Self>` for `HirRelationExpr` descends into the bodies of
    // `Exists`/`Select` subqueries, it reaches existence checks at every nesting
    // level. Post-order guarantees a subquery body is simplified before the
    // `Exists` that encloses it.
    expr.try_visit_mut_post(&mut |rel| {
        rel.try_visit_mut_children(|scalar: &mut HirScalarExpr| {
            scalar.try_visit_mut_pre(&mut |e| {
                if let HirScalarExpr::Exists(input, _name) = e {
                    if let Some(pred) = from_less_existence_predicate(input) {
                        *e = pred.call_unary(UnaryFunc::IsTrue(mz_expr::func::IsTrue));
                    }
                }
                Ok(())
            })
        })
    })
}

/// If `sub` is a FROM-less subquery (see
/// [`simplify_from_less_existence_subqueries`]) whose existence check is
/// correlated on the outer row, returns the predicate `p1 AND p2 AND ...`
/// expressed in the outer row's frame. Returns `None` otherwise.
fn from_less_existence_predicate(sub: &HirRelationExpr) -> Option<HirScalarExpr> {
    // A FROM-less subquery is a linear Map/Project/Filter chain over a single-row
    // `Constant`. Both properties of the base are load-bearing for soundness: the
    // single row is what lets EXISTS reduce to "the predicate holds on that row",
    // and the constant is what lets its columns be inlined into the lifted
    // predicate below. A 0-row, multi-row, or non-constant base is a genuine
    // anti/semi-join and bails at the `_` arm.
    //
    // Record the chain top to bottom here; it is replayed bottom to top below.
    let mut chain = Vec::new();
    let mut cur = sub;
    let (row, typ) = loop {
        match cur {
            HirRelationExpr::Filter { input, .. }
            | HirRelationExpr::Map { input, .. }
            | HirRelationExpr::Project { input, .. } => {
                chain.push(cur);
                cur = input.as_ref();
            }
            HirRelationExpr::Constant { rows, typ } if rows.len() == 1 => break (&rows[0], typ),
            _ => return None,
        }
    };

    // `env` holds the value of each column of the current relation, expressed in
    // the subquery's own frame. Because level-0 references are resolved as we go,
    // env entries only ever contain constants and outer (level >= 1) references.
    let mut env: Vec<HirScalarExpr> = row
        .iter()
        .zip_eq(typ.column_types.iter())
        .map(|(datum, col_type)| HirScalarExpr::literal(datum, col_type.scalar_type.clone()))
        .collect();

    // Replay the chain bottom to top so each node sees the `env` built by the nodes
    // beneath it: `Map` extends `env`, `Filter` reads it, `Project` permutes it.
    let mut preds: Vec<HirScalarExpr> = Vec::new();
    for node in chain.iter().rev() {
        match node {
            HirRelationExpr::Filter { predicates, .. } => {
                for predicate in predicates {
                    preds.push(resolve_local_columns(predicate, &env)?);
                }
            }
            HirRelationExpr::Map { scalars, .. } => {
                for scalar in scalars {
                    let resolved = resolve_local_columns(scalar, &env)?;
                    env.push(resolved);
                }
            }
            HirRelationExpr::Project { outputs, .. } => {
                env = outputs
                    .iter()
                    .map(|i| env.get(*i).cloned())
                    .collect::<Option<Vec<_>>>()?;
            }
            _ => unreachable!("chain only contains Filter, Map, and Project nodes"),
        }
    }

    let mut pred = HirScalarExpr::variadic_and(preds);

    // `pred` is built only from predicates that `resolve_local_columns` accepted,
    // and that rejects any subquery, so `pred` contains no nested subqueries. Every
    // column reference is therefore in the subquery's own frame at nesting depth 0,
    // and an outer reference is exactly one with `level > 0`.

    // Require correlation: the predicate must reference an outer column. Without
    // correlation this is not the existence check a genuine anti/semi-join lowers
    // to, and firing would risk changing when a constant erroring predicate is
    // evaluated.
    let mut correlated = false;
    pred.visit_post(&mut |e| {
        if let HirScalarExpr::Column(col, _name) = e {
            if col.level > 0 {
                correlated = true;
            }
        }
    });
    if !correlated {
        return None;
    }

    // Lift the predicate out of the subquery: references to the immediately
    // enclosing (outer) scope move down one level.
    pred.visit_mut_post(&mut |e| {
        if let HirScalarExpr::Column(col, _name) = e {
            if col.level > 0 {
                col.level -= 1;
            }
        }
    });

    Some(pred)
}

/// Returns `expr` with every reference to the current scope (a [`ColumnRef`]
/// with `level == 0`) replaced by its value from `env`. Returns `None` if `expr`
/// cannot be soundly evaluated outside the current scope, or references a
/// column absent from `env`.
fn resolve_local_columns(expr: &HirScalarExpr, env: &[HirScalarExpr]) -> Option<HirScalarExpr> {
    // Every scalar is evaluated outside the current scope, so reject any that
    // cannot be evaluated equivalently there. The match is
    // exhaustive on purpose: a new `HirScalarExpr` variant must be classified here
    // rather than silently treated as liftable.
    let mut unliftable = false;
    expr.visit_post(&mut |e| {
        let liftable = match e {
            // Row-local: the value depends only on the row, so it is the same in
            // the subquery's frame and the outer frame.
            HirScalarExpr::Column(..)
            | HirScalarExpr::Parameter(..)
            | HirScalarExpr::Literal(..)
            | HirScalarExpr::CallUnmaterializable(..)
            | HirScalarExpr::CallUnary { .. }
            | HirScalarExpr::CallBinary { .. }
            | HirScalarExpr::CallVariadic { .. }
            | HirScalarExpr::If { .. } => true,
            // A subquery carries its own nested scopes that this flat substitution
            // does not handle. A window function over the single-row body (e.g.
            // `row_number() OVER ()` is always 1) is not the same function over the
            // multi-row outer relation. Neither may cross the subquery boundary.
            HirScalarExpr::Exists(..)
            | HirScalarExpr::Select(..)
            | HirScalarExpr::Windowing(..) => false,
        };
        unliftable |= !liftable;
    });
    if unliftable {
        return None;
    }

    let mut expr = expr.clone();
    let mut ok = true;
    expr.visit_mut_post(&mut |e| {
        if let HirScalarExpr::Column(ColumnRef { level: 0, column }, _name) = e {
            match env.get(*column) {
                Some(value) => *e = value.clone(),
                None => ok = false,
            }
        }
    });
    ok.then_some(expr)
}

/// Replaces scalar subqueries that aggregate the output of a table function
/// applied to the outer row with a [`TableFuncAgg`] call on that row.
///
/// The subqueries have the shape
///
/// ```text
/// (SELECT f(agg1(e1), agg2(e2), ...) FROM table_func(<outer exprs>) WHERE p1 AND p2 AND ...)
/// ```
///
/// which in HIR is a `Map`/`Project` chain over a `Reduce` with an empty key
/// over a `Filter`/`Map`/`Project` chain over a `CallTable`. All rows of such
/// a subquery derive from one outer row, so its value is a function of that
/// row. Decorrelation does not see this. It computes the subquery for the
/// distinct values of the referenced outer columns with a `FlatMap` and a
/// `Reduce`, and joins the result back on those columns.
///
/// A `Reduce` with an empty key yields exactly one row, so the rewritten
/// expression needs no guard for an empty or a multi-row subquery. Only
/// subqueries in the scalars of `Map` and `Filter` are rewritten.
pub fn fuse_table_func_aggregates(
    expr: &mut HirRelationExpr,
    context: &crate::plan::lowering::Context,
) -> Result<(), RecursionLimitError> {
    // As in `try_simplify_quantified_comparisons`, `walk_relation` recomputes
    // `input.typ()` at every level, which is quadratic in the depth of the
    // relation tree.
    if !relation_contains_subquery(expr) {
        return Ok(());
    }

    fn walk_relation(
        expr: &mut HirRelationExpr,
        outers: &[SqlRelationType],
        config: crate::plan::lowering::Config,
    ) -> Result<(), RecursionLimitError> {
        maybe_grow(|| {
            match expr {
                HirRelationExpr::Map { scalars, input } => {
                    walk_relation(input, outers, config)?;
                    let mut outers = outers.to_vec();
                    outers.insert(0, input.typ(&outers, &NO_PARAMS));
                    for scalar in scalars {
                        walk_scalar(scalar, &outers, config)?;
                        let (inner, outers) = outers
                            .split_first_mut()
                            .expect("outers known to have at least one element");
                        let scalar_type = scalar.typ(outers, inner, &NO_PARAMS);
                        inner.column_types.push(scalar_type);
                    }
                }
                HirRelationExpr::Filter { predicates, input } => {
                    walk_relation(input, outers, config)?;
                    let mut outers = outers.to_vec();
                    outers.insert(0, input.typ(&outers, &NO_PARAMS));
                    for predicate in predicates {
                        walk_scalar(predicate, &outers, config)?;
                    }
                }
                HirRelationExpr::Join { left, right, .. } => {
                    walk_relation(left, outers, config)?;
                    let left_type = left.typ(outers, &NO_PARAMS);
                    let mut outers = outers.to_vec();
                    outers.insert(0, left_type);
                    walk_relation(right, &outers, config)?;
                }
                expr => {
                    #[allow(deprecated)]
                    expr.visit1_mut(0, &mut |expr, _| -> Result<(), RecursionLimitError> {
                        walk_relation(expr, outers, config)
                    })?;
                }
            }
            Ok(())
        })
    }

    fn walk_scalar(
        expr: &mut HirScalarExpr,
        outers: &[SqlRelationType],
        config: crate::plan::lowering::Config,
    ) -> Result<(), RecursionLimitError> {
        expr.try_visit_mut_pre(&mut |e| {
            match e {
                HirScalarExpr::Exists(input, _name) => walk_relation(input, outers, config)?,
                HirScalarExpr::Select(input, _name) => {
                    walk_relation(input, outers, config)?;
                    if let Some(fused) = table_func_aggregate(input, outers, config) {
                        *e = fused;
                    }
                }
                _ => (),
            }
            Ok(())
        })
    }

    walk_relation(expr, &[], *context.config)
}

/// Whether `expr` has more than 1000 nodes. Inlining a `Map` whose scalar
/// refers to an earlier column twice doubles the expression, so a chain of
/// them grows exponentially.
fn too_large(expr: &HirScalarExpr) -> bool {
    let mut nodes = 0;
    expr.visit_post(&mut |_| nodes += 1);
    nodes > 1000
}

/// If `sub` is a subquery of the shape [`fuse_table_func_aggregates`]
/// describes, returns its value as an expression in the frame of the
/// enclosing relation. `outers` are the types of the scopes enclosing `sub`.
fn table_func_aggregate(
    sub: &HirRelationExpr,
    outers: &[SqlRelationType],
    config: crate::plan::lowering::Config,
) -> Option<HirScalarExpr> {
    // Record both chains top to bottom. They are replayed bottom to top.
    let mut post = Vec::new();
    let mut cur = sub;
    let (reduce, reduce_input, aggregates) = loop {
        match cur {
            HirRelationExpr::Map { input, .. } | HirRelationExpr::Project { input, .. } => {
                post.push(cur);
                cur = input.as_ref();
            }
            HirRelationExpr::Reduce {
                input,
                group_key,
                aggregates,
                expected_group_size: _,
            } if group_key.is_empty() => break (cur, input.as_ref(), aggregates),
            _ => return None,
        }
    };
    let funcs: Vec<_> = aggregates
        .iter()
        .map(|a| a.func.clone().into_expr())
        .collect();
    if !funcs.iter().all(TableFuncAgg::supports) {
        return None;
    }
    let mut pre = Vec::new();
    let mut cur = reduce_input;
    let (table_func, args) = loop {
        match cur {
            HirRelationExpr::Filter { input, .. }
            | HirRelationExpr::Map { input, .. }
            | HirRelationExpr::Project { input, .. } => {
                pre.push(cur);
                cur = input.as_ref();
            }
            HirRelationExpr::CallTable { func, exprs } if func.is_bounded_by_input() => {
                break (func, exprs);
            }
            _ => return None,
        }
    };

    // Express the predicates and the aggregated expressions over the output
    // columns of the table function.
    let mut env: Vec<_> = (0..table_func.output_arity())
        .map(HirScalarExpr::column)
        .collect();
    let mut predicates = Vec::new();
    for node in pre.iter().rev() {
        match node {
            HirRelationExpr::Filter { predicates: ps, .. } => {
                for predicate in ps {
                    predicates.push(resolve_local_columns(predicate, &env)?);
                }
            }
            HirRelationExpr::Map { scalars, .. } => {
                for scalar in scalars {
                    let resolved = resolve_local_columns(scalar, &env)?;
                    if too_large(&resolved) {
                        return None;
                    }
                    env.push(resolved);
                }
            }
            HirRelationExpr::Project { outputs, .. } => {
                env = outputs
                    .iter()
                    .map(|i| env.get(*i).cloned())
                    .collect::<Option<Vec<_>>>()?;
            }
            _ => unreachable!("chain only contains Filter, Map, and Project nodes"),
        }
    }
    let inputs = aggregates
        .iter()
        .map(|aggregate| resolve_local_columns(&aggregate.expr, &env))
        .collect::<Option<Vec<_>>>()?;

    // The outer columns the nested expressions refer to. `TableFuncAgg`
    // receives them as its argument.
    let mut captures: Vec<ColumnRef> = Vec::new();
    for e in args.iter().chain(&predicates).chain(&inputs) {
        e.visit_post(&mut |e| {
            if let HirScalarExpr::Column(col, _name) = e {
                if col.level > 0 && !captures.contains(col) {
                    captures.push(*col);
                }
            }
        });
    }
    // An uncorrelated subquery is evaluated once, by a constant dataflow.
    if captures.is_empty() {
        return None;
    }

    // Closes `e` over the captured columns followed by the table function's
    // output columns, lowers it and reduces it in that frame.
    let frame_types = captures
        .iter()
        .map(|c| outers.get(c.level - 1)?.column_types.get(c.column))
        .chain(table_func.output_sql_type().column_types.iter().map(Some))
        .map(|t| t.map(ReprColumnType::from))
        .collect::<Option<Vec<_>>>()?;
    let close = |e: &HirScalarExpr| {
        let mut e = e.clone();
        e.visit_mut_post(&mut |e| {
            if let HirScalarExpr::Column(col, _name) = e {
                *col = if col.level > 0 {
                    let capture = captures.iter().position(|c| *c == *col);
                    ColumnRef {
                        level: 0,
                        column: capture.expect("collected above"),
                    }
                } else {
                    ColumnRef {
                        level: 0,
                        column: captures.len() + col.column,
                    }
                };
            }
        });
        // Fails on a subquery left in a nested expression. No later pass looks
        // into `TableFuncAgg`, so an unmaterializable call there would never be
        // replaced by its value, and constant folding would evaluate `jq`.
        let mut e = e.lower_uncorrelated(config).ok()?;
        e.reduce(&frame_types);
        (!e.contains_unfoldable()).then_some(e)
    };
    let args = args.iter().map(close).collect::<Option<Vec<_>>>()?;
    let predicates = predicates.iter().map(close).collect::<Option<Vec<_>>>()?;
    let inputs = inputs.iter().map(close).collect::<Option<Vec<_>>>()?;

    let captured = captures
        .iter()
        .map(|col| HirScalarExpr::unnamed_column(*col))
        .collect::<Vec<_>>();
    let captured = if let [captured] = &captured[..] {
        captured.clone()
    } else {
        HirScalarExpr::call_variadic(
            RecordCreate {
                // The record never surfaces, so its field names do not matter.
                field_names: iter::repeat(ColumnName::from(""))
                    .take(captured.len())
                    .collect(),
            },
            captured,
        )
    };

    // One `TableFuncAgg` per aggregate, still in the subquery's frame.
    let return_types = reduce.typ(outers, &NO_PARAMS).column_types;
    let mut env: Vec<_> = aggregates
        .iter()
        .zip_eq(funcs)
        .zip_eq(inputs)
        .zip_eq(return_types)
        .map(|(((aggregate, func), input), mut return_ty)| {
            // `eval` returns the default on empty input.
            return_ty.nullable |= func.default().is_null();
            captured
                .clone()
                .call_unary(UnaryFunc::TableFuncAgg(TableFuncAgg::new(
                    TableFuncAggParts {
                        table_func: table_func.clone(),
                        captures: captures.len(),
                        args: args.clone(),
                        predicates: predicates.clone(),
                        aggregate: func,
                        distinct: aggregate.distinct,
                        expr: input,
                        return_ty,
                    },
                )))
        })
        .collect();
    for node in post.iter().rev() {
        match node {
            HirRelationExpr::Map { scalars, .. } => {
                for scalar in scalars {
                    let resolved = resolve_local_columns(scalar, &env)?;
                    if too_large(&resolved) {
                        return None;
                    }
                    env.push(resolved);
                }
            }
            HirRelationExpr::Project { outputs, .. } => {
                env = outputs
                    .iter()
                    .map(|i| env.get(*i).cloned())
                    .collect::<Option<Vec<_>>>()?;
            }
            _ => unreachable!("chain only contains Map and Project nodes"),
        }
    }
    let [mut value] = <[HirScalarExpr; 1]>::try_from(env).ok()?;

    // Lift the value out of the subquery: references to the enclosing scopes
    // move down one level. `resolve_local_columns` replaced every reference
    // to the subquery's own columns.
    value.visit_mut_post(&mut |e| {
        if let HirScalarExpr::Column(col, _name) = e {
            col.level -= 1;
        }
    });
    // Without a `TableFuncAgg` call left, nothing would evaluate the table
    // function and the predicates, or report their errors.
    let mut fused = false;
    value.visit_post(&mut |e| {
        fused |= matches!(
            e,
            HirScalarExpr::CallUnary {
                func: UnaryFunc::TableFuncAgg(_),
                ..
            }
        );
    });
    fused.then_some(value)
}

/// Returns whether `expr` contains any subquery (`HirScalarExpr::Exists` or
/// `HirScalarExpr::Select`). Both the relation tree and the per-node scalars are
/// traversed iteratively, so this is stack-safe on deeply nested inputs: a long
/// JOIN/CTE chain grows the relation tree, and a flat `CASE` with many arms
/// lowers to a deep right-nested `If` chain in a single scalar. `visit_pre` on
/// `HirScalarExpr` stops at `Exists`/`Select` (they are scalar leaves), so the
/// scan never descends into subquery bodies. The relation walk already yields
/// those bodies as its own children.
fn relation_contains_subquery(expr: &HirRelationExpr) -> bool {
    let mut found = false;
    expr.visit_post(&mut |r: &HirRelationExpr| {
        if !found {
            VisitChildren::<HirScalarExpr>::visit_children(r, |s| {
                s.visit_pre(&mut |e: &HirScalarExpr| {
                    if matches!(e, HirScalarExpr::Exists(..) | HirScalarExpr::Select(..)) {
                        found = true;
                    }
                });
            });
        }
    });
    found
}

/// An empty parameter type map.
///
/// These transformations are expected to run after parameters are bound, so
/// there is no need to provide any parameter type information.
static NO_PARAMS: LazyLock<BTreeMap<usize, SqlScalarType>> = LazyLock::new(BTreeMap::new);

fn column_type(
    outers: &[SqlRelationType],
    inner: &HirRelationExpr,
    expr: &HirScalarExpr,
) -> SqlColumnType {
    let inner_type = inner.typ(outers, &NO_PARAMS);
    expr.typ(outers, &inner_type, &NO_PARAMS)
}

impl HirScalarExpr {
    /// Similar to `MirScalarExpr::support`, but adapted to `HirScalarExpr` in a special way: it
    /// considers column references that target the root level.
    /// (See `visit_columns_referring_to_root_level`.)
    fn support(&self) -> Vec<usize> {
        let mut result = Vec::new();
        self.visit_columns_referring_to_root_level(&mut |c| result.push(c));
        result
    }

    /// Changes column references in `self` by the given remapping.
    /// Panics if a referred column is not present in `idx_map`!
    fn remap(mut self, idx_map: &BTreeMap<usize, usize>) -> HirScalarExpr {
        self.visit_columns_referring_to_root_level_mut(&mut |c| {
            *c = idx_map[c];
        });
        self
    }
}

/// # Aims and scope
///
/// The aim here is to amortize the overhead of the MIR window function pattern
/// (see `window_func_applied_to`) by fusing groups of window function calls such
/// that each group can be performed by one instance of the window function MIR
/// pattern.
///
/// For now, we fuse only value window function calls and window aggregations.
/// (We probably won't need to fuse scalar window functions for a long time.)
///
/// For now, we can fuse value window function calls and window aggregations where the
/// A. partition by
/// B. order by
/// C. window frame
/// D. ignore nulls for value window functions and distinct for window aggregations
/// are all the same. (See `extract_options`.)
/// (Later, we could improve this to only need A. to be the same. This would require
/// much more code changes, because then we'd have to blow up `ValueWindowExpr`.
/// TODO: As a much simpler intermediate step, at least we should ignore options that
/// don't matter. For example, we should be able to fuse a `lag` that has a default
/// frame with a `first_value` that has some custom frame, because `lag` is not
/// affected by the frame.)
/// Note that we fuse value window function calls and window aggregations separately.
///
/// # Implementation
///
/// At a high level, what we are going to do is look for Maps with more than one window function
/// calls, and for each Map
/// - remove some groups of window function call expressions from the Map's `scalars`;
/// - insert a fused version of each group;
/// - insert some expressions that decompose the results of the fused calls;
/// - update some column references in `scalars`: those that refer to window function results that
///   participated in fusion, as well as those that refer to columns that moved around due to
///   removing and inserting expressions.
/// - insert a Project above the matched Map to permute columns back to their original places.
///
/// It would be tempting to find groups simply by taking a list of all window function calls
/// and calling `group_by` with a key function that extracts the above A. B. C. D. properties,
/// but a complication is that the possible groups that we could theoretically fuse overlap.
/// This is because when forming groups we need to also take into account column references
/// that point inside the same Map. For example, imagine a Map with the following scalar
/// expressions:
/// C1, E1, C2, C3, where
/// - E1 refers to C1
/// - C3 refers to E1.
/// In this situation, we could either
/// - fuse C1 and C2, and put the fused expression in the place of C1 (so that E1 can keep referring
///   to it);
/// - or fuse C2 and C3.
/// However, we can't fuse all of C1, C2, C3 into one call, because then there would be
/// no appropriate place for the fused expression: it would have to be both before and after E1.
///
/// So, how we actually form the groups is that, keeping track of a list of non-overlapping groups,
/// we go through `scalars`, try to put each expression into each of our groups, and the first of
/// these succeed. When trying to put an expression into a group, we need to be mindful about column
/// references inside the same Map, as noted above. A constraint that we impose on ourselves for
/// sanity is that the fused version of each group will be inserted at the place where the first
/// element of the group originally was. This means that the only condition that we need to check on
/// column references when adding an expression to a group is that all column references in a group
/// should be to columns that are earlier than the first element of the group. (No need to check
/// column references in the other direction, i.e., references in other expressions that refer to
/// columns in the group.)
pub fn fuse_window_functions(
    root: &mut HirRelationExpr,
    _context: &crate::plan::lowering::Context,
) -> Result<(), RecursionLimitError> {
    /// Those options of a window function call that are relevant for fusion.
    #[derive(PartialEq, Eq)]
    enum WindowFuncCallOptions {
        Value(ValueWindowFuncCallOptions),
        Agg(AggregateWindowFuncCallOptions),
    }
    #[derive(PartialEq, Eq)]
    struct ValueWindowFuncCallOptions {
        partition_by: Vec<HirScalarExpr>,
        outer_order_by: Vec<HirScalarExpr>,
        inner_order_by: Vec<ColumnOrder>,
        window_frame: WindowFrame,
        ignore_nulls: bool,
    }
    #[derive(PartialEq, Eq)]
    struct AggregateWindowFuncCallOptions {
        partition_by: Vec<HirScalarExpr>,
        outer_order_by: Vec<HirScalarExpr>,
        inner_order_by: Vec<ColumnOrder>,
        window_frame: WindowFrame,
        distinct: bool,
    }

    /// Helper function to extract the above options.
    fn extract_options(call: &HirScalarExpr) -> WindowFuncCallOptions {
        match call {
            HirScalarExpr::Windowing(
                WindowExpr {
                    func:
                        WindowExprType::Value(ValueWindowExpr {
                            order_by: inner_order_by,
                            window_frame,
                            ignore_nulls,
                            func: _,
                            args: _,
                        }),
                    partition_by,
                    order_by: outer_order_by,
                },
                _name,
            ) => WindowFuncCallOptions::Value(ValueWindowFuncCallOptions {
                partition_by: partition_by.clone(),
                outer_order_by: outer_order_by.clone(),
                inner_order_by: inner_order_by.clone(),
                window_frame: window_frame.clone(),
                ignore_nulls: ignore_nulls.clone(),
            }),
            HirScalarExpr::Windowing(
                WindowExpr {
                    func:
                        WindowExprType::Aggregate(AggregateWindowExpr {
                            aggregate_expr:
                                AggregateExpr {
                                    distinct,
                                    func: _,
                                    expr: _,
                                },
                            order_by: inner_order_by,
                            window_frame,
                        }),
                    partition_by,
                    order_by: outer_order_by,
                },
                _name,
            ) => WindowFuncCallOptions::Agg(AggregateWindowFuncCallOptions {
                partition_by: partition_by.clone(),
                outer_order_by: outer_order_by.clone(),
                inner_order_by: inner_order_by.clone(),
                window_frame: window_frame.clone(),
                distinct: distinct.clone(),
            }),
            _ => panic!(
                "extract_options should only be called on value window functions or window aggregations"
            ),
        }
    }

    struct FusionGroup {
        /// The original column index of the first element of the group. (This is an index into the
        /// Map's `scalars` plus the arity of the Map's input.)
        first_col: usize,
        /// The options of all the window function calls in the group. (Must be the same for all the
        /// calls.)
        options: WindowFuncCallOptions,
        /// The calls in the group, with their original column indexes.
        calls: Vec<(usize, HirScalarExpr)>,
    }

    impl FusionGroup {
        /// Creates a window function call that is a fused version of all the calls in the group.
        /// `new_col` is the column index where the fused call will be inserted at.
        fn fuse(self, new_col: usize) -> (HirScalarExpr, Vec<HirScalarExpr>) {
            let fused = match self.options {
                WindowFuncCallOptions::Value(options) => {
                    let (fused_funcs, fused_args): (Vec<_>, Vec<_>) = self
                        .calls
                        .iter()
                        .map(|(_idx, call)| {
                            if let HirScalarExpr::Windowing(
                                WindowExpr {
                                    func:
                                        WindowExprType::Value(ValueWindowExpr {
                                            func,
                                            args,
                                            order_by: _,
                                            window_frame: _,
                                            ignore_nulls: _,
                                        }),
                                    partition_by: _,
                                    order_by: _,
                                },
                                _name,
                            ) = call
                            {
                                (func.clone(), (**args).clone())
                            } else {
                                panic!("unknown window function in FusionGroup")
                            }
                        })
                        .unzip();
                    let fused_args = HirScalarExpr::call_variadic(
                        RecordCreate {
                            // These field names are not important, because this record will only be an
                            // intermediate expression, which we'll manipulate further before it ends up
                            // anywhere where a column name would be visible.
                            field_names: iter::repeat(ColumnName::from(""))
                                .take(fused_args.len())
                                .collect(),
                        },
                        fused_args,
                    );
                    HirScalarExpr::windowing(WindowExpr {
                        func: WindowExprType::Value(ValueWindowExpr {
                            func: ValueWindowFunc::Fused(fused_funcs),
                            args: Box::new(fused_args),
                            order_by: options.inner_order_by,
                            window_frame: options.window_frame,
                            ignore_nulls: options.ignore_nulls,
                        }),
                        partition_by: options.partition_by,
                        order_by: options.outer_order_by,
                    })
                }
                WindowFuncCallOptions::Agg(options) => {
                    let (fused_funcs, fused_args): (Vec<_>, Vec<_>) = self
                        .calls
                        .iter()
                        .map(|(_idx, call)| {
                            if let HirScalarExpr::Windowing(
                                WindowExpr {
                                    func:
                                        WindowExprType::Aggregate(AggregateWindowExpr {
                                            aggregate_expr:
                                                AggregateExpr {
                                                    func,
                                                    expr,
                                                    distinct: _,
                                                },
                                            order_by: _,
                                            window_frame: _,
                                        }),
                                    partition_by: _,
                                    order_by: _,
                                },
                                _name,
                            ) = call
                            {
                                (func.clone(), (**expr).clone())
                            } else {
                                panic!("unknown window function in FusionGroup")
                            }
                        })
                        .unzip();
                    let fused_args = HirScalarExpr::call_variadic(
                        RecordCreate {
                            field_names: iter::repeat(ColumnName::from(""))
                                .take(fused_args.len())
                                .collect(),
                        },
                        fused_args,
                    );
                    HirScalarExpr::windowing(WindowExpr {
                        func: WindowExprType::Aggregate(AggregateWindowExpr {
                            aggregate_expr: AggregateExpr {
                                func: AggregateFunc::FusedWindowAgg { funcs: fused_funcs },
                                expr: Box::new(fused_args),
                                distinct: options.distinct,
                            },
                            order_by: options.inner_order_by,
                            window_frame: options.window_frame,
                        }),
                        partition_by: options.partition_by,
                        order_by: options.outer_order_by,
                    })
                }
            };

            let decompositions = (0..self.calls.len())
                .map(|field| {
                    HirScalarExpr::column(new_col)
                        .call_unary(UnaryFunc::RecordGet(mz_expr::func::RecordGet(field)))
                })
                .collect();

            (fused, decompositions)
        }
    }

    let is_value_or_agg_window_func_call = |scalar_expr: &HirScalarExpr| -> bool {
        // Look for calls only at the root of scalar expressions. This is enough
        // because they are always there, see 72e84bb78.
        match scalar_expr {
            HirScalarExpr::Windowing(
                WindowExpr {
                    func: WindowExprType::Value(ValueWindowExpr { func, .. }),
                    ..
                },
                _name,
            ) => {
                // Exclude those calls that are already fused. (We shouldn't currently
                // encounter these, because we just do one pass, but it's better to be
                // robust against future code changes.)
                !matches!(func, ValueWindowFunc::Fused(..))
            }
            HirScalarExpr::Windowing(
                WindowExpr {
                    func:
                        WindowExprType::Aggregate(AggregateWindowExpr {
                            aggregate_expr: AggregateExpr { func, .. },
                            ..
                        }),
                    ..
                },
                _name,
            ) => !matches!(func, AggregateFunc::FusedWindowAgg { .. }),
            _ => false,
        }
    };

    root.try_visit_mut_post(&mut |rel_expr| {
        match rel_expr {
            HirRelationExpr::Map { input, scalars } => {
                // There will be various variable names involving `idx` or `col`:
                // - `idx` will always be an index into `scalars` or something similar,
                // - `col` will always be a column index,
                //   which is often `arity_before_map` + an index into `scalars`.
                let arity_before_map = input.arity();
                let orig_num_scalars = scalars.len();

                // Collect all value window function calls and window aggregations with their column
                // indexes.
                let value_or_agg_window_func_calls = scalars
                    .iter()
                    .enumerate()
                    .filter(|(_idx, scalar_expr)| is_value_or_agg_window_func_call(scalar_expr))
                    .map(|(idx, call)| (idx + arity_before_map, call.clone()))
                    .collect_vec();
                // Exit early if obviously no chance for fusion.
                if value_or_agg_window_func_calls.len() <= 1 {
                    // Note that we are doing this only for performance. All plans should be exactly
                    // the same even if we comment out the following line.
                    return Ok(());
                }

                // Determine the fusion groups. (Each group will later be fused into one window
                // function call.)
                // Note that this has a quadratic run time with value_or_agg_window_func_calls in
                // the worst case. However, this is fine even with 1000 window function calls.
                let mut groups: Vec<FusionGroup> = Vec::new();
                for (col, call) in value_or_agg_window_func_calls {
                    let options = extract_options(&call);
                    let support = call.support();
                    let to_fuse_with = groups
                        .iter_mut()
                        .filter(|group| {
                            group.options == options && support.iter().all(|c| *c < group.first_col)
                        })
                        .next();
                    if let Some(group) = to_fuse_with {
                        group.calls.push((col, call.clone()));
                    } else {
                        groups.push(FusionGroup {
                            first_col: col,
                            options,
                            calls: vec![(col, call.clone())],
                        });
                    }
                }

                // No fusion to do on groups of 1.
                groups.retain(|g| g.calls.len() > 1);

                let removals: BTreeSet<usize> = groups
                    .iter()
                    .flat_map(|g| g.calls.iter().map(|(col, _)| *col))
                    .collect();

                // Mutate `scalars`.
                // We do this by simultaneously iterating through `scalars` and `groups`. (Note that
                // `groups` is already sorted by `first_col` due to the way it was constructed.)
                // We also compute a remapping of old indexes to new indexes as we go.
                let mut groups_it = groups.drain(..).peekable();
                let mut group = groups_it.next();
                let mut remap = BTreeMap::new();
                remap.extend((0..arity_before_map).map(|col| (col, col)));
                let mut new_col: usize = arity_before_map;
                let mut new_scalars = Vec::new();
                for (old_col, e) in scalars
                    .drain(..)
                    .enumerate()
                    .map(|(idx, e)| (idx + arity_before_map, e))
                {
                    if group.as_ref().is_some_and(|g| g.first_col == old_col) {
                        // The current expression will be fused away, and a fused expression will
                        // appear in its place. Additionally, some new expressions will be inserted
                        // after the fused expression, to decompose the record that is the result of
                        // the fused call.
                        assert!(removals.contains(&old_col));
                        let group_unwrapped = group.expect("checked above");
                        let calls_cols = group_unwrapped
                            .calls
                            .iter()
                            .map(|(col, _call)| *col)
                            .collect_vec();
                        let (fused, decompositions) = group_unwrapped.fuse(new_col);
                        new_scalars.push(fused.remap(&remap));
                        new_scalars.extend(decompositions); // (no remapping needed)
                        new_col += 1;
                        for call_old_col in calls_cols {
                            let present = remap.insert(call_old_col, new_col);
                            assert!(present.is_none());
                            new_col += 1;
                        }
                        group = groups_it.next();
                    } else if removals.contains(&old_col) {
                        assert!(remap.contains_key(&old_col));
                    } else {
                        new_scalars.push(e.remap(&remap));
                        let present = remap.insert(old_col, new_col);
                        assert!(present.is_none());
                        new_col += 1;
                    }
                }
                *scalars = new_scalars;
                assert_eq!(remap.len(), arity_before_map + orig_num_scalars);

                // Add a project to permute columns back to their original places.
                *rel_expr = rel_expr.take().project(
                    (0..arity_before_map)
                        .chain((0..orig_num_scalars).map(|idx| {
                            *remap
                                .get(&(idx + arity_before_map))
                                .expect("all columns should be present by now")
                        }))
                        .collect(),
                );

                assert_eq!(rel_expr.arity(), arity_before_map + orig_num_scalars);
            }
            _ => {}
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A deeply nested, subquery-free relation tree must plan without
    /// overflowing the stack. The pre-decorrelation HIR walks
    /// (`split_subquery_predicates`, `try_simplify_quantified_comparisons`)
    /// recurse over its full, user-controlled depth, and the latter would
    /// otherwise recompute `input.typ()` at every level (O(depth^2)).
    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // error: unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    fn deep_relation_chain_does_not_overflow() {
        const DEPTH: usize = 100_000;
        let mut expr = HirRelationExpr::constant(vec![], SqlRelationType::empty());
        for _ in 0..DEPTH {
            expr = HirRelationExpr::Filter {
                predicates: vec![],
                input: Box::new(expr),
            };
        }

        split_subquery_predicates(&mut expr).unwrap();
        try_simplify_quantified_comparisons(&mut expr, false).unwrap();

        // Dismantle iteratively: dropping the deep tree recursively would itself
        // overflow the stack.
        while let HirRelationExpr::Filter { input, .. } = expr {
            expr = *input;
        }
    }

    /// A shallow relation whose scalar is a deeply nested `If` chain must plan
    /// without overflowing the stack. A flat `CASE` with many arms consumes no
    /// per-arm parser recursion but lowers to a right-nested `If` chain of that
    /// depth, so the subquery scan in `try_simplify_quantified_comparisons` must
    /// scan the scalar iteratively, not once per `If` node.
    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // error: unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    fn deep_scalar_if_chain_does_not_overflow() {
        const DEPTH: usize = 100_000;
        let mut scalar = HirScalarExpr::literal_true();
        for _ in 0..DEPTH {
            scalar = HirScalarExpr::if_then_else(
                HirScalarExpr::literal_true(),
                HirScalarExpr::literal_true(),
                scalar,
            );
        }
        let mut expr = HirRelationExpr::Map {
            input: Box::new(HirRelationExpr::constant(vec![], SqlRelationType::empty())),
            scalars: vec![scalar],
        };

        try_simplify_quantified_comparisons(&mut expr, false).unwrap();

        // Dismantle the `If` chain iteratively: dropping it recursively would
        // itself overflow the stack.
        let HirRelationExpr::Map { mut scalars, .. } = expr else {
            unreachable!()
        };
        let mut scalar = scalars.pop().unwrap();
        while let HirScalarExpr::If { els, .. } = scalar {
            scalar = *els;
        }
    }

    /// Once a subquery defeats the early bail in
    /// `try_simplify_quantified_comparisons`, `walk_relation` recurses over the
    /// full depth of the relation tree and must not overflow.
    ///
    /// The depth stays modest because `walk_relation` recomputes `input.typ()`
    /// at every level, which is O(depth^2). Running on a thread whose stack is
    /// smaller than `mz_ore::stack::STACK_RED_ZONE` is what makes the walk's
    /// `maybe_grow` load-bearing at that depth: without it, the walk overflows.
    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // error: unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    fn deep_relation_chain_with_subquery_does_not_overflow() {
        const DEPTH: usize = 3_000;
        const THREAD_STACK_SIZE: usize = 256 << 10;

        std::thread::Builder::new()
            .stack_size(THREAD_STACK_SIZE)
            .spawn(|| {
                let mut expr = HirRelationExpr::constant(vec![], SqlRelationType::empty());
                for _ in 0..DEPTH {
                    expr = HirRelationExpr::Filter {
                        predicates: vec![],
                        input: Box::new(expr),
                    };
                }
                // A single subquery anywhere in the tree is enough to make the
                // full-depth walk run.
                expr = HirRelationExpr::Filter {
                    predicates: vec![
                        HirRelationExpr::constant(vec![], SqlRelationType::empty()).exists(),
                    ],
                    input: Box::new(expr),
                };

                try_simplify_quantified_comparisons(&mut expr, false).unwrap();

                // Dismantle iteratively: dropping the deep tree recursively
                // would itself overflow this thread's small stack.
                while let HirRelationExpr::Filter { input, .. } = expr {
                    expr = *input;
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }
}
