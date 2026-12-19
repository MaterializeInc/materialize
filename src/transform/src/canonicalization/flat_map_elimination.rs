// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! For a `FlatMap` where the table function's arguments are all constants, turns it into `Map` if
//! only 1 row is produced by the table function, or turns it into an empty constant collection if 0
//! rows are produced by the table function.
//!
//! It does an additional optimization on the `Wrap` table function: when `Wrap`'s width is larger
//! than its number of arguments, it removes the `FlatMap Wrap ...`, because such `Wrap`s would have
//! no effect.
//!
//! A `FlatMap` with constant arguments whose output is equated to an input expression by a `Filter`
//! above it becomes a `Filter` on its input that tests the expression against each element. This is
//! the shape decorrelation gives `<expr> = ANY(<constant array>)` and `<expr> IN (VALUES ..)`, and
//! the filter lets `LiteralConstraints` serve it from an index on `<expr>`.

use std::collections::{BTreeMap, BTreeSet};

use itertools::Itertools;
use mz_expr::func::variadic::Or;
use mz_expr::visit::Visit;
use mz_expr::{BinaryFunc, Columns, MirRelationExpr, MirScalarExpr, TableFunc};
use mz_ore::collections::CollectionExt;
use mz_repr::{Diff, ReprScalarType, Row, RowArena};

use crate::TransformCtx;

/// Attempts to eliminate FlatMaps that are sure to have 0 or 1 results on each input row.
#[derive(Debug)]
pub struct FlatMapElimination;

impl crate::Transform for FlatMapElimination {
    fn name(&self) -> &'static str {
        "FlatMapElimination"
    }

    #[mz_ore::instrument(
        target = "optimizer",
        level = "debug",
        fields(path.segment = "flat_map_elimination")
    )]
    fn actually_perform_transform(
        &self,
        relation: &mut MirRelationExpr,
        _: &mut TransformCtx,
    ) -> Result<(), crate::TransformError> {
        relation.visit_mut_post(&mut Self::action);
        mz_repr::explain::trace_plan(&*relation);
        Ok(())
    }
}

impl FlatMapElimination {
    /// Rewrites `Filter(key = #e)(FlatMap f(<literals>)(X))`, where `#e` is the sole output column
    /// of `f` and `key` reads only columns of `X`, into
    /// `Filter(rest)(Map(key)(Union_i Filter(key = l1 OR .. OR key = ln)(X)))`.
    ///
    /// Branch `i` tests the non-null elements that `f` produces at least `i` times, so each row of
    /// `X` keeps the multiplicity the `FlatMap` gave it.
    fn equality_filter_over_literal_flat_map(relation: &mut MirRelationExpr) {
        let MirRelationExpr::Filter { input, predicates } = relation else {
            return;
        };
        let MirRelationExpr::FlatMap {
            func,
            exprs,
            input: inner,
        } = &**input
        else {
            return;
        };
        let out_types = func.output_type().column_types;
        // `Map(key)` reproduces `#e` only when equal values have equal encodings.
        if out_types.len() != 1 || contains_float(&out_types[0].scalar_type) {
            return;
        }
        let elem_type = out_types[0].scalar_type.clone();
        let e = inner.arity();
        let Some(args) = exprs
            .iter()
            .map(|x| x.as_literal_non_error())
            .collect::<Option<Vec<_>>>()
        else {
            return;
        };
        let Some((pos, key, e_first, eq)) = predicates.iter().enumerate().find_map(|(i, p)| {
            let MirScalarExpr::CallBinary {
                func: eq @ BinaryFunc::Eq(_),
                expr1,
                expr2,
            } = p
            else {
                return None;
            };
            let (key, e_first) = if expr1.as_column() == Some(e) {
                (expr2, true)
            } else if expr2.as_column() == Some(e) {
                (expr1, false)
            } else {
                return None;
            };
            let mut support = BTreeSet::new();
            key.support_into(&mut support);
            if support.iter().any(|c| *c >= e) {
                return None;
            }
            Some((i, (**key).clone(), e_first, eq.clone()))
        }) else {
            return;
        };
        let arena = RowArena::new();
        let Ok(rows) = func.eval(&args, &arena) else {
            return;
        };
        let mut counts = BTreeMap::<Row, i64>::new();
        for (row, diff) in rows {
            if !diff.is_positive() {
                return;
            }
            // `key = NULL` is never true.
            if row.unpack_first().is_null() {
                continue;
            }
            *counts.entry(row).or_default() += diff.into_inner();
        }
        let max = counts.values().copied().max().unwrap_or(1);
        let typ = inner.typ();
        let branches = (1..=max)
            .map(|level| {
                let disjuncts = counts
                    .iter()
                    .filter(|(_, c)| **c >= level)
                    .map(|(row, _)| {
                        let lit = MirScalarExpr::literal_ok(row.unpack_first(), elem_type.clone());
                        if e_first {
                            lit.call_binary(key.clone(), eq.clone())
                        } else {
                            key.clone().call_binary(lit, eq.clone())
                        }
                    })
                    .collect::<Vec<_>>();
                let pred = match disjuncts.len() {
                    0 => MirScalarExpr::literal_false(),
                    1 => disjuncts.into_element(),
                    _ => MirScalarExpr::call_variadic(Or, disjuncts),
                };
                inner.clone().filter([pred])
            })
            .collect::<Vec<_>>();
        let mut rest = predicates.clone();
        rest.remove(pos);
        *relation = MirRelationExpr::union_many(branches, typ)
            .map(vec![key])
            .filter(rest);
    }

    /// Apply `FlatMapElimination` to the root of the given `MirRelationExpr`.
    pub fn action(relation: &mut MirRelationExpr) {
        Self::equality_filter_over_literal_flat_map(relation);
        // Treat Wrap specially: we can sometimes optimize it out even when it has non-literal
        // arguments.
        //
        // (No need to look for WithOrdinality here, as that never occurs with Wrap: users can't
        // call Wrap directly; we only create calls to Wrap ourselves, and we don't use
        // WithOrdinality on it.)
        if let MirRelationExpr::FlatMap { func, exprs, input } = relation {
            if let TableFunc::Wrap { width, .. } = func {
                if *width >= exprs.len() {
                    *relation = input.take_dangerous().map(std::mem::take(exprs));
                }
            }
        }
        // For all other table functions (and Wraps that are not covered by the above), check
        // whether all arguments are literals (with no errors), in which case we'll evaluate the
        // table function and check how many output rows it has, and maybe turn the FlatMap into
        // something simpler.
        if let MirRelationExpr::FlatMap { func, exprs, input } = relation {
            if let Some(args) = exprs
                .iter()
                .map(|e| e.as_literal_non_error())
                .collect::<Option<Vec<_>>>()
            {
                let temp_storage = RowArena::new();
                let (first, second) = match func.eval(&args, &temp_storage) {
                    Ok(mut r) => (r.next(), r.next()),
                    // don't play with errors
                    Err(_) => return,
                };
                match (first, second) {
                    // The table function evaluated to an empty collection.
                    (None, _) => {
                        relation.take_safely(None);
                    }
                    // The table function evaluated to a collection with exactly 1 row.
                    (Some((first_row, Diff::ONE)), None) => {
                        let types = func.output_type().column_types;
                        let map_exprs = first_row
                            .into_iter()
                            .zip_eq(types)
                            .map(|(d, typ)| MirScalarExpr::literal_ok(d, typ.scalar_type))
                            .collect();
                        *relation = input.take_dangerous().map(map_exprs);
                    }
                    // The table function evaluated to a collection with more than 1 row; nothing to do.
                    _ => {}
                }
            }
        }
    }
}

/// Whether values of `typ` can compare equal under `=` while their encodings differ, as `-0.0`
/// and `0.0` do.
fn contains_float(typ: &ReprScalarType) -> bool {
    match typ {
        ReprScalarType::Float32 | ReprScalarType::Float64 => true,
        ReprScalarType::Array(inner)
        | ReprScalarType::List {
            element_type: inner,
        }
        | ReprScalarType::Map { value_type: inner }
        | ReprScalarType::Range {
            element_type: inner,
        } => contains_float(inner),
        ReprScalarType::Record { fields } => fields.iter().any(|f| contains_float(&f.scalar_type)),
        _ => false,
    }
}
