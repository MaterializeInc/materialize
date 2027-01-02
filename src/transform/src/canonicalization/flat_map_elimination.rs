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
//! A `FlatMap` with constant arguments whose output a `Filter` above it equates to an expression
//! over the `FlatMap`'s input no longer runs the table function for every input row. This is the
//! shape decorrelation gives `<expr> = ANY(<constant array>)` and `<expr> IN (VALUES ..)`.

use std::collections::BTreeSet;

use itertools::Itertools;
use mz_expr::func::variadic::Or;
use mz_expr::visit::Visit;
use mz_expr::{BinaryFunc, Columns, MirRelationExpr, MirScalarExpr, TableFunc};
use mz_ore::collections::CollectionExt;
use mz_repr::{Diff, ReprRelationType, ReprScalarType, RowArena};

use crate::TransformCtx;

/// The most elements that [`FlatMapElimination`] tests with a `Filter`.
///
/// `LiteralConstraints` stops turning such a `Filter` into index lookups at a predicate size of
/// 1000, which is about 330 elements. On a 100k-row table, 300 elements were still looked up
/// and 1000 took a full scan. Without an index the `Filter` costs time per row and element,
/// 0.5 s at 100 elements and 1.7 s at 300 for that table, where the join took 0.06 s at any
/// count.
///
/// The constant has to stay within what `LiteralConstraints` looks up, or an indexed input
/// pays that per-row cost too. `test/sqllogictest/transform/flat_map_literal_filter.slt` plans
/// exactly this many elements and fails when they are no longer looked up.
const MAX_FILTER_ELEMENTS: usize = 100;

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
        ctx: &mut TransformCtx,
    ) -> Result<(), crate::TransformError> {
        let equality_rewrite = ctx.features.enable_flat_map_equality_rewrite;
        relation.visit_mut_post(&mut |e| Self::action(e, equality_rewrite));
        mz_repr::explain::trace_plan(&*relation);
        Ok(())
    }
}

impl FlatMapElimination {
    /// Rewrites `Filter(key = #e)(FlatMap f(<literals>)(X))`, where `#e` is the sole output column
    /// of `f` and `key` reads only columns of `X`.
    ///
    /// Up to [`MAX_FILTER_ELEMENTS`] elements without duplicates become
    /// `Map(<matched element>)(Filter(key = l1 OR .. OR key = ln)(X))`, which `LiteralConstraints`
    /// can serve from an index on `key`. Anything else becomes a cross join of `X` with `f`
    /// applied to a single row, which `PredicatePushdown` turns into a join on `key = #e`.
    fn equality_filter_over_literal_flat_map(relation: &mut MirRelationExpr) {
        let MirRelationExpr::Filter { input, predicates } = relation else {
            return;
        };
        let MirRelationExpr::FlatMap {
            func,
            exprs,
            input: inner,
        } = &mut **input
        else {
            return;
        };
        let out_types = func.output_type().column_types;
        // A join and an index lookup match `key` to an element by encoding, so both forms would
        // lose the rows where `key` is `-0.0` and the element is `0.0`.
        if out_types.len() != 1 || contains_float(&out_types[0].scalar_type) {
            return;
        }
        let e = inner.arity();
        // Unpack `key = #e` or `#e = key`.
        let Some((pos, key, eq)) = predicates.iter().enumerate().find_map(|(i, p)| {
            let MirScalarExpr::CallBinary {
                func: eq @ BinaryFunc::Eq(_),
                expr1,
                expr2,
            } = p
            else {
                return None;
            };
            let key = if expr1.as_column() == Some(e) {
                expr2
            } else if expr2.as_column() == Some(e) {
                expr1
            } else {
                return None;
            };
            let support = key.support();
            (!support.is_empty() && support.iter().all(|c| *c < e))
                .then(|| (i, (**key).clone(), eq.clone()))
        }) else {
            return;
        };
        // The elements to test `key` against in a `Filter`, if that form applies.
        let elements = {
            let Some(args) = exprs
                .iter()
                .map(|x| x.as_literal_non_error())
                .collect::<Option<Vec<_>>>()
            else {
                return;
            };
            let arena = RowArena::new();
            // The `FlatMap` does not run `f` over an empty `X`, and both rewrites do.
            let Ok(rows) = func.eval(&args, &arena) else {
                return;
            };
            let mut elements = Some(BTreeSet::new());
            for (i, (row, diff)) in rows.enumerate() {
                // `key = NULL` is never true.
                let is_null = row.unpack_first().is_null();
                let fits = i < MAX_FILTER_ELEMENTS
                    && diff == Diff::ONE
                    && (is_null || elements.as_mut().is_some_and(|e| e.insert(row)));
                if !fits {
                    elements = None;
                    break;
                }
            }
            elements
        };
        if let Some(elements) = elements {
            let elem_type = out_types.into_element().scalar_type;
            // `#e` is the element that matched. `key` can equal it and still differ from it, as
            // a numeric with another scale does. The `Filter` keeps only rows that match an
            // element, so the last element needs no test and `#e` is never null.
            let mut matched = None;
            let mut tests = Vec::new();
            for row in elements.iter().rev() {
                let lit = MirScalarExpr::literal_ok(row.unpack_first(), elem_type.clone());
                let test = key.clone().call_binary(lit.clone(), eq.clone());
                matched = Some(match matched {
                    Some(rest) => test.clone().if_then_else(lit, rest),
                    None => lit,
                });
                tests.push(test);
            }
            tests.reverse();
            // Without elements the `Filter` keeps no rows.
            let matched = matched.unwrap_or_else(|| MirScalarExpr::literal_null(elem_type));
            let test = match tests.len() {
                0 => MirScalarExpr::literal_false(),
                1 => tests.into_element(),
                _ => MirScalarExpr::call_variadic(Or, tests),
            };
            let inner = inner.take_dangerous();
            let mut rest = std::mem::take(predicates);
            rest.remove(pos);
            *relation = inner.filter([test]).map(vec![matched]).filter(rest);
        } else {
            let unit = MirRelationExpr::constant(vec![vec![]], ReprRelationType::new(vec![]));
            let elements = unit.flat_map(func.clone(), std::mem::take(exprs));
            let joined = inner.take_dangerous().product(elements);
            **input = joined;
        }
    }

    /// Apply `FlatMapElimination` to the root of the given `MirRelationExpr`.
    ///
    /// `equality_rewrite` is the `enable_flat_map_equality_rewrite` feature flag.
    pub fn action(relation: &mut MirRelationExpr, equality_rewrite: bool) {
        if equality_rewrite {
            Self::equality_filter_over_literal_flat_map(relation);
        }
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
