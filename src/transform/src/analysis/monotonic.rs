// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Analysis that determines the logical monotonicity of an expression.
//!
//! Expressions are logically monotonic if their inputs are monotonic, and they
//! do not introduce any retractions. This analysis conservatively requires
//! monotonicity at individual iteration timestamps as well, as operators can
//! observe those updates before consolidation.

use std::collections::BTreeSet;

use mz_expr::{Id, MirRelationExpr};
use mz_repr::GlobalId;

use crate::analysis::{Analysis, Derived};

/// Determines the logical monotonicity of an expression.
#[derive(Debug)]
pub struct Monotonic {
    global_monotonic_ids: BTreeSet<GlobalId>,
}

impl Monotonic {
    /// A monotonicity analyser provided with the set of Global IDs that are known to be monotonic.
    pub fn new(global_monotonic_ids: BTreeSet<GlobalId>) -> Self {
        Self {
            global_monotonic_ids,
        }
    }

    #[inline]
    fn has_monotonic_children(
        expr: &MirRelationExpr,
        index: usize,
        results: &[bool],
        depends: &Derived,
    ) -> bool {
        depends
            .children_of_rev(index, expr.children().count())
            .fold(true, |acc, child| acc && results[child])
    }
}

// No lattice or fixpoint iteration is needed, since recursive references always
// return false. Ordinary Let bindings precede their Gets in analysis order.
impl Analysis for Monotonic {
    type Value = bool;

    fn derive(
        &self,
        expr: &MirRelationExpr,
        index: usize,
        results: &[Self::Value],
        depends: &Derived,
    ) -> Self::Value {
        use Id::*;
        match expr {
            MirRelationExpr::Get { id: Global(id), .. } => self.global_monotonic_ids.contains(id),
            MirRelationExpr::Get { id: Local(id), .. } => {
                // New data can cause an existing row to be derived in an earlier
                // iteration, retracting it at a later iteration. The retraction
                // can reach downstream operators even outside the recursive scope,
                // so logical monotonicity at the outer timestamp is not sufficient.
                if depends.is_recursive_binding(id) {
                    return false;
                }
                let index = *depends
                    .bindings()
                    .get(id)
                    .expect("Dependency info not found");
                *results.get(index).unwrap_or(&false)
            }
            // Monotonic iff their input is.
            MirRelationExpr::Project { .. }
            | MirRelationExpr::Map { .. }
            | MirRelationExpr::ArrangeBy { .. }
            | MirRelationExpr::Threshold { .. }
            | MirRelationExpr::Let { .. }
            | MirRelationExpr::LetRec { .. } => results[index - 1],
            // Monotonic iff all inputs are.
            MirRelationExpr::Union { .. } | MirRelationExpr::Join { .. } => {
                Self::has_monotonic_children(expr, index, results, depends)
            }
            // Any set limit or offset can result in retractions when input data arrive.
            // If neither limit nor offset are set, the TopK stage will eventually be optimized out.
            MirRelationExpr::TopK { .. } => false,
            MirRelationExpr::Negate { .. } => false,
            MirRelationExpr::Filter { predicates, .. } => {
                let is_monotonic = results[index - 1];
                // Temporal predicates can introduce non-monotonicity, as they
                // can result in the future removal of records.
                // TODO: this could be improved to only restrict if upper bounds
                // are present, as temporal lower bounds only delay introduction.
                is_monotonic && !predicates.iter().any(|p| p.contains_temporal())
            }
            MirRelationExpr::Reduce { aggregates, .. } => {
                // Reduce is monotonic iff its input is, and it is a "distinct"
                // with no aggregate values; otherwise it may need to retract.
                results[index - 1] && aggregates.is_empty()
            }
            MirRelationExpr::FlatMap { func, .. } => {
                results[index - 1] && func.preserves_monotonicity()
            }
            MirRelationExpr::Constant { rows: Ok(rows), .. } => {
                rows.iter().all(|(_, diff)| diff.is_positive())
            }
            // TODO: database-issues#8337 (Investigate if constant expressions with error rows can be marked monotonic)
            MirRelationExpr::Constant { rows: Err(_), .. } => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use mz_expr::LocalId;
    use mz_repr::ReprRelationType;
    use mz_repr::optimize::OptimizerFeatures;

    use super::*;
    use crate::analysis::DerivedBuilder;

    #[mz_ore::test]
    fn recursive_get_breaks_monotonicity() {
        let id = LocalId::new(0);
        let source_id = GlobalId::User(1);
        let typ = ReprRelationType::new(vec![]);
        let source = MirRelationExpr::global_get(source_id, typ.clone());
        let get = MirRelationExpr::local_get(id, typ);
        let features = OptimizerFeatures {
            enable_letrec_fixpoint_analysis: true,
            ..Default::default()
        };

        // Ordinary local bindings still pass on monotonicity.
        let expr = MirRelationExpr::Let {
            id,
            value: Box::new(source.clone()),
            body: Box::new(get.clone()),
        };
        let mut builder = DerivedBuilder::new(&features);
        builder.require(Monotonic::new(BTreeSet::from([source_id])));
        let derived = builder.visit(&expr);
        assert_eq!(derived.as_view().value::<Monotonic>(), Some(&true));

        // Both the recursive value and the body depend on the recursive Get.
        let expr = MirRelationExpr::LetRec {
            ids: vec![id],
            values: vec![source.union(get.clone()).distinct()],
            limits: vec![None],
            body: Box::new(get),
        };
        let mut builder = DerivedBuilder::new(&features);
        builder.require(Monotonic::new(BTreeSet::from([source_id])));
        let derived = builder.visit(&expr);
        assert_eq!(derived.as_view().value::<Monotonic>(), Some(&false));
        for child in derived.as_view().children_rev() {
            assert_eq!(child.value::<Monotonic>(), Some(&false));
        }
    }
}
