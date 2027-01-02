// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Lower a validated subset of RenderPlan into a DDIR scope graph.

use std::collections::{BTreeMap, BTreeSet};

use ddir::embedding::{self, PreparedProgram, corgi::Shape};
use ddir::ir::LinearOp;
use ddir::scope_ir::{Export, Import, Item, Node, Program, Ref, Scope, Source};
use mz_compute_types::dataflows::RenderDataflowDescription;
use mz_compute_types::plan::join::{JoinClosure, JoinPlan};
use mz_compute_types::plan::render_plan::{Expr, LetFreePlan, RenderPlan};
use mz_compute_types::plan::scalar::LirScalarExpr;
use mz_compute_types::plan::{ArrangementStrategy, AvailableCollections, GetPlan, LirId};
use mz_expr::{Id, MapFilterProject, MfpPlan, SafeMfpPlan};
use mz_repr::{
    Datum, Diff, GlobalId, ReprColumnType, ReprRelationType, ReprScalarType, StableRow, Timestamp,
};

use super::{Refusal, scalar};

type Schema = Vec<ReprColumnType>;
type Result<T> = std::result::Result<T, Refusal>;

// Always keep a canonical, unit-key row reference. Additional arrangements retain
// the exact LIR key/value schema; a Get may access a thinned row via one of those.
#[derive(Clone)]
struct Relation {
    rows: Ref,
    schema: Schema,
    arrangements: BTreeMap<Vec<LirScalarExpr>, Arrangement>,
    errors: usize,
}

#[derive(Clone)]
struct Arrangement {
    reference: Ref,
    key: Vec<usize>,
    thinning: Vec<usize>,
}

pub(super) enum Input {
    Import(Id, Schema),
    Constant(Vec<(StableRow, Timestamp, Diff)>, Schema),
}

pub(super) enum Errors {
    Input(usize),
    Concat(Vec<usize>),
    Distinct(usize),
    // Checked MFP error branch is exported separately from its rows.
    Evaluated(usize),
}

pub(super) struct Output {
    pub id: Option<GlobalId>,
    pub index: usize,
    pub schema: Schema,
    pub errors: usize,
}

pub(in crate::render) struct PreparedPlan {
    pub(super) program: PreparedProgram,
    pub(super) inputs: Vec<Input>,
    pub(super) errors: Vec<Errors>,
    pub(super) outputs: Vec<Output>,
}

struct Builder {
    root: Scope,
    imports: Vec<Input>,
    errors: Vec<Errors>,
    outputs: Vec<Output>,
    distinct_errors: bool,
    allow_constants: bool,
    globals: BTreeMap<Id, Relation>,
}

fn product(types: &[ReprColumnType]) -> Result<Shape> {
    if types.is_empty() {
        return Ok(Shape::Unit);
    }
    Ok(Shape::Prod(
        types
            .iter()
            .map(scalar::column_shape)
            .collect::<std::result::Result<_, _>>()?,
    ))
}

fn raw_paths(arity: usize) -> Vec<Vec<usize>> {
    (0..arity).map(|i| vec![1, i]).collect()
}

fn select(schema: &[ReprColumnType], indexes: &[usize]) -> Result<Schema> {
    indexes
        .iter()
        .map(|i| {
            schema
                .get(*i)
                .cloned()
                .ok_or_else(|| Refusal::from("column out of range"))
        })
        .collect()
}

fn layout(keys: &[LirScalarExpr], schema: &[ReprColumnType]) -> Result<Vec<usize>> {
    let key = keys
        .iter()
        .map(|expr| match expr {
            LirScalarExpr::Column(c, _) if *c < schema.len() => Ok(*c),
            _ => Err(Refusal::from("computed arrangement keys")),
        })
        .collect::<Result<Vec<_>>>()?;
    if key.is_empty() || key.iter().collect::<BTreeSet<_>>().len() != key.len() {
        return Err("empty or duplicate arrangement key".into());
    }
    // The first implementation refuses nullable keys; SQL equality, equivalence
    // classes and grouping equality are not interchangeable.
    if key.iter().any(|i| schema[*i].nullable) {
        return Err("nullable arrangement key".into());
    }
    Ok(key)
}

fn complement(arity: usize, keys: &[usize]) -> Vec<usize> {
    (0..arity).filter(|i| !keys.contains(i)).collect()
}

fn identity(arity: usize) -> SafeMfpPlan<LirScalarExpr> {
    SafeMfpPlan::from_mfp(MapFilterProject::new(arity))
}

fn constant_type(rows: &[(StableRow, Timestamp, Diff)]) -> Result<Schema> {
    // RenderPlan retains no schema for a Constant. Nonempty, non-null primitive
    // literals can be typed by inspection. Refuse empty/null/error constants until
    // their input schemas are carried by the plan, not inferred speculatively.
    let Some((first, _, _)) = rows.first() else {
        return Err("constant without type information".into());
    };
    let infer = |datum| match datum {
        Datum::Int64(_) => Ok(ReprScalarType::Int64),
        Datum::Int32(_) => Ok(ReprScalarType::Int32),
        Datum::Int16(_) => Ok(ReprScalarType::Int16),
        Datum::True | Datum::False => Ok(ReprScalarType::Bool),
        _ => Err(Refusal::from("constant datum type")),
    };
    let schema = first
        .0
        .iter()
        .map(|datum| {
            Ok(ReprColumnType {
                scalar_type: infer(datum)?,
                nullable: false,
            })
        })
        .collect::<Result<Schema>>()?;
    for (row, _, _) in rows.iter().skip(1) {
        let types = row.0.iter().map(infer).collect::<Result<Vec<_>>>()?;
        if !types.iter().eq(schema.iter().map(|t| &t.scalar_type)) {
            return Err("inconsistent constant type".into());
        }
    }
    Ok(schema)
}

impl Builder {
    fn new(distinct_errors: bool, allow_constants: bool) -> Self {
        Self {
            root: Scope {
                name: "MaterializeDDIR".into(),
                ..Default::default()
            },
            imports: Vec::new(),
            errors: Vec::new(),
            outputs: Vec::new(),
            distinct_errors,
            allow_constants,
            globals: BTreeMap::new(),
        }
    }

    fn error(&mut self, op: Errors) -> usize {
        let index = self.errors.len();
        self.errors.push(op);
        index
    }

    fn node(&mut self, node: Node, label: String) -> Ref {
        let index = self.root.items.len();
        self.root.items.push(Item::Op(node));
        self.root.labels.push(label);
        Ref::Local(index)
    }

    fn import(&mut self, input: Input) -> Result<Relation> {
        let schema = match &input {
            Input::Import(_, schema) | Input::Constant(_, schema) => schema.clone(),
        };
        let index = self.imports.len();
        self.root.imports.push(Import {
            name: format!("input_{index}"),
            from: Source::Input(index),
            shape: Some((Shape::Unit, product(&schema)?)),
        });
        self.imports.push(input);
        let errors = self.error(Errors::Input(index));
        Ok(Relation {
            rows: Ref::Import(index),
            schema,
            errors,
            arrangements: BTreeMap::new(),
        })
    }

    fn output(&mut self, id: Option<GlobalId>, relation: Relation) -> Result<()> {
        let index = self.root.exports.len();
        self.root.exports.push(Export {
            name: format!("output_{index}"),
            value: relation.rows,
            shape: Some((Shape::Unit, product(&relation.schema)?)),
        });
        self.outputs.push(Output {
            id,
            index,
            schema: relation.schema,
            errors: relation.errors,
        });
        Ok(())
    }

    fn finish(self) -> Result<PreparedPlan> {
        let program = embedding::prepare(Program { root: self.root })?;
        Ok(PreparedPlan {
            program,
            inputs: self.imports,
            errors: self.errors,
            outputs: self.outputs,
        })
    }

    fn lower_plan(&mut self, plan: &RenderPlan) -> Result<Relation> {
        // Global objects are shared across plans, locals are scoped to this one.
        let mut bindings = self.globals.clone();
        for stage in &plan.binds {
            if !stage.recs.is_empty() {
                return Err("recursive bindings".into());
            }
            for binding in &stage.lets {
                let mut relation = self.lower_body(&binding.value, &bindings)?;
                if self.distinct_errors {
                    relation.errors = self.error(Errors::Distinct(relation.errors));
                }
                bindings.insert(Id::Local(binding.id), relation);
            }
        }
        self.lower_body(&plan.body, &bindings)
    }

    fn lower_body(
        &mut self,
        plan: &LetFreePlan,
        bindings: &BTreeMap<Id, Relation>,
    ) -> Result<Relation> {
        // LetFreePlan is already topologically sorted; no recursion in the walk.
        let (mut nodes, root, order) = plan.clone().destruct();
        let mut rendered = BTreeMap::new();
        for id in order {
            let node = nodes.remove(&id).ok_or("absent LIR node")?;
            let result = self
                .lower_node(id, node.expr, &rendered, bindings)
                .map_err(|refusal| Refusal(format!("LIR {id}: {refusal}")))?;
            rendered.insert(id, result);
        }
        rendered
            .remove(&root)
            .ok_or_else(|| "absent LIR root".into())
    }

    fn lower_node(
        &mut self,
        id: LirId,
        expr: Expr,
        rendered: &BTreeMap<LirId, Relation>,
        bindings: &BTreeMap<Id, Relation>,
    ) -> Result<Relation> {
        let input = |id| {
            rendered
                .get(&id)
                .cloned()
                .ok_or_else(|| Refusal::from("absent LIR dependency"))
        };
        let label = format!("LIR {id}");
        match expr {
            Expr::Constant { rows } => {
                // Constants are partitioned among replica workers before
                // rendering (even an error Constant can be Ok(empty) on
                // other workers). Without a globally supplied type, reading
                // local samples could make workers select different graphs.
                if !self.allow_constants {
                    return Err("partitioned Constant without type metadata".into());
                }
                let rows =
                    rows.map_err(|_| Refusal::from("error constant without type information"))?;
                let schema = constant_type(&rows)?;
                self.import(Input::Constant(rows, schema))
            }
            Expr::Get { id, keys, plan } => {
                let mut relation = bindings.get(&id).cloned().ok_or("unbound Get")?;
                match plan {
                    GetPlan::PassArrangements => {
                        for (key, _, thinning) in &keys.arranged {
                            let arr = relation
                                .arrangements
                                .get(key)
                                .ok_or("missing Get arrangement")?;
                            if &arr.thinning != thinning {
                                return Err("Get arrangement thinning".into());
                            }
                        }
                        relation
                            .arrangements
                            .retain(|key, _| keys.arranged.iter().any(|(k, _, _)| k == key));
                        Ok(relation)
                    }
                    GetPlan::Collection(mfp) => self.mfp(relation, &mfp, None, label),
                    GetPlan::Arrangement(key, seek, mfp) => {
                        if seek.is_some() {
                            return Err("literal arrangement seek".into());
                        }
                        self.mfp(relation, &mfp, Some(&key), label)
                    }
                }
            }
            Expr::Mfp {
                input: index,
                mfp,
                input_key_val,
            } => {
                let relation = input(index)?;
                let key = match &input_key_val {
                    Some((_, Some(_))) => return Err("literal arrangement seek".into()),
                    Some((key, None)) => Some(key.as_slice()),
                    None => None,
                };
                // The legacy renderer returns the entire bundle for identity MFP.
                if mfp.is_identity() {
                    return Ok(relation);
                }
                self.mfp(relation, &mfp, key, label)
            }
            Expr::Negate { input: index } => {
                let relation = input(index)?;
                let rows = self.node(
                    Node::Linear {
                        input: relation.rows,
                        ops: vec![LinearOp::Negate],
                    },
                    label,
                );
                // Legacy Negate passes the error branch through unchanged.
                Ok(Relation {
                    rows,
                    arrangements: BTreeMap::new(),
                    ..relation
                })
            }
            Expr::Union {
                inputs,
                consolidate_output,
                temporal_bucketing_strategies,
            } => {
                if consolidate_output {
                    return Err("consolidating Union".into());
                }
                if temporal_bucketing_strategies
                    .iter()
                    .any(|s| *s != ArrangementStrategy::Direct)
                {
                    return Err("temporal Union".into());
                }
                let relations = inputs.into_iter().map(input).collect::<Result<Vec<_>>>()?;
                let schema = relations.first().ok_or("empty Union")?.schema.clone();
                if relations.iter().any(|r| r.schema != schema) {
                    return Err("Union schema mismatch".into());
                }
                let rows = self.node(
                    Node::Concat(relations.iter().map(|r| r.rows.clone()).collect()),
                    label,
                );
                let errors =
                    self.error(Errors::Concat(relations.iter().map(|r| r.errors).collect()));
                Ok(Relation {
                    rows,
                    schema,
                    errors,
                    arrangements: BTreeMap::new(),
                })
            }
            Expr::ArrangeBy {
                input: index,
                input_key,
                input_mfp,
                forms,
                strategy,
            } => {
                if strategy != ArrangementStrategy::Direct {
                    return Err("temporal ArrangeBy".into());
                }
                let relation = input(index)?;
                // Since canonical rows are retained, ArrangeBy's input MFP is only
                // the reconstruction used when legacy has no raw collection. Do
                // not evaluate a nontrivial reconstruction against those rows.
                if input_key.is_some() || !input_mfp.is_identity() {
                    return Err("ArrangeBy input reconstruction".into());
                }
                self.arrange_forms(relation, forms, &label)
            }
            Expr::Join { inputs, plan } => {
                let relations = inputs.into_iter().map(input).collect::<Result<Vec<_>>>()?;
                self.join(relations, plan, &label)
            }
            Expr::FlatMap { .. } => Err("FlatMap".into()),
            Expr::Reduce { .. } => Err("Reduce".into()),
            Expr::TopK { .. } => Err("TopK".into()),
            Expr::Threshold { .. } => Err("Threshold".into()),
        }
    }

    fn arrangement_input(
        &self,
        relation: &Relation,
        key: &[LirScalarExpr],
    ) -> Result<(Ref, Schema, Vec<Vec<usize>>)> {
        let arr = relation
            .arrangements
            .get(key)
            .ok_or("missing arrangement")?;
        let mut schema = select(&relation.schema, &arr.key)?;
        schema.extend(select(&relation.schema, &arr.thinning)?);
        let paths = (0..arr.key.len())
            .map(|i| vec![0, i])
            .chain((0..arr.thinning.len()).map(|i| vec![1, i]))
            .collect();
        Ok((arr.reference.clone(), schema, paths))
    }

    fn mfp(
        &mut self,
        relation: Relation,
        mfp: &MfpPlan<LirScalarExpr>,
        key: Option<&[LirScalarExpr]>,
        label: String,
    ) -> Result<Relation> {
        if mfp.has_temporal_bounds() {
            return Err("temporal MFP".into());
        }
        // Collection(Get) usually has an identity MFP; canonical rows already have
        // the right schema. Retain arrangements for an identity read.
        if mfp.is_identity() && key.is_none() {
            return Ok(relation);
        }
        let (reference, schema, paths) = match key {
            Some(key) => self.arrangement_input(&relation, key)?,
            None => (
                relation.rows.clone(),
                relation.schema.clone(),
                raw_paths(relation.schema.len()),
            ),
        };
        self.scalar_mfp(
            reference,
            &schema,
            &paths,
            mfp.safe_mfp(),
            relation.errors,
            label,
        )
    }

    fn scalar_mfp(
        &mut self,
        reference: Ref,
        input: &[ReprColumnType],
        paths: &[Vec<usize>],
        mfp: &SafeMfpPlan<LirScalarExpr>,
        errors: usize,
        label: String,
    ) -> Result<Relation> {
        match scalar::compile_mfp(mfp, input, paths, &[]) {
            Ok((ops, schema)) => {
                let rows = self.node(
                    Node::Linear {
                        input: reference,
                        ops,
                    },
                    label,
                );
                Ok(Relation {
                    rows,
                    schema,
                    errors,
                    arrangements: BTreeMap::new(),
                })
            }
            Err(total_refusal) => {
                let checked =
                    scalar::compile_checked_mfp(mfp, input, paths, &[]).map_err(|reason| {
                        format!("scalar refused (total: {total_refusal}; checked: {reason})")
                    })?;
                let evaluated = self.node(
                    Node::Linear {
                        input: reference,
                        ops: vec![LinearOp::Project(checked.evaluate)],
                    },
                    format!("{label}: evaluate"),
                );
                let rows = self.node(
                    Node::Linear {
                        input: evaluated.clone(),
                        ops: checked.ok,
                    },
                    format!("{label}: rows"),
                );
                let error_branch = self.node(
                    Node::Linear {
                        input: evaluated,
                        ops: checked.err,
                    },
                    format!("{label}: errors"),
                );
                let index = self.root.exports.len();
                self.root.exports.push(Export {
                    name: format!("scalar_error_{index}"),
                    value: error_branch,
                    shape: Some((Shape::Unit, Shape::List(Box::new(Shape::Int)))),
                });
                let generated = self.error(Errors::Evaluated(index));
                let errors = self.error(Errors::Concat(vec![errors, generated]));
                Ok(Relation {
                    rows,
                    schema: checked.output,
                    errors,
                    arrangements: BTreeMap::new(),
                })
            }
        }
    }

    // A join closure's error multiplicity follows the join's physical staging.
    // Step six only introduces the checked path for standalone MFP (including
    // Get). Until we validate fallible join closures, refuse them at preflight.
    fn scalar_mfp_total(
        &mut self,
        reference: Ref,
        input: &[ReprColumnType],
        paths: &[Vec<usize>],
        mfp: &SafeMfpPlan<LirScalarExpr>,
        errors: usize,
        label: String,
    ) -> Result<Relation> {
        let (ops, schema) = scalar::compile_mfp(mfp, input, paths, &[])?;
        let rows = self.node(
            Node::Linear {
                input: reference,
                ops,
            },
            label,
        );
        Ok(Relation {
            rows,
            schema,
            errors,
            arrangements: BTreeMap::new(),
        })
    }

    fn arrangement(
        &mut self,
        relation: &Relation,
        key_exprs: &[LirScalarExpr],
        label: &str,
    ) -> Result<Arrangement> {
        if let Some(arrangement) = relation.arrangements.get(key_exprs) {
            return Ok(arrangement.clone());
        }
        let key = layout(key_exprs, &relation.schema)?;
        let thinning = complement(relation.schema.len(), &key);
        let (ops, _) = scalar::compile_mfp(
            &identity(relation.schema.len()),
            &relation.schema,
            &raw_paths(relation.schema.len()),
            &key,
        )?;
        let keyed = self.node(
            Node::Linear {
                input: relation.rows.clone(),
                ops,
            },
            format!("{label}: key"),
        );
        let reference = self.node(Node::Arrange(keyed), format!("{label}: arrange"));
        Ok(Arrangement {
            reference,
            key,
            thinning,
        })
    }

    fn arrange_forms(
        &mut self,
        mut relation: Relation,
        forms: AvailableCollections,
        label: &str,
    ) -> Result<Relation> {
        for (key, permutation, thinning) in forms.arranged {
            let arr = self.arrangement(&relation, &key, label)?;
            let physical = arr
                .key
                .iter()
                .chain(arr.thinning.iter())
                .copied()
                .collect::<Vec<_>>();
            if arr.thinning != thinning
                || permutation.len() != relation.schema.len()
                || permutation
                    .iter()
                    .enumerate()
                    .any(|(col, pos)| physical.get(*pos) != Some(&col))
            {
                return Err("noncanonical arrangement permutation or thinning".into());
            }
            relation.arrangements.insert(key, arr);
        }
        Ok(relation)
    }

    fn join(&mut self, relations: Vec<Relation>, plan: JoinPlan, label: &str) -> Result<Relation> {
        let JoinPlan::Linear(plan) = plan else {
            return Err("delta join".into());
        };
        if relations.len() != 2 || plan.stage_plans.len() != 1 {
            return Err("multiway linear join".into());
        }
        let stage = &plan.stage_plans[0];
        if stage.lookup_relation == plan.source_relation {
            return Err("invalid join input".into());
        }
        let mut stream = relations
            .get(plan.source_relation)
            .cloned()
            .ok_or("invalid join source")?;
        let lookup = relations
            .get(stage.lookup_relation)
            .ok_or("invalid join lookup")?;
        if let Some(initial) = &plan.initial_closure {
            if !initial.ready_equivalences.is_empty() {
                return Err("join initial equivalences".into());
            }
            let (reference, schema, paths) = match &plan.source_key {
                Some(key) => self.arrangement_input(&stream, key)?,
                None => (
                    stream.rows.clone(),
                    stream.schema.clone(),
                    raw_paths(stream.schema.len()),
                ),
            };
            stream = self.scalar_mfp_total(
                reference,
                &schema,
                &paths,
                &initial.before,
                stream.errors,
                format!("{label}: initial"),
            )?;
        } else if let Some(key) = &plan.source_key {
            // With no initial closure the source arrangement is fed straight to
            // the join, so its key must be the stage's stream key.
            if key != &stage.stream_key {
                return Err("join source arrangement differs from stream key".into());
            }
        }
        let left = self.arrangement(&stream, &stage.stream_key, label)?;
        let right = lookup
            .arrangements
            .get(&stage.lookup_key)
            .ok_or("join lookup arrangement absent")?;
        if left.thinning != stage.stream_thinning {
            return Err("join stream thinning".into());
        }
        let keys = select(&stream.schema, &left.key)?;
        if keys != select(&lookup.schema, &right.key)? {
            return Err("join key type mismatch".into());
        }
        let mut schema = keys;
        schema.extend(select(&stream.schema, &left.thinning)?);
        schema.extend(select(&lookup.schema, &right.thinning)?);
        let paths = (0..left.key.len())
            .map(|i| vec![0, i])
            .chain((0..left.thinning.len()).map(|i| vec![1, i]))
            .chain((0..right.thinning.len()).map(|i| vec![2, i]))
            .collect::<Vec<_>>();
        let JoinClosure {
            ready_equivalences,
            before,
        } = &stage.closure;
        // The physical join already coalesces the two copies of its key. The
        // remaining equivalences may therefore be repeats of one column. Only
        // such infallible, tautological comparisons may be discarded; others
        // (including computed expressions) require additional semantics.
        let trivially_equated = ready_equivalences.iter().all(|class| {
            matches!(class.first(), Some(LirScalarExpr::Column(col, _)) if *col < schema.len())
                && class.iter().all(|expr| Some(expr) == class.first())
        });
        if !trivially_equated {
            return Err("nontrivial join stage equivalences".into());
        }
        let errors = self.error(Errors::Concat(vec![stream.errors, lookup.errors]));
        let mut relation = match scalar::compile_projection(before, &schema, &paths, &[]) {
            Ok((projection, schema)) => {
                // The common predicate-free case compiles directly into the
                // Corgi join, without emitting an intermediate wider column set.
                let rows = self.node(
                    Node::Join {
                        left: left.reference,
                        right: right.reference.clone(),
                        projection,
                    },
                    label.to_owned(),
                );
                Relation {
                    rows,
                    schema,
                    errors,
                    arrangements: BTreeMap::new(),
                }
            }
            Err(_) => {
                // Validate a total scalar/filter closure before creating the join
                // node. It works on native columns; no extra arrangement or Row
                // conversion. Keep this separate from the fallible join stage.
                let (ops, projected) =
                    scalar::compile_mfp(before, &schema, &raw_paths(schema.len()), &[])?;
                let (projection, _) =
                    scalar::compile_projection(&identity(schema.len()), &schema, &paths, &[])?;
                let joined = self.node(
                    Node::Join {
                        left: left.reference,
                        right: right.reference.clone(),
                        projection,
                    },
                    label.to_owned(),
                );
                let rows = self.node(
                    Node::Linear { input: joined, ops },
                    format!("{label}: stage MFP"),
                );
                Relation {
                    rows,
                    schema: projected,
                    errors,
                    arrangements: BTreeMap::new(),
                }
            }
        };
        if let Some(final_closure) = &plan.final_closure {
            if !final_closure.ready_equivalences.is_empty() {
                return Err("join final equivalences".into());
            }
            relation = self.scalar_mfp_total(
                relation.rows.clone(),
                &relation.schema,
                &raw_paths(relation.schema.len()),
                &final_closure.before,
                relation.errors,
                format!("{label}: final"),
            )?;
        }
        Ok(relation)
    }
}

/// The side-effect-free compatibility check for an entire Materialize dataflow.
pub(in crate::render) fn prepare_dataflow<S: 'static>(
    dataflow: &RenderDataflowDescription<S>,
    distinct_errors: bool,
    workers: usize,
) -> Result<PreparedPlan> {
    if !dataflow.index_imports.is_empty() || !dataflow.index_exports.is_empty() {
        return Err("imported/exported row arrangements".into());
    }
    if dataflow.objects_to_build.is_empty() {
        return Err("no DDIR objects to build".into());
    }
    let mut builder = Builder::new(distinct_errors, workers == 1);
    for (id, source) in &dataflow.source_imports {
        // Persist still applies its pushed-down MFP in the shared import path.
        // Derive the actual schema of the updates emitted by that path.
        let mut schema = ReprRelationType::from(&source.desc.typ).columns().to_vec();
        if let Some(mfp) = &source.desc.arguments.operators {
            if mfp.has_temporal_bounds() {
                return Err("temporal source MFP".into());
            }
            schema =
                match scalar::compile_mfp(mfp.safe_mfp(), &schema, &raw_paths(schema.len()), &[]) {
                    Ok((_, schema)) => schema,
                    Err(_) => {
                        scalar::compile_checked_mfp(
                            mfp.safe_mfp(),
                            &schema,
                            &raw_paths(schema.len()),
                            &[],
                        )?
                        .output
                    }
                };
        }
        let id = Id::Global(*id);
        let relation = builder.import(Input::Import(id, schema))?;
        builder.globals.insert(id, relation);
    }
    for object in &dataflow.objects_to_build {
        let relation = builder.lower_plan(&object.plan)?;
        builder.globals.insert(Id::Global(object.id), relation);
    }
    // No conversion at object/Let boundaries. Only actual sink exports cross
    // back into Row, and a shared sink input is converted only once.
    let sink_inputs = dataflow
        .sink_exports
        .values()
        .map(|sink| sink.from)
        .collect::<BTreeSet<_>>();
    if sink_inputs.is_empty() {
        return Err("no supported DDIR sink exports".into());
    }
    for id in sink_inputs {
        let relation = builder
            .globals
            .get(&Id::Global(id))
            .cloned()
            .ok_or("unknown sink source")?;
        builder.output(Some(id), relation)?;
    }
    builder.finish()
}

/// Same preparation path used by the comparison harness, without persist.
#[cfg(test)]
pub(in crate::render) fn prepare_plan(
    plan: &RenderPlan,
    inputs: BTreeMap<Id, Schema>,
    distinct_errors: bool,
) -> Result<PreparedPlan> {
    let mut builder = Builder::new(distinct_errors, true);
    for (id, schema) in inputs {
        let relation = builder.import(Input::Import(id, schema))?;
        builder.globals.insert(id, relation);
    }
    let relation = builder.lower_plan(plan)?;
    builder.output(None, relation)?;
    builder.finish()
}
