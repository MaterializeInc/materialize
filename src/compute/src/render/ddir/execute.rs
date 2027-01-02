// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Boundary conversion and installation of a previously prepared DDIR program.

use std::borrow::Cow;
use std::collections::BTreeMap;

use columnar::{Borrow, Columnar, Index};
use ddir::embedding::corgi::{Tags, Value};
use ddir::runtime::{col_times::ColTimes, container::CorgiContainer};
use differential_dataflow::lattice::Lattice;
use differential_dataflow::{AsCollection, Collection, VecCollection};
use mz_expr::Id;
use mz_repr::{Datum, Diff, ReprColumnType, ReprScalarType, Row, Timestamp};
use mz_timely_util::columnar::consolidate::ConsolidatingColumnBuilder;
use timely::container::{CapacityContainerBuilder, NoopBuilder};
use timely::dataflow::Scope;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::core::to_stream::ToStreamBuilder;
use timely::dataflow::operators::generic::Operator;
use timely::dataflow::operators::vec::ToStream;
use timely::progress::Antichain;

use super::prepare::{Errors, Input, PreparedPlan};
use super::scalar;
use crate::render::columnar::ColCollection;
use crate::render::context::{CollectionBundle, Context, distinct_errs_collection};
use crate::render::errors::DataflowErrorSer;

type Native<'s> = Collection<'s, Timestamp, CorgiContainer<Timestamp, Diff>>;
type ErrorCollection<'s> = VecCollection<'s, Timestamp, DataflowErrorSer, Diff>;

fn as_integer(datum: Datum<'_>, typ: &ReprScalarType) -> i64 {
    match (datum, typ) {
        (Datum::Int64(i), ReprScalarType::Int64) => i,
        (Datum::Int32(i), ReprScalarType::Int32) => i64::from(i),
        (Datum::Int16(i), ReprScalarType::Int16) => i64::from(i),
        (Datum::True, ReprScalarType::Bool) => 1,
        (Datum::False, ReprScalarType::Bool) => 0,
        _ => panic!("native renderer input disagrees with prepared schema: {datum:?} vs {typ:?}"),
    }
}

fn as_datum(i: i64, typ: &ReprScalarType) -> Datum<'static> {
    match typ {
        ReprScalarType::Int64 => Datum::Int64(i),
        ReprScalarType::Int32 => Datum::Int32(i.try_into().expect("checked Int32")),
        ReprScalarType::Int16 => Datum::Int16(i.try_into().expect("checked Int16")),
        ReprScalarType::Bool if i == 0 => Datum::False,
        ReprScalarType::Bool if i == 1 => Datum::True,
        _ => panic!("native renderer output disagrees with prepared schema: {i} vs {typ:?}"),
    }
}

struct FieldBuilder {
    values: Vec<i64>,
    tags: Option<Vec<usize>>,
    ty: ReprColumnType,
}

impl FieldBuilder {
    fn new(ty: ReprColumnType, capacity: usize) -> Self {
        Self {
            values: Vec::with_capacity(capacity),
            tags: ty.nullable.then(|| Vec::with_capacity(capacity)),
            ty,
        }
    }

    fn push(&mut self, d: Datum<'_>) {
        if let Some(tags) = &mut self.tags {
            if d == Datum::Null {
                tags.push(0);
                return;
            }
            tags.push(1);
        }
        self.values.push(as_integer(d, &self.ty.scalar_type));
    }

    fn finish(self) -> Value {
        let values = self.values.len();
        let leaf = Value::i64(self.values);
        if let Some(tags) = self.tags {
            let nulls = tags.len() - values;
            Value::sum(tags, vec![Value::Unit(nulls), leaf])
        } else {
            leaf
        }
    }
}

/// The only inbound Row decoding seam. Each borrowed row is traversed once;
/// the payload columns are native SQL fields, not packed Row bytes.
fn to_native<'s>(rows: ColCollection<'s, Timestamp>, schema: Vec<ReprColumnType>) -> Native<'s> {
    rows.inner
        .unary::<NoopBuilder<CorgiContainer<Timestamp, Diff>>, _, _, _>(
            Pipeline,
            "DDIRDecodeRows",
            move |_, _| {
                move |input, output| {
                    input.for_each(|cap, batch| {
                        let (rs, ts, ds) = batch.borrow();
                        let n = columnar::Len::len(&rs);
                        if n == 0 {
                            return;
                        }
                        // One allocation per field per native batch, not per datum.
                        let mut fields = schema
                            .iter()
                            .cloned()
                            .map(|ty| FieldBuilder::new(ty, n))
                            .collect::<Vec<_>>();
                        for idx in 0..n {
                            let mut datums = rs.get(idx).iter();
                            for builder in &mut fields {
                                builder.push(datums.next().expect("prepared input arity"));
                            }
                            assert!(datums.next().is_none(), "prepared input arity");
                        }
                        let times: ColTimes<Timestamp> = (0..n)
                            .map(|idx| Timestamp::into_owned(ts.get(idx)))
                            .collect();
                        let diffs = (0..n).map(|idx| Diff::into_owned(ds.get(idx))).collect();
                        let vals = if fields.is_empty() {
                            Value::Unit(n)
                        } else {
                            Value::Prod(fields.into_iter().map(FieldBuilder::finish).collect())
                        };
                        let mut native = CorgiContainer {
                            keys: Value::Unit(n),
                            vals,
                            times,
                            diffs,
                        };
                        output.session(&cap).give_container(&mut native);
                    });
                }
            },
        )
        .as_collection()
}

struct FieldReader<'a> {
    values: Cow<'a, [i64]>,
    tags: Option<&'a Tags>,
    ty: &'a ReprColumnType,
}

impl<'a> FieldReader<'a> {
    fn new(value: &'a Value, ty: &'a ReprColumnType) -> Self {
        let (values, tags) = if ty.nullable {
            let Value::Sum(tags, lanes) = value else {
                panic!("expected nullable output column")
            };
            assert_eq!(lanes.len(), 2, "expected nullable lanes");
            (&lanes[1], Some(tags))
        } else {
            (value, None)
        };
        // A narrow integer lane is widened at most once per batch, not per row.
        let values = values
            .as_i64("materialize DDIR result")
            .expect("integer output lane");
        Self { values, tags, ty }
    }

    fn get(&self, i: usize) -> Datum<'static> {
        let index = if let Some(tags) = self.tags {
            match tags.tag_at(i) {
                0 => return Datum::Null,
                1 => tags.offset_at(i),
                _ => panic!("invalid NULL discriminant"),
            }
        } else {
            i
        };
        as_datum(self.values[index], &self.ty.scalar_type)
    }
}

/// The only outbound conversion for ordinary result rows, shared by all sinks
/// of a built object. The existing sink/controller/storage interfaces stay intact.
fn to_rows<'s>(native: Native<'s>, schema: Vec<ReprColumnType>) -> ColCollection<'s, Timestamp> {
    native
        .inner
        .unary::<ConsolidatingColumnBuilder<Row, Timestamp, Diff>, _, _, _>(
            Pipeline,
            "DDIREncodeRows",
            move |_, _| {
                move |input, output| {
                    input.for_each(|cap, batch| {
                        if batch.diffs.is_empty() {
                            return;
                        }
                        let columns = match &batch.vals {
                            Value::Unit(_) if schema.is_empty() => &[][..],
                            Value::Prod(fields) if fields.len() == schema.len() => {
                                fields.as_slice()
                            }
                            _ => panic!("unexpected DDIR export shape"),
                        };
                        let readers = columns
                            .iter()
                            .zip(&schema)
                            .map(|(v, ty)| FieldReader::new(v, ty))
                            .collect::<Vec<_>>();
                        let mut session = output.session_with_builder(&cap);
                        for i in 0..batch.diffs.len() {
                            let row = Row::pack(readers.iter().map(|reader| reader.get(i)));
                            session.give((row, batch.times.get(i), batch.diffs[i]));
                        }
                    });
                }
            },
        )
        .as_collection()
}

/// The checked scalar kernel emits one independent error update for each
/// failing evaluation, with the original time and diff (including retractions).
fn to_errors<'s>(native: Native<'s>) -> ErrorCollection<'s> {
    native
        .inner
        .unary::<CapacityContainerBuilder<Vec<(DataflowErrorSer, Timestamp, Diff)>>, _, _, _>(
            Pipeline,
            "DDIRScalarErrors",
            |_, _| {
                move |input, output| {
                    input.for_each(|cap, batch| {
                        let mut session = output.session_with_builder(&cap);
                        for i in 0..batch.diffs.len() {
                            session.give((
                                scalar::decode_error_column(&batch.vals, i),
                                batch.times.get(i),
                                batch.diffs[i],
                            ));
                        }
                    });
                }
            },
        )
        .as_collection()
}

impl PreparedPlan {
    fn install<'s>(
        &self,
        scope: Scope<'s, Timestamp>,
        inputs: &BTreeMap<Id, CollectionBundle<'s, Timestamp>>,
        as_of: &Antichain<Timestamp>,
        until: &Antichain<Timestamp>,
    ) -> Vec<(Option<mz_repr::GlobalId>, CollectionBundle<'s, Timestamp>)> {
        let mut native = Vec::new();
        let mut incoming_errors: Vec<ErrorCollection<'s>> = Vec::new();
        for input in &self.inputs {
            let (oks, errs, schema) = match input {
                Input::Import(id, schema) => {
                    let (oks, errs) = inputs
                        .get(id)
                        .expect("prepared import")
                        .collection
                        .clone()
                        .expect("source import has rows");
                    (oks, errs, schema)
                }
                Input::Constant(rows, schema) => {
                    // Same as legacy Constant: advance updates by as-of, suppress
                    // at/after until, and distribute the pre-partitioned LIR rows.
                    let as_of = as_of.clone();
                    let until = until.clone();
                    let updates =
                        rows.clone()
                            .into_iter()
                            .filter_map(move |(row, mut time, diff)| {
                                time.advance_by(as_of.borrow());
                                (!until.less_equal(&time)).then_some((row.0, time, diff))
                            });
                    type Builder = ConsolidatingColumnBuilder<Row, Timestamp, Diff>;
                    let oks = updates
                        .to_stream_with_builder::<_, Builder>(scope)
                        .as_collection();
                    let errs = Vec::<(DataflowErrorSer, Timestamp, Diff)>::new()
                        .to_stream(scope)
                        .as_collection();
                    (oks, errs, schema)
                }
            };
            native.push(to_native(oks, schema.clone()));
            incoming_errors.push(errs);
        }
        let rendered = self
            .program
            .render(scope, native)
            .expect("prepared DDIR program must render");
        let mut errors: Vec<ErrorCollection<'s>> = Vec::with_capacity(self.errors.len());
        for operation in &self.errors {
            let collection = match operation {
                Errors::Input(index) => incoming_errors[*index].clone(),
                Errors::Concat(indexes) => differential_dataflow::collection::concatenate(
                    scope,
                    indexes.iter().map(|i| errors[*i].clone()),
                ),
                Errors::Distinct(index) => distinct_errs_collection(errors[*index].clone()),
                Errors::Evaluated(index) => to_errors(rendered[*index].clone()),
            };
            errors.push(collection);
        }
        self.outputs
            .iter()
            .map(|out| {
                let rows = to_rows(rendered[out.index].clone(), out.schema.clone());
                (
                    out.id,
                    CollectionBundle::from_edge(rows, errors[out.errors].clone()),
                )
            })
            .collect()
    }

    pub(in crate::render) fn render_dataflow<'s>(&self, context: &mut Context<'s, Timestamp>) {
        let outputs = self.install(
            context.scope,
            &context.bindings,
            &context.as_of_frontier,
            &context.until,
        );
        for (id, bundle) in outputs {
            let id = id.expect("dataflow export id");
            context
                .log_dataflow_global_id(*context.scope.addr().first().expect("dataflow scope"), id);
            context.insert_id(Id::Global(id), bundle);
        }
    }

    #[cfg(test)]
    pub(in crate::render) fn render<'s>(
        &self,
        scope: Scope<'s, Timestamp>,
        inputs: &BTreeMap<Id, CollectionBundle<'s, Timestamp>>,
        as_of: &Antichain<Timestamp>,
        until: &Antichain<Timestamp>,
    ) -> CollectionBundle<'s, Timestamp> {
        let mut outputs = self.install(scope, inputs, as_of, until);
        assert_eq!(outputs.len(), 1);
        outputs.pop().expect("one prepared output").1
    }
}
