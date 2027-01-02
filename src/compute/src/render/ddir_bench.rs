// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Same physical plan and input edges through the two actual compute renderers.
//! Run one backend/case per process for meaningful peak RSS. See ../../benches/ddir-bench.md.

use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Instant;

use differential_dataflow::input::Input;
use differential_dataflow::trace::{Cursor, TraceReader};
use mz_compute_types::plan::join::linear_join::LinearStagePlan;
use mz_compute_types::plan::join::{JoinClosure, JoinPlan, LinearJoinPlan};
use mz_compute_types::plan::{AvailableCollections, GetPlan, LirRelationExpr, LirRelationNode};
use mz_expr::{MapFilterProject, MfpPlan, SafeMfpPlan};
use mz_repr::{ReprColumnType, ReprScalarType};
use serde::Deserialize;

use super::columnar::vec_to_columnar;
use super::ddir::prepare_plan;
use super::join::LinearJoinSpec;
use super::*;

#[derive(Clone, Copy, Debug)]
struct Case {
    join: bool,
    rows: u64,
    width: usize,
    epochs: u64,
    updates: u64,
}

const R: GlobalId = GlobalId::User(1);
const S: GlobalId = GlobalId::User(2);
const OUT: GlobalId = GlobalId::User(3);

fn node(id: u64, node: LirRelationNode) -> LirRelationExpr {
    LirRelationExpr {
        lir_id: LirId::deserialize(
            serde::de::value::U64Deserializer::<serde::de::value::Error>::new(id),
        )
        .expect("LirId's stable representation is u64"),
        node,
    }
}

fn identity(arity: usize) -> MfpPlan<LirScalarExpr> {
    MapFilterProject::new(arity).into_plan().unwrap()
}

fn get(id: u64, input: GlobalId, arity: usize) -> LirRelationExpr {
    node(
        id,
        LirRelationNode::Get {
            id: Id::Global(input),
            keys: AvailableCollections::new_raw(),
            plan: GetPlan::Collection(identity(arity)),
        },
    )
}

fn key() -> Vec<LirScalarExpr> {
    vec![LirScalarExpr::column(0)]
}

fn keyed(arity: usize) -> AvailableCollections {
    AvailableCollections::new_arranged(vec![(key(), (0..arity).collect(), (1..arity).collect())])
}

fn plan(case: Case) -> RenderPlan {
    // Don't require unproved arithmetic safety: a total comparison and projection are
    // sufficient to exercise MFP, lookup arrangement and incremental binary join.
    let cmp = LirScalarExpr::column(1).call_binary(
        LirScalarExpr::literal_ok(Datum::Int64(0), ReprScalarType::Int64),
        mz_expr::func::NotEq,
    );
    let left = node(
        1,
        LirRelationNode::Mfp {
            input: Box::new(get(0, R, case.width)),
            mfp: MapFilterProject::new(case.width)
                .filter([cmp])
                .project([0, 1])
                .into_plan()
                .unwrap(),
            input_key_val: None,
        },
    );
    let root = if case.join {
        let right = node(
            3,
            LirRelationNode::ArrangeBy {
                input_key: None,
                input: Box::new(get(2, S, 2)),
                input_mfp: identity(2),
                forms: keyed(2),
                strategy: ArrangementStrategy::Direct,
            },
        );
        node(
            4,
            LirRelationNode::Join {
                inputs: vec![left, right],
                plan: JoinPlan::Linear(LinearJoinPlan {
                    source_relation: 0,
                    source_key: None,
                    initial_closure: None,
                    stage_plans: vec![LinearStagePlan {
                        lookup_relation: 1,
                        stream_key: key(),
                        stream_thinning: vec![1],
                        lookup_key: key(),
                        closure: JoinClosure {
                            ready_equivalences: Vec::new(),
                            before: SafeMfpPlan::from_mfp(MapFilterProject::new(3)),
                        },
                    }],
                    final_closure: None,
                }),
            },
        )
    } else {
        left
    };
    root.try_into().expect("valid physical LIR")
}

fn schemas(case: Case) -> BTreeMap<Id, Vec<ReprColumnType>> {
    let int = ReprColumnType {
        scalar_type: ReprScalarType::Int64,
        nullable: false,
    };
    let mut types = BTreeMap::from([(Id::Global(R), vec![int.clone(); case.width])]);
    if case.join {
        types.insert(Id::Global(S), vec![int; 2]);
    }
    types
}

fn r_row(id: u64, value: u64, width: usize) -> Row {
    let mut datums = vec![Datum::Int64(id as i64), Datum::Int64(value as i64)];
    datums.extend((2..width).map(|j| Datum::Int64(((id + j as u64) % 257) as i64)));
    Row::pack_slice(&datums)
}

fn s_value(id: u64) -> u64 {
    id % 251 + 1
}

fn expected(case: Case, epoch: u64) -> BTreeMap<Row, i64> {
    let changes = case.updates * epoch;
    (0..case.rows)
        .filter_map(|id| {
            let value = id % 1024 + changes / case.rows + u64::from(id < changes % case.rows);
            if value == 0 {
                return None;
            }
            let mut datums = vec![Datum::Int64(id as i64), Datum::Int64(value as i64)];
            if case.join {
                datums.push(Datum::Int64(s_value(id) as i64));
            }
            Some((Row::pack_slice(&datums), 1))
        })
        .collect()
}

fn snapshot(
    trace: &mut crate::typedefs::RowRowAgent<mz_repr::Timestamp, Diff>,
) -> BTreeMap<Row, i64> {
    let (mut cursor, storage) = differential_dataflow::trace::cursor::cursor_list(
        trace.batches_through(Antichain::new().borrow()).unwrap(),
    );
    let mut result = BTreeMap::new();
    while cursor.key_valid(&storage) {
        while cursor.val_valid(&storage) {
            let mut count = Diff::ZERO;
            cursor.map_times(&storage, |_, diff| count += diff);
            if count != Diff::ZERO {
                let key = cursor.key(&storage).to_row();
                let value = cursor.val(&storage).to_row();
                let row = Row::pack_slice(&key.iter().chain(value.iter()).collect::<Vec<_>>());
                assert!(result.insert(row, count.into_inner()).is_none());
            }
            cursor.step_val(&storage);
        }
        cursor.step_key(&storage);
    }
    result
}

fn rss_kib(field: &str) -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status
        .lines()
        .find(|l| l.starts_with(field))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

fn run(case: Case, use_ddir: bool, verify_every_epoch: bool) {
    assert!(case.rows > 0 && case.width >= 2);
    timely::execute_directly(move |worker| {
        let config = Rc::new(mz_dyncfgs::all_dyncfgs());
        let as_of = Antichain::from_elem(mz_repr::Timestamp::from(0u64));
        let until = Antichain::new();
        let mut probe = probe::Handle::new();
        let mut err_probe = probe::Handle::new();
        let ((mut r, mut s), (mut trace, mut error_trace)) = worker
            .dataflow::<mz_repr::Timestamp, _, _>(|scope| {
                let (r, rs) = scope.new_collection::<Row, Diff>();
                let (s, ss) = scope.new_collection::<Row, Diff>();
                let (err_in, errs) = scope.new_collection::<DataflowErrorSer, Diff>();
                drop(err_in); // no input errors in performance workload
                let mut bindings = BTreeMap::from([(
                    Id::Global(R),
                    CollectionBundle::from_edge(vec_to_columnar(rs), errs.clone()),
                )]);
                if case.join {
                    bindings.insert(
                        Id::Global(S),
                        CollectionBundle::from_edge(vec_to_columnar(ss), errs),
                    );
                }
                let plan = plan(case);
                let out = if use_ddir {
                    // Strict: an unexpected refusal fails this experiment, rather than
                    // silently timing the legacy renderer twice.
                    prepare_plan(&plan, schemas(case), ENABLE_ERROR_DISTINCT.get(&config))
                        .expect("benchmark plan refused")
                        .render(scope.clone(), &bindings, &as_of, &until)
                } else {
                    let mut context = Context {
                        scope: scope.clone(),
                        debug_name: "ddir-renderer-bench".to_string(),
                        dataflow_id: scope.addr().first().copied().unwrap_or_default(),
                        export_ids: vec![OUT],
                        as_of_frontier: as_of.clone(),
                        until: until.clone(),
                        bindings,
                        compute_logger: None,
                        linear_join_spec: LinearJoinSpec::from_config(&config),
                        dataflow_expiration: Antichain::new(),
                        config_set: Rc::clone(&config),
                    };
                    context.render_plan(OUT, plan)
                };
                // Both renderers export to the same real Materialize row arrangement.
                // Include export conversion/arrangement cost, not just a result count.
                let arity = if case.join { 3 } else { 2 };
                let out = out.ensure_collections(
                    keyed(arity),
                    None,
                    identity(arity),
                    as_of.clone(),
                    until.clone(),
                    &config,
                    ArrangementStrategy::Direct,
                );
                let ArrangementFlavor::Local(ok, err) = out.arrangement(&key()).unwrap() else {
                    panic!("expected local result arrangement")
                };
                ok.stream.probe_with(&probe);
                err.stream.probe_with(&err_probe);
                ((r, s), (ok.trace, err.trace))
            });
        let rss_before = rss_kib("VmRSS:");
        let start = Instant::now();
        for id in 0..case.rows {
            r.update(r_row(id, id % 1024, case.width), Diff::ONE);
            if case.join {
                s.update(r_row(id, s_value(id), 2), Diff::ONE);
            }
            // Bound input session memory without closing the logical epoch.
            if id % 16_384 == 16_383 {
                r.flush();
                s.flush();
            }
        }
        r.advance_to(mz_repr::Timestamp::from(1u64));
        r.flush();
        s.advance_to(mz_repr::Timestamp::from(1u64));
        s.flush();
        worker.step_while(|| probe.less_than(r.time()) || err_probe.less_than(r.time()));
        let hydration_ms = start.elapsed().as_secs_f64() * 1_000.0;
        let rss_hydration = rss_kib("VmRSS:");
        if verify_every_epoch {
            assert_eq!(snapshot(&mut trace), expected(case, 0));
        }
        let start = Instant::now();
        let mut epoch_micros = Vec::with_capacity(case.epochs as usize);
        for e in 0..case.epochs {
            let tick = Instant::now();
            for t in e * case.updates..(e + 1) * case.updates {
                let id = t % case.rows;
                let old = id % 1024 + t / case.rows;
                r.update(r_row(id, old, case.width), -Diff::ONE);
                r.update(r_row(id, old + 1, case.width), Diff::ONE);
            }
            let next = mz_repr::Timestamp::from(e + 2);
            r.advance_to(next);
            r.flush();
            s.advance_to(next);
            s.flush();
            worker.step_while(|| probe.less_than(&next) || err_probe.less_than(&next));
            let since = Antichain::from_elem(mz_repr::Timestamp::from(e + 1));
            trace.set_logical_compaction(since.borrow());
            trace.set_physical_compaction(since.borrow());
            error_trace.set_logical_compaction(since.borrow());
            error_trace.set_physical_compaction(since.borrow());
            epoch_micros.push(tick.elapsed().as_secs_f64() * 1_000_000.0);
            if verify_every_epoch {
                assert_eq!(snapshot(&mut trace), expected(case, e + 1));
            }
        }
        let incremental_ms = start.elapsed().as_secs_f64() * 1_000.0;
        let rss_final = rss_kib("VmRSS:");
        let hwm = rss_kib("VmHWM:");
        // Verification is after RSS and latency measurements.
        assert_eq!(snapshot(&mut trace), expected(case, case.epochs));
        let (mut cursor, storage) = differential_dataflow::trace::cursor::cursor_list(
            error_trace
                .batches_through(Antichain::new().borrow())
                .unwrap(),
        );
        while cursor.key_valid(&storage) {
            let mut count = Diff::ZERO;
            cursor.map_times(&storage, |_, diff| count += diff);
            assert_eq!(count, Diff::ZERO, "unexpected error in total workload");
            cursor.step_key(&storage);
        }
        epoch_micros.sort_by(f64::total_cmp);
        println!(
            "DDIR_BENCH backend={} join={} rows={} width={} epochs={} updates={} hydrate_ms={hydration_ms:.3} incremental_ms={incremental_ms:.3} p50_us={:.3} p95_us={:.3} rss_before_kib={} rss_hydration_kib={} rss_final_kib={} peak_rss_kib={}",
            if use_ddir { "ddir" } else { "legacy" },
            case.join,
            case.rows,
            case.width,
            case.epochs,
            case.updates,
            epoch_micros
                .get(epoch_micros.len() / 2)
                .copied()
                .unwrap_or(0.0),
            epoch_micros
                .get(epoch_micros.len() * 95 / 100)
                .copied()
                .unwrap_or(0.0),
            rss_before.unwrap_or(0),
            rss_hydration.unwrap_or(0),
            rss_final.unwrap_or(0),
            hwm.unwrap_or(0)
        );
        // Input sessions must drop to release their frontiers.
    });
}

#[mz_ore::test]
fn renderer_equivalence() {
    for join in [false, true] {
        let case = Case {
            join,
            rows: 17,
            width: 4,
            epochs: 5,
            updates: 4,
        };
        run(case, false, true);
        run(case, true, true);
    }
}

#[mz_ore::test]
#[ignore = "opt-in release benchmark; run each backend/case in a fresh test process"]
fn renderer_benchmark() {
    fn number(name: &str, default: u64) -> u64 {
        std::env::var(name)
            .map(|s| s.parse().unwrap())
            .unwrap_or(default)
    }
    let case = Case {
        join: number("DDIR_BENCH_JOIN", 1) == 1,
        rows: number("DDIR_BENCH_ROWS", 100_000),
        width: number("DDIR_BENCH_WIDTH", 2).try_into().unwrap(),
        epochs: number("DDIR_BENCH_EPOCHS", 1_000),
        updates: number("DDIR_BENCH_UPDATES", 1),
    };
    let use_ddir = match std::env::var("DDIR_BENCH_BACKEND").as_deref() {
        Ok("ddir") => true,
        Ok("legacy") => false,
        _ => panic!("set DDIR_BENCH_BACKEND=ddir or legacy"),
    };
    run(case, use_ddir, false);
}
