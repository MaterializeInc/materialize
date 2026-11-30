// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Benchmarks for different persistent Write implementations.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use criterion::{Bencher, BenchmarkId, Criterion, SamplingMode, Throughput};
use differential_dataflow::trace::Description;
use futures::stream::{FuturesUnordered, StreamExt};
use mz_build_info::DUMMY_BUILD_INFO;
use mz_dyncfg::ConfigUpdates;
use mz_ore::hint::black_box;
use mz_ore::metrics::MetricsRegistry;
use mz_ore::now::SYSTEM_TIME;
use mz_ore::task::RuntimeExt;
use mz_persist::indexed::columnar::ColumnarRecords;
use mz_persist::indexed::encoding::BlobTraceBatchPart;
use mz_persist::location::{Blob, CaSResult, Consensus, ExternalError, SeqNo, VersionedData};
use mz_persist::metrics::ColumnarMetrics;
use mz_persist::workload::{self, DataGenerator};
use mz_persist_client::ShardId;
use mz_persist_client::cfg::{PER_SHARD_METRICS_ENABLE_REGEX, PersistConfig, SHARD_METRICS};
use mz_persist_client::internals_bench::trace_push_batch_one_iter;
use mz_persist_client::metrics::Metrics;
use mz_persist_types::parquet::EncodingConfig;
use timely::progress::Antichain;
use tokio::runtime::Runtime;
use uuid::Uuid;

use crate::{bench_all_blob, bench_all_consensus};

pub fn bench_shard_metrics_gather(c: &mut Criterion) {
    let mut g = c.benchmark_group("plumbing/shard_metrics_gather");
    g.sampling_mode(SamplingMode::Flat);
    for num_shards in [5_000u64, 10_000, 30_000] {
        for (case, mode, regex) in [
            ("none_empty", "none", ""),
            ("summary_empty", "summary", ""),
            ("per_shard_empty", "per_shard", ""),
            ("both_empty", "both", ""),
            ("summary_matching", "summary", "^bench-shard$"),
        ] {
            g.bench_function(BenchmarkId::new(case, num_shards), |b| {
                let cfg =
                    PersistConfig::new_default_configs(&DUMMY_BUILD_INFO, SYSTEM_TIME.clone());
                let mut updates = ConfigUpdates::default();
                updates.add(&SHARD_METRICS, mode);
                updates.add(&PER_SHARD_METRICS_ENABLE_REGEX, regex);
                cfg.apply_from(&updates);
                let registry = MetricsRegistry::new();
                let metrics = Metrics::new(&cfg, &registry);
                let shards: Vec<_> = (0..num_shards)
                    .map(|i| {
                        let shard = metrics.shards.shard(&ShardId::new(), "bench-shard");
                        shard.usage_current_state_batches_bytes.set(i + 1);
                        shard.update_count.set(i + 1);
                        shard
                    })
                    .collect();

                // Time materialization only. Drop each scrape outside the timer
                // without retaining many large outputs between iterations.
                b.iter_custom(|iters| {
                    let mut elapsed = Duration::ZERO;
                    for _ in 0..iters {
                        let start = Instant::now();
                        let families = black_box(registry.gather());
                        elapsed += start.elapsed();
                        drop(families);
                    }
                    elapsed
                });
                // The collector holds weak references to these handles.
                drop(shards);
            });
        }
    }
}

pub fn bench_consensus_compare_and_set(
    name: &str,
    c: &mut Criterion,
    runtime: &Runtime,
    data: &DataGenerator,
    concurrency: usize,
    num_shards: usize,
) {
    let mut g = c.benchmark_group(name);
    let payload = Bytes::from(workload::flat_blob(data));

    bench_all_consensus(&mut g, runtime, data, |b, consensus| {
        bench_consensus_compare_and_set_all_iters(
            runtime,
            Arc::clone(consensus),
            &payload,
            b,
            concurrency,
            num_shards,
        )
    });
}

fn bench_consensus_compare_and_set_all_iters(
    runtime: &Runtime,
    consensus: Arc<dyn Consensus>,
    data: &Bytes,
    b: &mut Bencher,
    concurrency: usize,
    num_shards: usize,
) {
    b.iter_custom(|iters| {
        // We need to pick random keys because Criterion likes to run this
        // function many times as part of a warmup, and if we deterministically
        // use the same keys we will overwrite previously set values.
        let keys = (0..concurrency).map(|idx| {
            (
                idx,
                (0..num_shards)
                    .map(|shard_idx| (shard_idx, Uuid::new_v4().to_string()))
                    .collect::<Vec<_>>(),
            )
        });

        let start = Instant::now();

        let mut handles = Vec::new();
        for (idx, shard_keys) in keys {
            let consensus = Arc::clone(&consensus);
            let data = Bytes::clone(data);
            let handle = runtime.handle().spawn_named(
                || format!("bench_compare_and_set-{}", idx),
                async move {
                    // Keep track of the current SeqNo per shard ID.
                    let mut current: BTreeMap<usize, Option<SeqNo>> = BTreeMap::new();

                    for _iter in 0..iters {
                        let futs = FuturesUnordered::new();

                        for (idx, key) in shard_keys.iter() {
                            let current_seqno = current.entry(*idx).or_default().clone();
                            let next_seqno =
                                current_seqno.map_or_else(SeqNo::minimum, |x| x.next());

                            let fut = consensus.compare_and_set(
                                key,
                                VersionedData {
                                    seqno: next_seqno,
                                    data: Bytes::clone(&data),
                                },
                            );
                            futs.push(fut);

                            current.insert(*idx, Some(next_seqno));
                        }

                        let results = futs.collect::<Vec<_>>().await;

                        for result in results {
                            assert_eq!(result.expect("gave invalid inputs"), CaSResult::Committed);
                        }
                    }
                },
            );
            handles.push(handle);
        }
        for handle in handles.into_iter() {
            runtime.block_on(handle);
        }

        start.elapsed()
    });
}

pub fn bench_blob_get(
    name: &str,
    throughput: bool,
    c: &mut Criterion,
    runtime: &Runtime,
    data: &DataGenerator,
) {
    let mut g = c.benchmark_group(name);
    if throughput {
        g.throughput(Throughput::Bytes(data.goodput_bytes()));
    }
    let payload = Bytes::from(workload::flat_blob(data));

    bench_all_blob(&mut g, runtime, data, |b, blob| {
        let key = ShardId::new().to_string();
        runtime
            .block_on(blob.set(&key, Bytes::clone(&payload)))
            .expect("failed to set blob");
        b.iter(|| {
            runtime
                .block_on(bench_blob_get_one_iter(blob.as_ref(), &key))
                .expect("failed to run iter")
        })
    });
}

async fn bench_blob_get_one_iter(blob: &dyn Blob, key: &str) -> Result<(), ExternalError> {
    let value = blob.get(key).await?;
    assert!(value.is_some());
    Ok(())
}

pub fn bench_blob_set(
    name: &str,
    throughput: bool,
    c: &mut Criterion,
    runtime: &Runtime,
    data: &DataGenerator,
) {
    let mut g = c.benchmark_group(name);
    if throughput {
        g.throughput(Throughput::Bytes(data.goodput_bytes()));
    }
    let payload = Bytes::from(workload::flat_blob(data));

    bench_all_blob(&mut g, runtime, data, |b, blob| {
        b.iter(|| {
            runtime
                .block_on(bench_blob_set_one_iter(blob.as_ref(), &payload))
                .expect("failed to run iter")
        })
    });
}

async fn bench_blob_set_one_iter(blob: &dyn Blob, payload: &Bytes) -> Result<(), ExternalError> {
    let key = ShardId::new().to_string();
    blob.set(&key, Bytes::clone(payload)).await
}

pub fn bench_encode_batch(name: &str, throughput: bool, c: &mut Criterion, data: &DataGenerator) {
    let mut g = c.benchmark_group(name);
    if throughput {
        g.throughput(Throughput::Bytes(data.goodput_bytes()));
    }

    let metrics = ColumnarMetrics::disconnected();
    let config = EncodingConfig::default();
    let trace = BlobTraceBatchPart {
        desc: Description::new(
            Antichain::from_elem(0u64),
            Antichain::new(),
            Antichain::from_elem(0u64),
        ),
        index: 0,
        updates: mz_persist::indexed::encoding::BlobTraceUpdates::Row(ColumnarRecords::concat(
            &data.batches().collect::<Vec<_>>(),
            &metrics,
        )),
    };

    g.bench_function(BenchmarkId::new("trace", data.goodput_pretty()), |b| {
        b.iter(|| {
            // Intentionally alloc a new buf each iter.
            let mut buf = Vec::new();
            trace.encode(&mut buf, &metrics, &config);
        })
    });
}

pub fn bench_trace_push_batch(c: &mut Criterion) {
    let mut g = c.benchmark_group("trace");
    // The larger number is a nice one when compiling with release optimizations
    // and no debug_assertions, but it takes too long with cargo test
    // --all-targets.
    let num_batches = if cfg!(debug_assertions) {
        1_000
    } else {
        20_000
    };
    g.bench_function(BenchmarkId::new("push_batch", num_batches), |b| {
        b.iter(|| trace_push_batch_one_iter(num_batches));
    });
}
