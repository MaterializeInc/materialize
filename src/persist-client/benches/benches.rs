// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use mz_alloc_default as _;
use std::sync::Arc;

use criterion::measurement::WallTime;
use criterion::{Bencher, BenchmarkGroup, BenchmarkId, Criterion, criterion_group, criterion_main};
use mz_build_info::DUMMY_BUILD_INFO;
use mz_ore::hint::black_box;
use mz_ore::metrics::MetricsRegistry;
use mz_ore::now::SYSTEM_TIME;
use mz_persist::file::{FileBlob, FileBlobConfig};
use mz_persist::location::{Blob, Consensus, ExternalError};
use mz_persist::mem::{MemBlob, MemBlobConfig, MemConsensus};
use mz_persist::postgres::{PostgresConsensus, PostgresConsensusConfig};
use mz_persist::s3::{S3Blob, S3BlobConfig};
use mz_persist::workload::DataGenerator;
use mz_persist_client::PersistClient;
use mz_persist_client::async_runtime::IsolatedRuntime;
use mz_persist_client::cache::StateCache;
use mz_persist_client::cfg::PersistConfig;
use mz_persist_client::metrics::Metrics;
use mz_persist_client::rpc::PubSubClientConnection;
use mz_persist_client::write::WriteHandle;
use mz_persist_types::Codec64;
use mz_persist_types::timestamp::try_parse_monotonic_iso8601_timestamp;
use tempfile::TempDir;
use timely::progress::{Antichain, Timestamp};
use tokio::runtime::Runtime;

// The "plumbing" and "porcelain" names are from git [1]. Our "plumbing"
// benchmarks are ones that are low-level, fundamental pieces of code like
// writing to a Blob/Consensus impl or encoding a batch of updates into our
// columnar format. One way to look at this is as the fastest we could possibly
// go in theory. The "porcelain" ones are measured at the level of the public
// API. One way to think of this is how fast we actually are in practice.
//
// [1]: https://git-scm.com/book/en/v2/Git-Internals-Plumbing-and-Porcelain
mod plumbing;
mod porcelain;

pub fn bench_persist(c: &mut Criterion) {
    // Override the default of "info" here because the s3 library is chatty on
    // info while initializing. It's good info to have in mz logs, but ends
    // being as spammy in these benchmarks.
    mz_ore::test::init_logging_default("warn");

    // Mirror the tokio Runtime configuration in our production binaries.
    let ncpus_useful = usize::max(1, std::cmp::min(num_cpus::get(), num_cpus::get_physical()));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(ncpus_useful)
        .enable_all()
        .build()
        .expect("Failed building the Runtime");
    let runtime = Arc::new(runtime);

    // Default to latency. First, because it's usually more interesting for
    // these micro-benchmarks (throughput is more the domain of the open-loop
    // benchmark). Second, because this allows `cargo test --all-targets` to
    // finish in a reasonable time for this crate, even without --release.
    //
    // However, also allow an easy toggle for a quick, rough estimate of
    // throughput without going through the involvement of the open-loop
    // benchmark.
    let throughput = mz_ore::env::is_var_truthy("MZ_PERSIST_BENCH_THROUGHPUT");
    let data = if throughput {
        eprint!("MZ_PERSIST_BENCH_THROUGHPUT=1 ");
        DataGenerator::default()
    } else {
        DataGenerator::small()
    };

    porcelain::bench_writes("porcelain/writes", throughput, c, &runtime, &data);
    porcelain::bench_write_to_listen("porcelain/write_to_listen", throughput, c, &runtime, &data);
    porcelain::bench_snapshot("porcelain/snapshot", throughput, c, &runtime, &data);

    plumbing::bench_blob_get("plumbing/blob_get", throughput, c, &runtime, &data);
    plumbing::bench_blob_set("plumbing/blob_set", throughput, c, &runtime, &data);
    if !throughput {
        let mut bench_compare_and_set = |concurrency, num_shards| {
            plumbing::bench_consensus_compare_and_set(
                &format!(
                    "plumbing/concurrency={},num_shards={}/consensus_compare_and_set",
                    concurrency, num_shards
                ),
                c,
                &runtime,
                &data,
                concurrency,
                num_shards,
            )
        };
        bench_compare_and_set(1, 1);
        bench_compare_and_set(1, ncpus_useful);
    }
    plumbing::bench_encode_batch("plumbing/encode_batch", throughput, c, &data);
    plumbing::bench_trace_push_batch(c);

    let mut group = c.benchmark_group("misc");
    group.bench_function("try_parse_monotonic", |x| {
        let timestamps = [
            "0000-01-01T00:00:00.000Z",
            "0001-01-01T00:00:00.000Z",
            "2015-00-00T00:00:00.000Z",
            "2015-09-00T00:00:00.000Z",
            "2015-09-18T00:00:00.000Z",
            "2015-09-18T23:00:00.000Z",
            "2015-09-18T23:56:00.000Z",
            "2015-09-18T23:56:04.000Z",
            "2015-09-18T23:56:04.123Z",
            "2015-09-18T23:56:04.1234Z",
            "2015-09-18T23:56:04.124Z",
            "2015-09-18T23:56:05.000Z",
            "2015-09-18T23:57:00.000Z",
            "2015-09-18T24:00:00.000Z",
            "2015-09-19T00:00:00.000Z",
            "2015-10-00T00:00:00.000Z",
            "2016-10-00T00:00:00.000Z",
            "9999-12-31T23:59:59.999Z",
        ]
        .repeat(32);
        x.iter(|| {
            for ts in &timestamps {
                black_box(try_parse_monotonic_iso8601_timestamp(ts));
            }
        })
    });
}

fn create_mem_mem_client() -> Result<PersistClient, ExternalError> {
    let cfg = PersistConfig::new_default_configs(&DUMMY_BUILD_INFO, SYSTEM_TIME.clone());
    let blob = Arc::new(MemBlob::open(MemBlobConfig::default()));
    let consensus = Arc::new(MemConsensus::default());
    let metrics = Arc::new(Metrics::new(&cfg, &MetricsRegistry::new()));
    let isolated_runtime = Arc::new(IsolatedRuntime::new_for_tests());
    let pubsub_sender = PubSubClientConnection::noop().sender;
    let shared_states = Arc::new(StateCache::new(
        &cfg,
        Arc::clone(&metrics),
        Arc::clone(&pubsub_sender),
    ));
    PersistClient::new(
        cfg,
        blob,
        consensus,
        metrics,
        isolated_runtime,
        shared_states,
        pubsub_sender,
    )
}

async fn create_file_pg_client()
-> Result<Option<(Arc<PostgresConsensus>, PersistClient, TempDir)>, ExternalError> {
    let pg = match PostgresConsensusConfig::new_for_test()? {
        Some(x) => x,
        None => return Ok(None),
    };
    let dir = tempfile::tempdir().map_err(anyhow::Error::new)?;
    let file = FileBlobConfig::from(dir.path());

    let cfg = PersistConfig::new_default_configs(&DUMMY_BUILD_INFO, SYSTEM_TIME.clone());
    let blob = Arc::new(FileBlob::open(file).await?);
    let postgres_consensus = Arc::new(PostgresConsensus::open(pg).await?);
    let consensus = Arc::clone(&postgres_consensus);
    let metrics = Arc::new(Metrics::new(&cfg, &MetricsRegistry::new()));
    let isolated_runtime = Arc::new(IsolatedRuntime::new_for_tests());
    let pubsub_sender = PubSubClientConnection::noop().sender;
    let shared_states = Arc::new(StateCache::new(
        &cfg,
        Arc::clone(&metrics),
        Arc::clone(&pubsub_sender),
    ));
    let client = PersistClient::new(
        cfg,
        blob,
        consensus,
        metrics,
        isolated_runtime,
        shared_states,
        pubsub_sender,
    )?;
    Ok(Some((postgres_consensus, client, dir)))
}

async fn create_s3_pg_client()
-> Result<Option<(Arc<PostgresConsensus>, PersistClient)>, ExternalError> {
    let s3 = match S3BlobConfig::new_for_test().await? {
        Some(x) => x,
        None => return Ok(None),
    };
    let pg = match PostgresConsensusConfig::new_for_test()? {
        Some(x) => x,
        None => return Ok(None),
    };

    let cfg = PersistConfig::new_default_configs(&DUMMY_BUILD_INFO, SYSTEM_TIME.clone());
    let blob = Arc::new(S3Blob::open(s3).await?);
    let postgres_consensus = Arc::new(PostgresConsensus::open(pg).await?);
    let consensus = Arc::clone(&postgres_consensus);
    let metrics = Arc::new(Metrics::new(&cfg, &MetricsRegistry::new()));
    let isolated_runtime = Arc::new(IsolatedRuntime::new_for_tests());
    let pubsub_sender = PubSubClientConnection::noop().sender;
    let shared_states = Arc::new(StateCache::new(
        &cfg,
        Arc::clone(&metrics),
        Arc::clone(&pubsub_sender),
    ));
    let client = PersistClient::new(
        cfg,
        blob,
        consensus,
        metrics,
        isolated_runtime,
        shared_states,
        pubsub_sender,
    )?;
    Ok(Some((postgres_consensus, client)))
}

fn bench_all_clients<BenchClientFn>(
    g: &mut BenchmarkGroup<'_, WallTime>,
    runtime: &Runtime,
    data: &DataGenerator,
    bench_client_fn: BenchClientFn,
) where
    BenchClientFn: Fn(&mut Bencher, &PersistClient),
{
    // Unlike the other ones, create a new mem blob before each call to
    // bench_client_fn and drop it after to keep mem usage down.
    {
        g.bench_function(BenchmarkId::new("mem_mem", data.goodput_pretty()), |b| {
            let client = create_mem_mem_client().expect("failed to create mem_mem client");
            bench_client_fn(b, &client);
        });
    }

    // Create a directory that will automatically be dropped after the test
    // finishes.
    if let Some((postgres_consensus, client, tempdir)) = runtime
        .block_on(create_file_pg_client())
        .expect("failed to create file_pg client")
    {
        g.bench_function(BenchmarkId::new("file_pg", data.goodput_pretty()), |b| {
            runtime
                .block_on(postgres_consensus.drop_and_recreate())
                .expect("failed to drop and recreate postgres consensus");
            bench_client_fn(b, &client);
        });
        drop(tempdir);
    }

    // Only run S3+Postgres benchmarks if the magic env vars are set.
    if let Some((postgres_consensus, client)) = runtime
        .block_on(create_s3_pg_client())
        .expect("failed to create s3_pg client")
    {
        g.bench_function(BenchmarkId::new("s3_pg", data.goodput_pretty()), |b| {
            runtime
                .block_on(postgres_consensus.drop_and_recreate())
                .expect("failed to drop and recreate postgres consensus");
            bench_client_fn(b, &client);
        });
    }
}

fn bench_all_blob<BenchBlobFn>(
    g: &mut BenchmarkGroup<'_, WallTime>,
    runtime: &Runtime,
    data: &DataGenerator,
    bench_blob_fn: BenchBlobFn,
) where
    BenchBlobFn: Fn(&mut Bencher, &Arc<dyn Blob>),
{
    // Unlike the other ones, create a new mem blob before each call to
    // bench_blob_fn and drop it after to keep mem usage down.
    {
        g.bench_function(BenchmarkId::new("mem", data.goodput_pretty()), |b| {
            let mem_blob = MemBlob::open(MemBlobConfig::default());
            let mem_blob: Arc<dyn Blob> = Arc::new(mem_blob);
            bench_blob_fn(b, &mem_blob);
        });
    }

    // Create a directory that will automatically be dropped after the test
    // finishes.
    {
        let temp_dir = tempfile::tempdir().expect("failed to create temp directory");
        let file_blob = runtime
            .block_on(FileBlob::open(FileBlobConfig::from(temp_dir.path())))
            .expect("failed to create file blob");
        let file_blob: Arc<dyn Blob> = Arc::new(file_blob);
        g.bench_function(BenchmarkId::new("file", data.goodput_pretty()), |b| {
            bench_blob_fn(b, &file_blob);
        });
        drop(temp_dir);
    }

    // Only run S3 benchmarks if the magic env vars are set.
    if let Some(config) = runtime
        .block_on(S3BlobConfig::new_for_test())
        .expect("failed to load s3 config")
    {
        let s3_blob = runtime
            .block_on(S3Blob::open(config))
            .expect("failed to create s3 blob");
        let s3_blob: Arc<dyn Blob> = Arc::new(s3_blob);
        g.bench_function(BenchmarkId::new("s3", data.goodput_pretty()), |b| {
            bench_blob_fn(b, &s3_blob);
        });
    }
}

fn bench_all_consensus<BenchConsensusFn>(
    g: &mut BenchmarkGroup<'_, WallTime>,
    runtime: &Runtime,
    data: &DataGenerator,
    bench_consensus_fn: BenchConsensusFn,
) where
    BenchConsensusFn: Fn(&mut Bencher, &Arc<dyn Consensus>),
{
    // Unlike the other ones, create a new mem blob before each call to
    // bench_consensus_fn and drop it after to keep mem usage down.
    {
        g.bench_function(BenchmarkId::new("mem", data.goodput_pretty()), |b| {
            let mem_consensus: Arc<dyn Consensus> = Arc::new(MemConsensus::default());
            bench_consensus_fn(b, &mem_consensus);
        });
    }

    // Only run Postgres benchmarks if the magic env vars are set.
    if let Some(config) =
        PostgresConsensusConfig::new_for_test().expect("failed to load postgres config")
    {
        let postgres_consensus = runtime
            .block_on(PostgresConsensus::open(config))
            .expect("failed to create postgres consensus");
        let postgres_consensus = Arc::new(postgres_consensus);
        let consensus: Arc<dyn Consensus> = Arc::<PostgresConsensus>::clone(&postgres_consensus);
        g.bench_function(BenchmarkId::new("postgres", data.goodput_pretty()), |b| {
            runtime
                .block_on(postgres_consensus.drop_and_recreate())
                .expect("failed to drop and recreate postgres consensus");
            bench_consensus_fn(b, &consensus);
        });
    }
}

async fn load(
    write: &mut WriteHandle<Vec<u8>, Vec<u8>, u64, i64>,
    data: &DataGenerator,
) -> (usize, Antichain<u64>) {
    let mut batch_count = 0;
    let mut max_ts = u64::minimum();
    for batch in data.batches() {
        batch_count += 1;
        max_ts = match batch.get(batch.len() - 1) {
            Some((_, max_ts, _)) => u64::decode(max_ts),
            None => continue,
        };
        let updates = batch
            .iter()
            .map(|((k, v), t, d)| ((k.to_vec(), v.to_vec()), u64::decode(t), i64::decode(d)));
        write
            .compare_and_append(
                updates,
                write.upper().clone(),
                Antichain::from_elem(max_ts + 1),
            )
            .await
            .expect("invalid usage")
            .expect("unexpected upper");
    }
    (batch_count, Antichain::from_elem(max_ts))
}

// The grouping here is an artifact of criterion's interaction with the
// plug-able rust benchmark harness. We use criterion's groups instead.
criterion_group! {
    benches,
    bench_persist,
}
criterion_group! {
    name = shard_metrics;
    config = Criterion::default()
        .sample_size(10)
        .warm_up_time(std::time::Duration::from_secs(1))
        .measurement_time(std::time::Duration::from_secs(2));
    targets = plumbing::bench_shard_metrics_gather
}
criterion_main!(benches, shard_metrics);
