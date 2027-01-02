// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Concurrent [mz_persist::location::Blob::set]s of fixed-size objects,
//! reporting latency and throughput.
//!
//! Written to compare GCS multipart uploads with single-request uploads
//! (PER-147). Run it once with `--gcs-multipart-upload-enabled true` and once
//! with `false`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::anyhow;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use mz_ore::cast::CastLossy;
use mz_ore::error::ErrorExt;
use mz_ore::metrics::MetricsRegistry;
use mz_ore::now::SYSTEM_TIME;
use mz_ore::url::SensitiveUrl;
use mz_persist::cfg::BlobConfig;
use mz_persist::gcs::{GCS_MULTIPART_UPLOAD_ENABLED, GcsBlobConfig, MULTIPART_THRESHOLD};
use mz_persist::location::Blob;
use uuid::Uuid;

use crate::cfg::PersistConfig;
use crate::cli::args::open_blob;
use crate::cli::bench::blob_read::summary;
use crate::metrics::Metrics;

/// Concurrent persist blob writes.
#[derive(Debug, clap::Args)]
pub struct BlobWriteArgs {
    /// Blob to write to. Each round writes objects directly under its prefix,
    /// then deletes them.
    #[clap(long, env = "BLOB_URI")]
    blob_uri: SensitiveUrl,
    /// Sets `persist_gcs_multipart_upload_enabled`, which only gcs:// blob
    /// URIs read.
    #[clap(long, action = clap::ArgAction::Set)]
    gcs_multipart_upload_enabled: bool,
    /// Object sizes. 4 MiB is under the multipart threshold, and 128 MiB is
    /// persist's target blob size.
    #[clap(long, value_delimiter = ',', default_value = "4,16,64,128")]
    sizes_mib: Vec<usize>,
    /// Runs one round per value for each size, in order.
    #[clap(long, value_delimiter = ',', default_value = "1,2")]
    concurrency: Vec<usize>,
    /// Multipart upload part sizes, which only gcs:// blob URIs read. Runs one
    /// round per value for each size and concurrency, in order.
    #[clap(long, value_delimiter = ',', default_value = "8")]
    part_sizes_mib: Vec<usize>,
    /// Skips rounds whose size times concurrency is over this. All the bytes
    /// in flight share the uplink: at 128 MiB in flight, it needs about
    /// 1.5 MiB/s for every request to finish within persist's 90s attempt
    /// timeout.
    #[clap(long, default_value_t = 128)]
    max_in_flight_mib: usize,
    /// Writers start no new set after this long. A round lasts until every
    /// in-flight set finishes.
    #[clap(long, value_parser = humantime::parse_duration, default_value = "30s")]
    duration: Duration,
}

#[derive(Debug, Default)]
struct WriterStats {
    latencies: Vec<Duration>,
    failed_latencies: Vec<Duration>,
    bytes: u64,
    errors: BTreeMap<String, u64>,
    keys: Vec<String>,
}

/// Runs the blob-write bench.
pub(crate) async fn run(args: BlobWriteArgs) -> Result<(), anyhow::Error> {
    let cfg = PersistConfig::new_default_configs(&crate::BUILD_INFO, SYSTEM_TIME.clone());
    cfg.set_config(
        &GCS_MULTIPART_UPLOAD_ENABLED,
        args.gcs_multipart_upload_enabled,
    );
    let registry = MetricsRegistry::new();
    let metrics = Arc::new(Metrics::new(&cfg, &registry));
    let mut blobs = Vec::new();
    for &part_size_mib in &args.part_sizes_mib {
        let knobs = Box::new(cfg.clone());
        let blob_metrics = metrics.s3_blob.clone();
        let uri = &args.blob_uri;
        // `BlobConfig::try_from` builds GCS configs with the production part
        // size.
        let config = if uri.scheme() == "gcs" {
            let bucket = uri
                .host()
                .ok_or_else(|| anyhow!("missing bucket: {}", uri.as_str()))?
                .to_string();
            let prefix = uri
                .path()
                .strip_prefix('/')
                .unwrap_or_else(|| uri.path())
                .to_string();
            BlobConfig::Gcs(
                GcsBlobConfig::new(
                    bucket,
                    prefix,
                    MULTIPART_THRESHOLD,
                    part_size_mib * 1024 * 1024,
                    knobs,
                    blob_metrics,
                )
                .await?,
            )
        } else {
            BlobConfig::try_from(uri, knobs, blob_metrics).await?
        };
        let blob = open_blob(config, true, Arc::clone(&metrics)).await?;
        blobs.push((part_size_mib, blob));
    }

    for &size_mib in &args.sizes_mib {
        let mut data = vec![0; size_mib * 1024 * 1024];
        rand::fill(&mut data[..]);
        let data = Bytes::from(data);

        for &concurrency in &args.concurrency {
            if size_mib * concurrency > args.max_in_flight_mib {
                println!(
                    "size_mib={size_mib} concurrency={concurrency} skipped: over \
                    --max-in-flight-mib={}",
                    args.max_in_flight_mib,
                );
                continue;
            }
            for (part_size_mib, blob) in &blobs {
                let single_before = operations(&registry, "set_single");
                let multi_before = operations(&registry, "set_multi_create");
                let parts_before = operations(&registry, "set_multi_part");
                let start = Instant::now();
                let total = write(blob, &data, concurrency, start + args.duration).await;
                let elapsed = start.elapsed();

                println!(
                    "gcs_multipart_upload_enabled={} size_mib={} concurrency={} \
                    part_size_mib={} elapsed={:.1}s set_MiB/s={:.1} single_sets={} \
                    multipart_sets={} parts={}",
                    args.gcs_multipart_upload_enabled,
                    size_mib,
                    concurrency,
                    part_size_mib,
                    elapsed.as_secs_f64(),
                    f64::cast_lossy(total.bytes) / (1024.0 * 1024.0) / elapsed.as_secs_f64(),
                    operations(&registry, "set_single") - single_before,
                    operations(&registry, "set_multi_create") - multi_before,
                    operations(&registry, "set_multi_part") - parts_before,
                );
                println!(
                    "  sets: {} errors={}",
                    summary(total.latencies),
                    total.errors.values().sum::<u64>(),
                );
                println!("  failed sets: {}", summary(total.failed_latencies));
                for (err, count) in &total.errors {
                    println!("  set error {count}x: {err}");
                }

                futures::stream::iter(total.keys)
                    .map(|key| async move { blob.delete(&key).await })
                    .buffer_unordered(64)
                    .try_collect::<Vec<_>>()
                    .await?;
            }
        }
    }
    Ok(())
}

/// Sets `data` under new keys from `concurrency` writers until `deadline`.
async fn write(
    blob: &Arc<dyn Blob>,
    data: &Bytes,
    concurrency: usize,
    deadline: Instant,
) -> WriterStats {
    let writers: Vec<_> = (0..concurrency)
        .map(|_| {
            let blob = Arc::clone(blob);
            let data = data.clone();
            mz_ore::task::spawn(|| "blob_write_bench_writer", async move {
                let mut stats = WriterStats::default();
                while Instant::now() < deadline {
                    // GCS allows one write per second to each object name, so
                    // every set gets a new key.
                    let key = Uuid::new_v4().to_string();
                    let set_start = Instant::now();
                    let result = blob.set(&key, data.clone()).await;
                    let elapsed = set_start.elapsed();
                    match result {
                        Ok(()) => {
                            stats.latencies.push(elapsed);
                            stats.bytes += u64::try_from(data.len()).expect("fits");
                        }
                        Err(err) => {
                            stats.failed_latencies.push(elapsed);
                            *stats
                                .errors
                                .entry(err.display_with_causes().to_string())
                                .or_default() += 1;
                        }
                    }
                    stats.keys.push(key);
                }
                stats
            })
        })
        .collect();

    let mut total = WriterStats::default();
    for writer in writers {
        let stats = writer.await;
        total.latencies.extend(stats.latencies);
        total.failed_latencies.extend(stats.failed_latencies);
        total.bytes += stats.bytes;
        for (err, count) in stats.errors {
            *total.errors.entry(err).or_default() += count;
        }
        total.keys.extend(stats.keys);
    }
    total
}

/// The `mz_persist_s3_operations` counter for `op`, which can't be read from
/// [mz_persist::metrics::S3BlobMetrics] outside its crate.
fn operations(registry: &MetricsRegistry, op: &str) -> u64 {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "mz_persist_s3_operations")
        .flat_map(|family| family.get_metric())
        .find(|metric| {
            metric
                .get_label()
                .iter()
                .any(|label| label.name() == "op" && label.value() == op)
        })
        .map_or(0, |metric| u64::cast_lossy(metric.get_counter().value()))
}
