// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! CLI introspection tools for persist

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::marker::PhantomData;
use std::pin::pin;
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use anyhow::{anyhow, bail};
use arrow::array::{ArrayRef, new_empty_array};
use arrow::datatypes::DataType;
use bytes::{BufMut, Bytes};
use differential_dataflow::lattice::Lattice;
use differential_dataflow::trace::Description;
use futures_util::{StreamExt, TryStreamExt};
use mz_ore::cast::CastFrom;
use mz_ore::metrics::MetricsRegistry;
use mz_ore::now::SYSTEM_TIME;
use mz_ore::url::SensitiveUrl;
use mz_persist::indexed::encoding::BlobTraceBatchPart;
use mz_persist::location::VersionedData;
use mz_persist_types::codec_impls::TodoColumnarDecoder;
use mz_persist_types::columnar::{ColumnEncoder, Schema};
use mz_persist_types::stats::NoneStats;
use mz_persist_types::{Codec, Codec64};
use mz_proto::RustType;
use prost::Message;
use serde_json::json;

use crate::async_runtime::IsolatedRuntime;
use crate::cache::StateCache;
use crate::cli::args::{NO_COMMIT, READ_ALL_BUILD_INFO, StateArgs, make_blob, make_consensus};
use crate::error::CodecConcreteType;
use crate::fetch::{EncodedPart, FetchConfig};
use crate::internal::encoding::{Rollup, UntypedState};
use crate::internal::paths::{
    BlobKey, BlobKeyPrefix, PartialBatchKey, PartialBlobKey, PartialRollupKey, WriterKey,
};
use crate::internal::state::{
    BatchPart, HollowBlobRef, HollowRunRef, ProtoRollup, ProtoStateDiff, RunPart, State,
};
use crate::internal::state_diff::StateDiff;
use crate::internal::state_versions::{StateVersions, UntypedStateVersionsIter};
use crate::rpc::NoopPubSubSender;
use crate::usage::{HumanBytes, StorageUsageClient};
use crate::{Metrics, PersistClient, PersistConfig, ShardId};

/// Commands for read-only inspection of persist state
#[derive(Debug, clap::Args)]
pub struct InspectArgs {
    #[clap(subcommand)]
    command: Command,
}

/// Individual subcommands of inspect
#[derive(Debug, clap::Subcommand)]
pub(crate) enum Command {
    /// Prints latest consensus state as JSON
    State(StateArgs),

    /// Prints latest consensus rollup state as JSON
    StateRollup(StateRollupArgs),

    /// Prints consensus rollup state of all known rollups as JSON
    StateRollups(StateArgs),

    /// Prints the count and size of blobs in an environment
    BlobCount(BlobArgs),

    /// Prints blob batch part contents
    BlobBatchPart(BlobBatchPartArgs),

    /// Prints consolidated and unconsolidated size, in bytes and update count
    ConsolidatedSize(StateArgs),

    /// Prints the unreferenced blobs across all shards
    UnreferencedBlobs(StateArgs),

    /// Prints various statistics about the latest rollups for all the shards in an environment
    ShardStats(BlobArgs),

    /// Prints information about blob usage for a shard
    BlobUsage(StateArgs),

    /// Checks that every blob referenced by a live state version exists, as JSON
    AuditBlobs(StateArgs),

    /// Reports the controller since, upper and size in updates from one shard state
    AuditFrontiers(StateArgs),

    /// Prints each consensus state change as JSON. Output includes the full consensus state
    /// before and after each state transitions:
    ///
    /// ```text
    /// {
    ///     "previous": previous_consensus_state,
    ///     "new": new_consensus_state,
    /// }
    /// ```
    ///
    /// This is most helpfully consumed using a JSON diff tool like `jd`. A useful incantation
    /// to show only the changed fields between state transitions:
    ///
    /// ```text
    /// persistcli inspect state-diff --shard-id <shard> --consensus-uri <consensus_uri> |
    ///     while read diff; do
    ///         echo $diff | jq '.new' > temp_new
    ///         echo $diff | jq '.previous' > temp_previous
    ///         echo $diff | jq '.new.seqno'
    ///         jd -color -set temp_previous temp_new
    ///     done
    /// ```
    ///
    #[clap(verbatim_doc_comment)]
    StateDiff(StateArgs),
}

/// Runs the given read-only inspect command.
pub async fn run(command: InspectArgs) -> Result<(), anyhow::Error> {
    match command.command {
        Command::State(args) => {
            let state = fetch_latest_state(&args).await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&state).expect("unserializable state")
            );
        }
        Command::StateRollup(args) => {
            let state_rollup = fetch_state_rollup(&args).await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&state_rollup).expect("unserializable state")
            );
        }
        Command::StateRollups(args) => {
            let state_rollups = fetch_state_rollups(&args).await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&state_rollups).expect("unserializable state")
            );
        }
        Command::StateDiff(args) => {
            let states = fetch_state_diffs(&args).await?;
            for window in states.windows(2) {
                println!(
                    "{}",
                    json!({
                        "previous": window[0],
                        "new": window[1]
                    })
                );
            }
        }
        Command::BlobCount(args) => {
            let blob_counts = blob_counts(&args.blob_uri).await?;
            println!("{}", json!(blob_counts));
        }
        Command::BlobBatchPart(args) => {
            let shard_id = ShardId::from_str(&args.shard_id).expect("invalid shard id");
            let updates = blob_batch_part(&args.blob_uri, shard_id, args.key, args.limit).await?;
            println!("{}", json!(updates));
        }
        Command::ConsolidatedSize(args) => {
            let () = consolidated_size(&args).await?;
        }
        Command::UnreferencedBlobs(args) => {
            let unreferenced_blobs = unreferenced_blobs(&args).await?;
            println!("{}", json!(unreferenced_blobs));
        }
        Command::BlobUsage(args) => {
            let () = blob_usage(&args).await?;
        }
        Command::ShardStats(args) => {
            shard_stats(&args.blob_uri).await?;
        }
        Command::AuditBlobs(args) => {
            let versions = args.open().await?;
            let report = audit_blobs(&versions, args.shard_id()).await?;
            println!("{}", json!(report));
        }
        Command::AuditFrontiers(args) => {
            let versions = args.open().await?;
            let report = audit_frontiers(&versions, args.shard_id()).await?;
            println!("{}", json!(report));
        }
    }

    Ok(())
}

/// Arguments for viewing the state rollup of a shard
#[derive(Debug, Clone, clap::Parser)]
pub struct StateRollupArgs {
    #[clap(flatten)]
    pub(crate) state: StateArgs,

    /// Inspect the state rollup with the given ID, if available.
    #[clap(long)]
    pub(crate) rollup_key: Option<String>,
}

/// Fetches the current state of a given shard
pub async fn fetch_latest_state(args: &StateArgs) -> Result<impl serde::Serialize, anyhow::Error> {
    let shard_id = args.shard_id();
    let state_versions = args.open().await?;
    let versions = state_versions
        .fetch_recent_live_diffs::<u64>(&shard_id)
        .await;
    let state = state_versions
        .fetch_current_state::<u64>(&shard_id, versions.0.clone())
        .await;
    Ok(Rollup::from_untyped_state_without_diffs(state).into_proto())
}

/// Fetches a state rollup of a given shard. If the seqno is not provided, choose the latest;
/// if the rollup id is not provided, discover it by inspecting state.
pub async fn fetch_state_rollup(
    args: &StateRollupArgs,
) -> Result<impl serde::Serialize, anyhow::Error> {
    let shard_id = args.state.shard_id();
    let state_versions = args.state.open().await?;

    let rollup_key = if let Some(rollup_key) = &args.rollup_key {
        PartialRollupKey(rollup_key.to_owned())
    } else {
        let latest_state = state_versions.consensus.head(&shard_id.to_string()).await?;
        let diff_buf = latest_state.ok_or_else(|| anyhow!("unknown shard"))?;
        let diff = ProtoStateDiff::decode(diff_buf.data).expect("invalid encoded diff");
        PartialRollupKey(diff.latest_rollup_key)
    };
    let rollup_buf = state_versions
        .blob
        .get(&rollup_key.complete(&shard_id))
        .await?
        .expect("fetching the specified state rollup");
    let proto = ProtoRollup::decode(rollup_buf).expect("invalid encoded state");
    Ok(proto)
}

/// Fetches the state from all known rollups of a given shard
pub async fn fetch_state_rollups(args: &StateArgs) -> Result<impl serde::Serialize, anyhow::Error> {
    let shard_id = args.shard_id();
    let state_versions = args.open().await?;

    let mut rollup_keys = BTreeSet::new();
    let mut state_iter = state_versions
        .fetch_all_live_states::<u64>(shard_id)
        .await
        .expect("requested shard should exist")
        .check_ts_codec()?;
    while let Some(v) = state_iter.next(|_| {}) {
        for rollup in v.collections.rollups.values() {
            rollup_keys.insert(rollup.key.clone());
        }
    }

    if rollup_keys.is_empty() {
        return Err(anyhow!("unknown shard"));
    }

    let mut rollup_states = BTreeMap::new();
    for key in rollup_keys {
        let rollup_buf = state_versions
            .blob
            .get(&key.complete(&shard_id))
            .await
            .unwrap();
        if let Some(rollup_buf) = rollup_buf {
            let proto = ProtoRollup::decode(rollup_buf).expect("invalid encoded state");
            rollup_states.insert(key.to_string(), proto);
        }
    }

    Ok(rollup_states)
}

/// Fetches each state in a shard
pub async fn fetch_state_diffs(
    args: &StateArgs,
) -> Result<Vec<impl serde::Serialize>, anyhow::Error> {
    let shard_id = args.shard_id();
    let state_versions = args.open().await?;

    let mut live_states = vec![];
    let mut state_iter = state_versions
        .fetch_all_live_states::<u64>(shard_id)
        .await
        .expect("requested shard should exist")
        .check_ts_codec()?;
    while let Some(_) = state_iter.next(|_| {}) {
        live_states.push(state_iter.into_rollup_proto_without_diffs());
    }

    Ok(live_states)
}

/// Arguments for viewing contents of a batch part
#[derive(Debug, Clone, clap::Parser)]
pub struct BlobBatchPartArgs {
    /// Shard to view
    #[clap(long)]
    shard_id: String,

    /// Blob key (without shard)
    #[clap(long)]
    key: String,

    /// Blob to use
    ///
    /// When connecting to a deployed environment's blob, the necessary connection glue must be in
    /// place. e.g. for S3, sign into SSO, set AWS_PROFILE and AWS_REGION appropriately, with a blob
    /// URI scoped to the environment's bucket prefix.
    #[clap(long)]
    blob_uri: SensitiveUrl,

    /// Number of updates to output. Default is unbounded.
    #[clap(long, default_value = "18446744073709551615")]
    limit: usize,
}

#[derive(Debug, serde::Serialize)]
struct BatchPartOutput {
    desc: Description<u64>,
    updates: Vec<BatchPartUpdate>,
}

#[derive(Debug, serde::Serialize)]
struct BatchPartUpdate {
    k: String,
    v: String,
    t: u64,
    d: i64,
}

/// Fetches the updates in a blob batch part
pub async fn blob_batch_part(
    blob_uri: &SensitiveUrl,
    shard_id: ShardId,
    partial_key: String,
    limit: usize,
) -> Result<impl serde::Serialize, anyhow::Error> {
    let cfg = PersistConfig::new_default_configs(&READ_ALL_BUILD_INFO, SYSTEM_TIME.clone());
    let metrics = Arc::new(Metrics::new(&cfg, &MetricsRegistry::new()));
    let blob = make_blob(&cfg, blob_uri, NO_COMMIT, Arc::clone(&metrics)).await?;

    let key = PartialBatchKey(partial_key);
    let buf = blob
        .get(&*key.complete(&shard_id))
        .await
        .expect("blob exists")
        .expect("part exists");
    let parsed = BlobTraceBatchPart::<u64>::decode(&buf, &metrics.columnar).expect("decodable");
    let desc = parsed.desc.clone();

    let encoded_part = EncodedPart::new(
        &FetchConfig::from_persist_config(&cfg),
        metrics.read.snapshot.clone(),
        parsed.desc.clone(),
        &key.0,
        None,
        parsed,
    );
    let mut out = BatchPartOutput {
        desc,
        updates: Vec::new(),
    };
    let records = encoded_part
        .updates()
        .as_part()
        .ok_or_else(|| anyhow!("expected structured data"))?
        .as_ord();
    for (k, v, t, d) in records.iter() {
        if out.updates.len() > limit {
            break;
        }
        out.updates.push(BatchPartUpdate {
            k: k.to_string(),
            v: v.to_string(),
            t: u64::from_le_bytes(t),
            d: i64::from_le_bytes(d),
        });
    }

    Ok(out)
}

async fn consolidated_size(args: &StateArgs) -> Result<(), anyhow::Error> {
    let shard_id = args.shard_id();
    let state_versions = args.open().await?;
    let cfg = &state_versions.cfg;
    let versions = state_versions
        .fetch_recent_live_diffs::<u64>(&shard_id)
        .await;
    let state = state_versions
        .fetch_current_state::<u64>(&shard_id, versions.0.clone())
        .await;
    let state = state.check_ts_codec(&shard_id)?;
    let shard_metrics = state_versions.metrics.shards.shard(&shard_id, "unknown");
    // This is odd, but advance by the upper to get maximal consolidation.
    let as_of = state.upper().borrow();

    let mut parts = Vec::new();
    for batch in state.collections.trace.batches() {
        let mut part_stream =
            pin!(batch.part_stream(shard_id, &*state_versions.blob, &*state_versions.metrics));
        while let Some(part) = part_stream.try_next().await? {
            tracing::info!("fetching {}", part.printable_name());
            let encoded_part = EncodedPart::fetch(
                &FetchConfig::from_persist_config(cfg),
                &shard_id,
                &*state_versions.blob,
                &state_versions.metrics,
                &shard_metrics,
                &state_versions.metrics.read.snapshot,
                &batch.desc,
                &part,
            )
            .await
            .expect("part exists");
            let part = encoded_part.updates();
            let part = part
                .as_part()
                .ok_or_else(|| anyhow!("expected structured data"))?
                .as_ord();
            parts.push(part);
        }
    }

    let mut updates = vec![];
    for part in &parts {
        for (k, v, t, d) in part.iter() {
            let mut t = <u64 as Codec64>::decode(t);
            t.advance_by(as_of);
            let d = <i64 as Codec64>::decode(d);
            updates.push(((k, v), t, d));
        }
    }

    let bytes: usize = updates
        .iter()
        .map(|((k, v), _, _)| k.goodbytes() + v.goodbytes())
        .sum();
    println!("before: {} updates {} bytes", updates.len(), bytes);
    differential_dataflow::consolidation::consolidate_updates(&mut updates);
    let bytes: usize = updates
        .iter()
        .map(|((k, v), _, _)| k.goodbytes() + v.goodbytes())
        .sum();
    println!("after : {} updates {} bytes", updates.len(), bytes);

    Ok(())
}

/// Arguments for commands that run only against the blob store.
#[derive(Debug, Clone, clap::Parser)]
pub struct BlobArgs {
    /// Blob to use
    ///
    /// When connecting to a deployed environment's blob, the necessary connection glue must be in
    /// place. e.g. for S3, sign into SSO, set AWS_PROFILE and AWS_REGION appropriately, with a blob
    /// URI scoped to the environment's bucket prefix.
    #[clap(long)]
    blob_uri: SensitiveUrl,
}

#[derive(Debug, Default, serde::Serialize)]
struct BlobCounts {
    batch_part_count: usize,
    batch_part_bytes: usize,
    rollup_count: usize,
    rollup_bytes: usize,
}

/// Fetches the blob count for given path
pub async fn blob_counts(blob_uri: &SensitiveUrl) -> Result<impl serde::Serialize, anyhow::Error> {
    let cfg = PersistConfig::new_default_configs(&READ_ALL_BUILD_INFO, SYSTEM_TIME.clone());
    let metrics = Arc::new(Metrics::new(&cfg, &MetricsRegistry::new()));
    let blob = make_blob(&cfg, blob_uri, NO_COMMIT, metrics).await?;

    let mut blob_counts = BTreeMap::new();
    let () = blob
        .list_keys_and_metadata(&BlobKeyPrefix::All.to_string(), &mut |metadata| {
            match BlobKey::parse_ids(metadata.key) {
                Ok((shard, PartialBlobKey::Batch(_, _))) => {
                    let blob_count = blob_counts.entry(shard).or_insert_with(BlobCounts::default);
                    blob_count.batch_part_count += 1;
                    blob_count.batch_part_bytes += usize::cast_from(metadata.size_in_bytes);
                }
                Ok((shard, PartialBlobKey::Rollup(_, _))) => {
                    let blob_count = blob_counts.entry(shard).or_insert_with(BlobCounts::default);
                    blob_count.rollup_count += 1;
                    blob_count.rollup_bytes += usize::cast_from(metadata.size_in_bytes);
                }
                Err(err) => {
                    eprintln!("error parsing blob: {}", err);
                }
            }
        })
        .await?;

    Ok(blob_counts)
}

/// Rummages through S3 to find the latest rollup for each shard, then calculates summary stats.
pub async fn shard_stats(blob_uri: &SensitiveUrl) -> anyhow::Result<()> {
    let cfg = PersistConfig::new_default_configs(&READ_ALL_BUILD_INFO, SYSTEM_TIME.clone());
    let metrics = Arc::new(Metrics::new(&cfg, &MetricsRegistry::new()));
    let blob = make_blob(&cfg, blob_uri, NO_COMMIT, metrics).await?;

    // Collect the latest rollup for every shard with the given blob_uri
    let mut rollup_keys = BTreeMap::new();
    blob.list_keys_and_metadata(&BlobKeyPrefix::All.to_string(), &mut |metadata| {
        if let Ok((shard, PartialBlobKey::Rollup(seqno, rollup_id))) =
            BlobKey::parse_ids(metadata.key)
        {
            let key = (seqno, rollup_id);
            match rollup_keys.entry(shard) {
                Entry::Vacant(v) => {
                    v.insert(key);
                }
                Entry::Occupied(o) => {
                    if key.0 > o.get().0 {
                        *o.into_mut() = key;
                    }
                }
            };
        }
    })
    .await?;

    println!(
        "shard,bytes,parts,runs,batches,empty_batches,longest_run,byte_width,leased_readers,critical_readers,writers"
    );
    for (shard, (seqno, rollup)) in rollup_keys {
        let rollup_key = PartialRollupKey::new(seqno, &rollup).complete(&shard);
        // Basic stats about the trace.
        let mut bytes = 0;
        let mut parts = 0;
        let mut runs = 0;
        let mut batches = 0;
        let mut empty_batches = 0;
        let mut longest_run = 0;
        // The sum of the largest part in every run, measured in bytes.
        // A rough proxy for the worst-case amount of data we'd need to fetch to consolidate
        // down a single key-value pair.
        let mut byte_width = 0;

        let Some(rollup) = blob.get(&rollup_key).await? else {
            // Deleted between listing and now?
            continue;
        };

        let state: State<u64> =
            UntypedState::decode(&cfg.build_version, rollup).check_ts_codec(&shard)?;

        let leased_readers = state.collections.leased_readers.len();
        let critical_readers = state.collections.critical_readers.len();
        let writers = state.collections.writers.len();

        state.collections.trace.map_batches(|b| {
            bytes += b.encoded_size_bytes();
            parts += b.part_count();
            batches += 1;
            if b.is_empty() {
                empty_batches += 1;
            }
            for (_meta, run) in b.runs() {
                let largest_part = run.iter().map(|p| p.max_part_bytes()).max().unwrap_or(0);
                runs += 1;
                longest_run = longest_run.max(run.len());
                byte_width += largest_part;
            }
        });
        println!(
            "{shard},{bytes},{parts},{runs},{batches},{empty_batches},{longest_run},{byte_width},{leased_readers},{critical_readers},{writers}"
        );
    }

    Ok(())
}

#[derive(Debug, Default, serde::Serialize)]
struct UnreferencedBlobs {
    batch_parts: BTreeSet<PartialBatchKey>,
    rollups: BTreeSet<PartialRollupKey>,
}

/// Fetches the unreferenced blobs for given environment
pub async fn unreferenced_blobs(args: &StateArgs) -> Result<impl serde::Serialize, anyhow::Error> {
    let shard_id = args.shard_id();
    let state_versions = args.open().await?;

    let mut all_parts = vec![];
    let mut all_rollups = vec![];
    let () = state_versions
        .blob
        .list_keys_and_metadata(
            &BlobKeyPrefix::Shard(&shard_id).to_string(),
            &mut |metadata| match BlobKey::parse_ids(metadata.key) {
                Ok((_, PartialBlobKey::Batch(writer, part))) => {
                    all_parts.push((PartialBatchKey::new(&writer, &part), writer.clone()));
                }
                Ok((_, PartialBlobKey::Rollup(seqno, rollup))) => {
                    all_rollups.push(PartialRollupKey::new(seqno, &rollup));
                }
                Err(_) => {}
            },
        )
        .await?;

    let mut state_iter = state_versions
        .fetch_all_live_states::<u64>(shard_id)
        .await
        .expect("requested shard should exist")
        .check_ts_codec()?;

    let mut known_parts = BTreeSet::new();
    let mut known_rollups = BTreeSet::new();
    while let Some(v) = state_iter.next(|_| {}) {
        for batch in v.collections.trace.batches() {
            // TODO: this may end up refetching externally-stored runs once per batch...
            // but if we have enough parts for this to be a problem, we may need to track a more
            // efficient state representation.
            let mut parts =
                pin!(batch.part_stream(shard_id, &*state_versions.blob, &*state_versions.metrics));
            while let Some(batch_part) = parts.next().await {
                match &*batch_part? {
                    BatchPart::Hollow(x) => known_parts.insert(x.key.clone()),
                    BatchPart::Inline { .. } => continue,
                };
            }
        }
        for rollup in v.collections.rollups.values() {
            known_rollups.insert(rollup.key.clone());
        }
    }

    let mut unreferenced_blobs = UnreferencedBlobs::default();
    // In the future, this is likely to include a "grace period" so recent but non-current
    // versions are also considered live
    let minimum_version = WriterKey::for_version(&state_versions.cfg.build_version);
    for (part, writer) in all_parts {
        let is_unreferenced = writer < minimum_version;
        if is_unreferenced && !known_parts.contains(&part) {
            unreferenced_blobs.batch_parts.insert(part);
        }
    }
    for rollup in all_rollups {
        if !known_rollups.contains(&rollup) {
            unreferenced_blobs.rollups.insert(rollup);
        }
    }

    Ok(unreferenced_blobs)
}

/// Returns information about blob usage for a shard
pub async fn blob_usage(args: &StateArgs) -> Result<(), anyhow::Error> {
    let shard_id = if args.shard_id.is_empty() {
        None
    } else {
        Some(args.shard_id())
    };
    let cfg = PersistConfig::new_default_configs(&READ_ALL_BUILD_INFO, SYSTEM_TIME.clone());
    let metrics_registry = MetricsRegistry::new();
    let metrics = Arc::new(Metrics::new(&cfg, &metrics_registry));
    let consensus =
        make_consensus(&cfg, &args.consensus_uri, NO_COMMIT, Arc::clone(&metrics)).await?;
    let blob = make_blob(&cfg, &args.blob_uri, NO_COMMIT, Arc::clone(&metrics)).await?;
    let isolated_runtime = Arc::new(IsolatedRuntime::new(&metrics_registry, None));
    let state_cache = Arc::new(StateCache::new(
        &cfg,
        Arc::clone(&metrics),
        Arc::new(NoopPubSubSender),
    ));
    let usage = StorageUsageClient::open(PersistClient::new(
        cfg,
        blob,
        consensus,
        metrics,
        isolated_runtime,
        state_cache,
        Arc::new(NoopPubSubSender),
    )?);

    if let Some(shard_id) = shard_id {
        let usage = usage.shard_usage_audit(shard_id).await;
        println!("{}\n{}", shard_id, usage);
    } else {
        let usage = usage.shards_usage_audit().await;
        let mut by_shard = usage.by_shard.iter().collect::<Vec<_>>();
        by_shard.sort_by_key(|(_, x)| x.total_bytes());
        by_shard.reverse();
        for (shard_id, usage) in by_shard {
            println!("{}\n{}\n", shard_id, usage);
        }
        println!("unattributable: {}", HumanBytes(usage.unattributable_bytes));
    }

    Ok(())
}

struct LiveShard {
    diffs: Vec<VersionedData>,
    earliest: UntypedState<u64>,
    current: State<u64>,
}

/// What a load of shard state found. The loads of [StateVersions] retry a
/// missing rollup indefinitely, which would hide data loss.
enum Loaded<T> {
    Uninitialized,
    Live(T),
    /// A rollup referenced by the head of consensus is absent from blob.
    MissingRollup(PartialRollupKey),
}

/// Reconstructs the endpoints of a single consensus scan.
async fn load_live_shard(
    versions: &StateVersions,
    shard_id: ShardId,
) -> Result<Loaded<LiveShard>, anyhow::Error> {
    let diffs = versions.fetch_all_live_diffs(&shard_id).await;
    let (Some(first), Some(last)) = (diffs.first(), diffs.last()) else {
        return Ok(Loaded::Uninitialized);
    };
    let earliest_seqno = first.seqno;
    let latest_rollup_key =
        StateDiff::<u64>::decode(&versions.cfg.build_version, last.data.clone()).latest_rollup_key;
    let Some(mut current) = versions
        .fetch_rollup_at_key::<u64>(&shard_id, &latest_rollup_key)
        .await
    else {
        return Ok(Loaded::MissingRollup(latest_rollup_key));
    };
    current.apply_encoded_diffs(&versions.cfg, &versions.metrics, &diffs);
    // GC removes a rollup from state only after truncating consensus past it,
    // so a consistent scan always finds the earliest live diff's rollup here.
    let earliest_rollup_key = current
        .rollups()
        .get(&earliest_seqno)
        .map(|rollup| rollup.key.clone())
        .ok_or_else(|| {
            anyhow!("head of {shard_id} has no rollup for the earliest live diff {earliest_seqno}")
        })?;
    let Some(earliest) = versions
        .fetch_rollup_at_key::<u64>(&shard_id, &earliest_rollup_key)
        .await
    else {
        return Ok(Loaded::MissingRollup(earliest_rollup_key));
    };
    Ok(Loaded::Live(LiveShard {
        diffs,
        earliest,
        current: current.check_ts_codec(&shard_id)?,
    }))
}

/// Reconstructs the head of consensus from the diffs since its latest rollup.
async fn load_head(
    versions: &StateVersions,
    shard_id: ShardId,
) -> Result<Loaded<State<u64>>, anyhow::Error> {
    let diffs = versions.fetch_recent_live_diffs::<u64>(&shard_id).await.0;
    let Some(last) = diffs.last() else {
        return Ok(Loaded::Uninitialized);
    };
    let key =
        StateDiff::<u64>::decode(&versions.cfg.build_version, last.data.clone()).latest_rollup_key;
    let Some(mut head) = versions.fetch_rollup_at_key::<u64>(&shard_id, &key).await else {
        return Ok(Loaded::MissingRollup(key));
    };
    head.apply_encoded_diffs(&versions.cfg, &versions.metrics, &diffs);
    Ok(Loaded::Live(head.check_ts_codec(&shard_id)?))
}

/// Rollup keys are never re-added. A key still referenced and missing on a
/// second load could not have been deleted by a concurrent GC.
async fn confirmed<T, F, Fut>(shard_id: ShardId, mut load: F) -> Result<Loaded<T>, anyhow::Error>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Loaded<T>, anyhow::Error>>,
{
    let mut previous_missing = None;
    for _ in 0..5 {
        match load().await? {
            Loaded::MissingRollup(key) => {
                if previous_missing.as_ref() == Some(&key) {
                    return Ok(Loaded::MissingRollup(key));
                }
                previous_missing = Some(key);
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
            loaded => return Ok(loaded),
        }
    }
    Err(anyhow!(
        "rollups referenced by the head of {shard_id} disappeared on repeated loads"
    ))
}

#[derive(Debug, Default, serde::Serialize)]
struct BlobAuditReport {
    since: Option<Vec<u64>>,
    missing: Vec<String>,
}

fn add_part(
    shard_id: ShardId,
    part: &RunPart<u64>,
    keys: &mut BTreeSet<String>,
    runs: &mut Vec<HollowRunRef<u64>>,
) {
    match part {
        RunPart::Single(BatchPart::Hollow(part)) => {
            keys.insert(part.key.complete(&shard_id).to_string());
        }
        RunPart::Single(BatchPart::Inline { .. }) => {}
        RunPart::Many(run) => {
            if keys.insert(run.key.complete(&shard_id).to_string()) {
                runs.push(run.clone());
            }
        }
    }
}

/// The key of every blob that a state version at or above seqno_since
/// references, including the parts of hollow runs.
async fn referenced_blobs(
    versions: &StateVersions,
    shard_id: ShardId,
    live: LiveShard,
) -> Result<BTreeSet<String>, anyhow::Error> {
    let seqno_since = live.current.seqno_since();
    let mut keys = BTreeSet::new();
    let mut runs = Vec::new();
    let mut add = |blob: HollowBlobRef<'_, u64>| match blob {
        HollowBlobRef::Batch(batch) => {
            for part in &batch.parts {
                add_part(shard_id, part, &mut keys, &mut runs);
            }
        }
        HollowBlobRef::Rollup(rollup) => {
            keys.insert(rollup.key.complete(&shard_id).to_string());
        }
    };
    let mut states = UntypedStateVersionsIter::new(
        shard_id,
        versions.cfg.clone(),
        Arc::clone(&versions.metrics),
        live.earliest,
        live.diffs,
    )
    .check_ts_codec()?;
    // NOTE: Visiting every part of every version would multiply the work by
    // the number of versions that a long read hold retains. Like GC, this
    // takes the first version in full and then only what each diff adds.
    let mut seeded = false;
    while let Some(state) = states.next(|diff| {
        if seeded {
            diff.referenced_blobs().for_each(&mut add);
        }
    }) {
        if !seeded && state.seqno >= seqno_since {
            state.blobs().for_each(&mut add);
            seeded = true;
        }
    }
    // A missing run is reported by its own key.
    while let Some(run) = runs.pop() {
        if let Some(run) = run.get(shard_id, &*versions.blob, &versions.metrics).await {
            for part in &run.parts {
                add_part(shard_id, part, &mut keys, &mut runs);
            }
        }
    }
    Ok(keys)
}

/// Checks every batch part, hollow run and rollup referenced at or above
/// seqno_since without taking a read hold that would prevent GC.
async fn audit_blobs(
    versions: &StateVersions,
    shard_id: ShardId,
) -> Result<BlobAuditReport, anyhow::Error> {
    let mut report = BlobAuditReport::default();
    let live = match confirmed(shard_id, || load_live_shard(versions, shard_id)).await? {
        Loaded::Uninitialized => return Ok(report),
        Loaded::MissingRollup(key) => {
            report.missing.push(key.complete(&shard_id).to_string());
            return Ok(report);
        }
        Loaded::Live(live) => live,
    };
    report.since = Some(live.current.collections.trace.since().elements().to_vec());
    let mut unlisted = referenced_blobs(versions, shard_id, live).await?;
    // Listing avoids fetching the contents of every referenced part.
    versions
        .blob
        .list_keys_and_metadata(&BlobKeyPrefix::Shard(&shard_id).to_string(), &mut |m| {
            unlisted.remove(m.key);
        })
        .await?;
    let mut absent = Vec::new();
    for key in unlisted {
        if versions.blob.get(&key).await?.is_none() {
            absent.push(key);
        }
    }
    if absent.is_empty() {
        return Ok(report);
    }
    // GC may have released every version that referenced a key between the
    // scan and the GETs. Keys are never referenced again once released, so a
    // key that a fresh scan still references is lost.
    let referenced = match confirmed(shard_id, || load_live_shard(versions, shard_id)).await? {
        Loaded::Live(fresh) => referenced_blobs(versions, shard_id, fresh).await?,
        Loaded::MissingRollup(key) => {
            report.missing.push(key.complete(&shard_id).to_string());
            return Ok(report);
        }
        Loaded::Uninitialized => {
            return Err(anyhow!(
                "{shard_id} lost all of its live diffs during the audit"
            ));
        }
    };
    report.missing = absent
        .into_iter()
        .filter(|key| referenced.contains(key))
        .collect();
    Ok(report)
}

#[derive(Debug, serde::Serialize)]
struct FrontierAuditReport {
    since: Vec<u64>,
    upper: Vec<u64>,
    updates: usize,
}

/// Reads the controller's critical since (or the shard since if unregistered)
/// and the export bootstrap state without taking a read hold.
async fn audit_frontiers(
    versions: &StateVersions,
    shard_id: ShardId,
) -> anyhow::Result<Option<FrontierAuditReport>> {
    let state = match confirmed(shard_id, || load_head(versions, shard_id)).await? {
        Loaded::Uninitialized => return Ok(None),
        Loaded::MissingRollup(key) => {
            return Err(anyhow!("{shard_id} references missing rollup {key}"));
        }
        Loaded::Live(state) => state,
    };
    let trace = &state.collections.trace;
    if state.collections.is_tombstone() {
        return Ok(None);
    }
    let since = state
        .collections
        .critical_readers
        .get(&PersistClient::CONTROLLER_CRITICAL_SINCE)
        .map_or_else(|| trace.since(), |reader| &reader.since);
    Ok(Some(FrontierAuditReport {
        since: since.elements().to_vec(),
        upper: trace.upper().elements().to_vec(),
        updates: trace.batches().map(|b| b.len).sum(),
    }))
}

/// The following is a very terrible hack that no one should draw inspiration from. Currently State
/// is generic over <K, V, T, D>, with KVD being represented as phantom data for type safety and to
/// detect persisted codec mismatches. However, reading persisted States does not require actually
/// decoding KVD, so we only need their codec _names_ to match, not the full types. For the purposes
/// of `persistcli inspect`, which only wants to read the persistent data, we create new types that
/// return static Codec names, and rebind the names if/when we get a CodecMismatch, so we can convince
/// the type system and our safety checks that we really can read the data.

#[derive(Default, Debug, PartialEq, Eq)]
pub(crate) struct K;
#[derive(Default, Debug, PartialEq, Eq)]
pub(crate) struct V;

pub(crate) static KVTD_CODECS: Mutex<(String, String, String, String, Option<CodecConcreteType>)> =
    Mutex::new((
        String::new(),
        String::new(),
        String::new(),
        String::new(),
        None,
    ));

impl Codec for K {
    type Storage = ();
    type Schema = ArrowTypeSchema<K>;

    fn codec_name() -> String {
        KVTD_CODECS.lock().expect("lockable").0.clone()
    }

    fn encode<B>(&self, _buf: &mut B)
    where
        B: BufMut,
    {
    }

    fn decode(_buf: &[u8], _schema: &ArrowTypeSchema<K>) -> Result<Self, String> {
        Ok(Self)
    }

    fn encode_schema(_schema: &Self::Schema) -> Bytes {
        Bytes::new()
    }

    fn decode_schema(buf: &Bytes) -> Self::Schema {
        assert_eq!(*buf, Bytes::new());
        ArrowTypeSchema::default()
    }
}

impl Codec for V {
    type Storage = ();
    type Schema = ArrowTypeSchema<V>;

    fn codec_name() -> String {
        KVTD_CODECS.lock().expect("lockable").1.clone()
    }

    fn encode<B>(&self, _buf: &mut B)
    where
        B: BufMut,
    {
    }

    fn decode(_buf: &[u8], _schema: &ArrowTypeSchema<V>) -> Result<Self, String> {
        Ok(Self)
    }

    fn encode_schema(_schema: &Self::Schema) -> Bytes {
        Bytes::new()
    }

    fn decode_schema(buf: &Bytes) -> Self::Schema {
        assert_eq!(*buf, Bytes::new());
        ArrowTypeSchema::default()
    }
}

/// A schema that knows only its column's arrow type. Compacting structured
/// parts sorts and migrates arrow columns directly and never converts them
/// to or from `T` values, so decoding errors and encoding values panics.
#[derive(Debug, PartialEq)]
pub(crate) struct ArrowTypeSchema<T>(Option<DataType>, PhantomData<T>);

impl<T> ArrowTypeSchema<T> {
    pub(crate) fn new(data_type: DataType) -> Self {
        ArrowTypeSchema(Some(data_type), PhantomData)
    }
}

// The type is unknown outside compaction, where `data_type` then errs.
impl<T> Default for ArrowTypeSchema<T> {
    fn default() -> Self {
        ArrowTypeSchema(None, PhantomData)
    }
}

impl<T: Debug + Send + Sync> Schema<T> for ArrowTypeSchema<T> {
    type ArrowColumn = ArrayRef;
    type Statistics = NoneStats;
    type Decoder = TodoColumnarDecoder<T>;
    type Encoder = ArrowTypeEncoder<T>;

    fn decoder(&self, _col: Self::ArrowColumn) -> Result<Self::Decoder, anyhow::Error> {
        bail!("persistcli cannot decode values of a shard's key or value type")
    }

    fn encoder(&self) -> Result<Self::Encoder, anyhow::Error> {
        match &self.0 {
            Some(data_type) => Ok(ArrowTypeEncoder(data_type.clone(), PhantomData)),
            None => bail!("persistcli does not know the arrow type of this schema"),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ArrowTypeEncoder<T>(DataType, PhantomData<T>);

impl<T> ColumnEncoder<T> for ArrowTypeEncoder<T> {
    type FinishedColumn = ArrayRef;

    fn goodbytes(&self) -> usize {
        0
    }

    fn append(&mut self, _val: &T) {
        unimplemented!("persistcli cannot encode values of a shard's key or value type")
    }

    fn append_null(&mut self) {
        unimplemented!("persistcli cannot encode values of a shard's key or value type")
    }

    // The type of a schema is read off the empty column its encoder finishes into.
    fn finish(self) -> Self::FinishedColumn {
        new_empty_array(&self.0)
    }
}

pub(crate) static FAKE_OPAQUE_CODEC: Mutex<String> = Mutex::new(String::new());

#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct O([u8; 8]);

impl Codec64 for O {
    fn codec_name() -> String {
        FAKE_OPAQUE_CODEC.lock().expect("lockable").clone()
    }

    fn encode(&self) -> [u8; 8] {
        self.0
    }

    fn decode(buf: [u8; 8]) -> Self {
        Self(buf)
    }
}

#[cfg(test)]
mod tests {
    use mz_dyncfg::ConfigUpdates;
    use timely::progress::Antichain;

    use crate::Diagnostics;
    use crate::batch::{INLINE_WRITES_SINGLE_MAX_BYTES, INLINE_WRITES_TOTAL_MAX_BYTES};
    use crate::critical::Opaque;
    use crate::tests::new_test_client;

    use super::*;

    async fn shard_with_parts(config: &ConfigUpdates) -> (PersistClient, ShardId) {
        let client = new_test_client(config).await;
        client.cfg.set_config(&INLINE_WRITES_SINGLE_MAX_BYTES, 0);
        client.cfg.set_config(&INLINE_WRITES_TOTAL_MAX_BYTES, 0);
        let shard_id = ShardId::new();
        let (mut write, _read) = client
            .expect_open::<String, String, u64, i64>(shard_id)
            .await;
        write
            .expect_compare_and_append(&[(("a".into(), "1".into()), 0, 1)], 0, 1)
            .await;
        (client, shard_id)
    }

    fn state_versions(client: &PersistClient) -> StateVersions {
        StateVersions::new(
            client.cfg.clone(),
            Arc::clone(&client.consensus),
            Arc::clone(&client.blob),
            Arc::clone(&client.metrics),
        )
    }

    async fn shard_keys(
        client: &PersistClient,
        shard_id: ShardId,
    ) -> Vec<(String, PartialBlobKey)> {
        let mut keys = Vec::new();
        client
            .blob
            .list_keys_and_metadata(&BlobKeyPrefix::Shard(&shard_id).to_string(), &mut |m| {
                let (_, partial) = BlobKey::parse_ids(m.key).expect("valid key");
                keys.push((m.key.to_owned(), partial));
            })
            .await
            .expect("listable");
        keys
    }

    #[mz_persist_proc::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn audit_blobs_reports_deleted_blobs(dyncfgs: ConfigUpdates) {
        let (client, shard_id) = shard_with_parts(&dyncfgs).await;
        let versions = state_versions(&client);

        let report = audit_blobs(&versions, shard_id)
            .await
            .expect("audit succeeds");
        assert!(report.since.is_some());
        assert!(report.missing.is_empty(), "{report:?}");

        let mut deleted = BTreeSet::new();
        for (key, partial) in shard_keys(&client, shard_id).await {
            if let PartialBlobKey::Batch(..) = partial {
                client.blob.delete(&key).await.expect("deletable");
                deleted.insert(key);
            }
        }
        let report = audit_blobs(&versions, shard_id)
            .await
            .expect("audit succeeds");
        assert!(!report.missing.is_empty(), "{report:?}");
        for missing in &report.missing {
            assert!(deleted.contains(missing), "{missing:?}");
        }
    }

    #[mz_persist_proc::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn audits_report_deleted_head_rollup(dyncfgs: ConfigUpdates) {
        let (client, shard_id) = shard_with_parts(&dyncfgs).await;
        let mut deleted = BTreeSet::new();
        for (key, partial) in shard_keys(&client, shard_id).await {
            if let PartialBlobKey::Rollup(..) = partial {
                client.blob.delete(&key).await.expect("deletable");
                deleted.insert(key);
            }
        }

        let report = audit_blobs(&state_versions(&client), shard_id)
            .await
            .expect("audit succeeds");
        assert_eq!(report.missing.len(), 1, "{report:?}");
        assert!(deleted.contains(&report.missing[0]));
        assert!(
            audit_frontiers(&state_versions(&client), shard_id)
                .await
                .is_err()
        );
    }

    #[mz_persist_proc::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn audit_frontiers_reports_reader_sinces(dyncfgs: ConfigUpdates) {
        let client = new_test_client(&dyncfgs).await;
        let shard_id = ShardId::new();
        let (mut write, read) = client
            .expect_open::<String, String, u64, i64>(shard_id)
            .await;
        write
            .expect_compare_and_append(&[(("a".into(), "1".into()), 0, 1)], 0, 3)
            .await;
        let mut critical = client
            .open_critical_since::<String, String, u64, i64>(
                shard_id,
                PersistClient::CONTROLLER_CRITICAL_SINCE,
                Opaque::encode(&0i64),
                Diagnostics::for_tests(),
            )
            .await
            .expect("codec match");
        critical
            .compare_and_downgrade_since(
                &Opaque::encode(&0i64),
                (&Opaque::encode(&0i64), &Antichain::from_elem(2)),
            )
            .await
            .expect("opaque matches");

        let report = audit_frontiers(&state_versions(&client), shard_id)
            .await
            .expect("audit succeeds");
        let report = report.expect("initialized shard");
        assert_eq!(report.upper, vec![3]);
        assert_eq!(report.updates, 1);
        // The leased reader still holds the shard since at zero.
        assert_eq!(report.since, vec![2]);
        drop(read);
    }

    #[mz_persist_proc::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: returning ready events from epoll_wait is not yet implemented
    async fn audits_report_uninitialized_shard(dyncfgs: ConfigUpdates) {
        let client = new_test_client(&dyncfgs).await;
        let versions = state_versions(&client);
        let shard_id = ShardId::new();
        assert!(
            audit_blobs(&versions, shard_id)
                .await
                .unwrap()
                .since
                .is_none()
        );
        assert!(
            audit_frontiers(&versions, shard_id)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[mz_ore::test]
    fn arrow_type_schema_data_type() {
        let schema = ArrowTypeSchema::<K>::new(DataType::Utf8);
        let data_type = mz_persist_types::columnar::data_type::<K>(&schema).unwrap();
        assert_eq!(data_type, DataType::Utf8);
    }
}
