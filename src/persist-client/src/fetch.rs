// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Fetching batches of data from persist's backing store

use std::fmt::{self, Debug};
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::anyhow;
use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array};
use arrow::compute::FilterBuilder;
use differential_dataflow::difference::Monoid;
use differential_dataflow::lattice::Lattice;
use differential_dataflow::trace::Description;
use itertools::EitherOrBoth;
use mz_dyncfg::{Config, ConfigSet, ConfigValHandle, ParameterScope};
use mz_ore::bytes::SegmentedBytes;
use mz_ore::cast::CastFrom;
use mz_ore::halt;
use mz_ore::metrics::IntCounter;
use mz_ore::process::halt_with_code;
use mz_ore::{soft_assert_or_log, soft_panic_no_log, soft_panic_or_log};
use mz_persist::indexed::columnar::arrow::{realloc_any, realloc_array};
use mz_persist::indexed::columnar::parquet::BlobTraceBatchPartReader;
use mz_persist::indexed::columnar::{ColumnarRecords, ColumnarRecordsStructuredExt};
use mz_persist::indexed::encoding::{BlobTraceBatchPart, BlobTraceUpdates};
use mz_persist::location::{Blob, SeqNo};
use mz_persist::metrics::ColumnarMetrics;
use mz_persist_types::arrow::ArrayOrd;
use mz_persist_types::columnar::{ColumnDecoder, Schema, data_type};
use mz_persist_types::part::Codec64Mut;
use mz_persist_types::schema::backward_compatible;
use mz_persist_types::stats::PartStats;
use mz_persist_types::{Codec, Codec64};
use mz_proto::RustType;
use serde::{Deserialize, Serialize};
use timely::PartialOrder;
use timely::progress::frontier::AntichainRef;
use timely::progress::{Antichain, Timestamp};
use tracing::{Instrument, debug, debug_span, trace_span};

use crate::ShardId;
use crate::cfg::PersistConfig;
use crate::error::InvalidUsage;
use crate::internal::apply::Applier;
use crate::internal::encoding::{LazyInlineBatchPart, LazyPartStats, LazyProto, Schemas};
use crate::internal::machine::retry_external;
use crate::internal::metrics::{Metrics, MetricsPermits, ReadMetrics, ShardMetrics};
use crate::internal::paths::BlobKey;
use crate::internal::state::{
    BatchPart, HollowBatchPart, ProtoHollowBatchPart, ProtoInlineBatchPart,
};
use crate::read::{LeasedReaderId, READER_LEASE_EXPIRED_EXIT_CODE};
use crate::schema::{PartMigration, SchemaCache};

pub(crate) const FETCH_SEMAPHORE_COST_ADJUSTMENT: Config<f64> = Config::new(
    "persist_fetch_semaphore_cost_adjustment",
    // We use `encoded_size_bytes` as the number of permits, but the parsed size
    // is larger than the encoded one, so adjust it. This default value is from
    // eyeballing graphs in experiments that were run on tpch loadgen data.
    1.2,
    "\
    An adjustment multiplied by encoded_size_bytes to approximate an upper \
    bound on the size in lgalloc, which includes the decoded version.",
    ParameterScope::Environment,
);

pub(crate) const FETCH_SEMAPHORE_PERMIT_ADJUSTMENT: Config<f64> = Config::new(
    "persist_fetch_semaphore_permit_adjustment",
    1.0,
    "\
    A limit on the number of outstanding persist bytes being fetched and \
    parsed, expressed as a multiplier of the process's memory limit. This data \
    all spills to lgalloc, so values > 1.0 are safe. Only applied to cc \
    replicas.",
    ParameterScope::Environment,
);

pub(crate) const PART_DECODE_FORMAT: Config<&'static str> = Config::new(
    "persist_part_decode_format",
    PartDecodeFormat::default().as_str(),
    "\
    Format we'll use to decode a Persist Part, either 'row', \
    'row_with_validate', or 'arrow' (Materialize).",
    ParameterScope::Environment,
);

pub(crate) const PART_DECODE_BATCH_ROWS: Config<Option<usize>> = Config::new(
    "persist_part_decode_batch_rows",
    Some(16384),
    "\
    Maximum number of rows of a fetched blob part that a reader decodes at \
    once. Unset decodes the whole part at once.",
    ParameterScope::Environment,
);

pub(crate) const OPTIMIZE_IGNORED_DATA_FETCH: Config<bool> = Config::new(
    "persist_optimize_ignored_data_fetch",
    true,
    "CYA to allow opt-out of a performance optimization to skip fetching ignored data",
    ParameterScope::Environment,
);

pub(crate) const VALIDATE_PART_BOUNDS_ON_READ: Config<bool> = Config::new(
    "persist_validate_part_bounds_on_read",
    false,
    "Validate the part lower <= the batch lower and the part upper <= batch upper,\
    for the batch containing that part",
    ParameterScope::Environment,
);

/// Whether the consolidator (compaction and consolidating iteration) decodes
/// hollow parts of structured-order runs in batches of
/// [`PART_DECODE_BATCH_ROWS`] rows.
pub(crate) const CONSOLIDATOR_DECODE_BATCHED: Config<bool> = Config::new(
    "persist_consolidator_decode_batched",
    true,
    "\
    Whether the consolidator decodes parts of structured-order runs in \
    batches of persist_part_decode_batch_rows rows instead of whole.",
    ParameterScope::Environment,
);

#[derive(Debug, Clone)]
pub(crate) struct FetchConfig {
    pub(crate) validate_bounds_on_read: bool,
    /// See [`PART_DECODE_BATCH_ROWS`]. Consulted by readers that decode
    /// through [`FetchedPart`], and by the consolidator when
    /// [`FetchConfig::consolidator_decode_batched`] is set.
    pub(crate) part_decode_batch_rows: Option<usize>,
    /// See [`CONSOLIDATOR_DECODE_BATCHED`].
    pub(crate) consolidator_decode_batched: bool,
}

impl FetchConfig {
    pub fn from_persist_config(cfg: &PersistConfig) -> Self {
        Self {
            validate_bounds_on_read: VALIDATE_PART_BOUNDS_ON_READ.get(cfg),
            part_decode_batch_rows: PART_DECODE_BATCH_ROWS.get(cfg),
            consolidator_decode_batched: CONSOLIDATOR_DECODE_BATCHED.get(cfg),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct BatchFetcherConfig {
    pub(crate) part_decode_format: ConfigValHandle<String>,
    pub(crate) validate_bounds_on_read: ConfigValHandle<bool>,
    pub(crate) part_decode_batch_rows: ConfigValHandle<Option<usize>>,
    pub(crate) consolidator_decode_batched: ConfigValHandle<bool>,
}

impl BatchFetcherConfig {
    pub fn new(value: &PersistConfig) -> Self {
        Self {
            part_decode_format: PART_DECODE_FORMAT.handle(value),
            validate_bounds_on_read: VALIDATE_PART_BOUNDS_ON_READ.handle(value),
            part_decode_batch_rows: PART_DECODE_BATCH_ROWS.handle(value),
            consolidator_decode_batched: CONSOLIDATOR_DECODE_BATCHED.handle(value),
        }
    }

    pub fn part_decode_format(&self) -> PartDecodeFormat {
        PartDecodeFormat::from_str(self.part_decode_format.get().as_str())
    }

    /// The [`FetchConfig`] with values read at call time.
    pub fn fetch_config(&self) -> FetchConfig {
        FetchConfig {
            validate_bounds_on_read: self.validate_bounds_on_read.get(),
            part_decode_batch_rows: self.part_decode_batch_rows.get(),
            consolidator_decode_batched: self.consolidator_decode_batched.get(),
        }
    }
}

/// Capable of fetching [`LeasedBatchPart`] while not holding any capabilities.
#[derive(Debug)]
pub struct BatchFetcher<K, V, T, D>
where
    T: Timestamp + Lattice + Codec64,
    // These are only here so we can use them in the auto-expiring `Drop` impl.
    K: Debug + Codec,
    V: Debug + Codec,
    D: Monoid + Codec64 + Send + Sync,
{
    pub(crate) cfg: BatchFetcherConfig,
    pub(crate) blob: Arc<dyn Blob>,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) shard_metrics: Arc<ShardMetrics>,
    pub(crate) shard_id: ShardId,
    pub(crate) read_schemas: Schemas<K, V>,
    pub(crate) schema_cache: SchemaCache<K, V, T, D>,
    pub(crate) is_transient: bool,

    // Ensures that `BatchFetcher` is of the same type as the `ReadHandle` it's
    // derived from.
    pub(crate) _phantom: PhantomData<fn() -> (K, V, T, D)>,
}

// Hand-written (rather than derived) so cloning does not require `K: Clone`
// etc.: every field is an `Arc` or independently `Clone`. The `schema_cache`
// clone shares the schema-lookup maps and applier, so clones reuse cached
// schema fetches and only duplicate a small per-clone migration memo. Used to
// run several `fetch_leased_part` calls concurrently, each on its own clone.
impl<K, V, T, D> Clone for BatchFetcher<K, V, T, D>
where
    T: Timestamp + Lattice + Codec64,
    K: Debug + Codec,
    V: Debug + Codec,
    D: Monoid + Codec64 + Send + Sync,
{
    fn clone(&self) -> Self {
        Self {
            cfg: self.cfg.clone(),
            blob: Arc::clone(&self.blob),
            metrics: Arc::clone(&self.metrics),
            shard_metrics: Arc::clone(&self.shard_metrics),
            shard_id: self.shard_id.clone(),
            read_schemas: self.read_schemas.clone(),
            schema_cache: self.schema_cache.clone(),
            is_transient: self.is_transient,
            _phantom: PhantomData,
        }
    }
}

impl<K, V, T, D> BatchFetcher<K, V, T, D>
where
    K: Debug + Codec,
    V: Debug + Codec,
    T: Timestamp + Lattice + Codec64 + Sync,
    D: Monoid + Codec64 + Send + Sync,
{
    /// Trade in an exchange-able [LeasedBatchPart] for the data it represents.
    ///
    /// Note to check the `LeasedBatchPart` documentation for how to handle the
    /// returned value.
    pub async fn fetch_leased_part(
        &mut self,
        part: ExchangeableBatchPart<T>,
    ) -> Result<Result<FetchedBlob<K, V, T, D>, BlobKey>, InvalidUsage<T>> {
        let ExchangeableBatchPart {
            shard_id,
            encoded_size_bytes: _,
            desc,
            filter,
            filter_pushdown_audit,
            part,
            reader_id: _,
        } = part;
        let part: BatchPart<T> = part.decode_to().expect("valid part");
        if shard_id != self.shard_id {
            return Err(InvalidUsage::BatchNotFromThisShard {
                batch_shard: shard_id,
                handle_shard: self.shard_id.clone(),
            });
        }

        let migration =
            PartMigration::new(&part, self.read_schemas.clone(), &mut self.schema_cache)
                .await
                .unwrap_or_else(|read_schemas| {
                    panic!(
                        "could not decode part {:?} with schema: {:?}",
                        part.schema_id(),
                        read_schemas
                    )
                });

        let (buf, fetch_permit) = match &part {
            BatchPart::Hollow(x) => {
                let fetch_permit = self
                    .metrics
                    .semaphore
                    .acquire_fetch_permits(x.encoded_size_bytes)
                    .await;
                let read_metrics = if self.is_transient {
                    &self.metrics.read.unindexed
                } else {
                    &self.metrics.read.batch_fetcher
                };
                let buf = fetch_batch_part_blob(
                    &shard_id,
                    self.blob.as_ref(),
                    &self.metrics,
                    &self.shard_metrics,
                    read_metrics,
                    x,
                )
                .await;
                let buf = match buf {
                    Ok(buf) => buf,
                    Err(key) => return Ok(Err(key)),
                };
                let buf = FetchedBlobBuf::Hollow {
                    buf,
                    part: x.clone(),
                };
                (buf, Some(Arc::new(fetch_permit)))
            }
            BatchPart::Inline {
                updates,
                ts_rewrite,
                ..
            } => {
                let buf = FetchedBlobBuf::Inline {
                    desc: desc.clone(),
                    updates: updates.clone(),
                    ts_rewrite: ts_rewrite.clone(),
                };
                (buf, None)
            }
        };
        let fetched_blob = FetchedBlob {
            metrics: Arc::clone(&self.metrics),
            read_metrics: self.metrics.read.batch_fetcher.clone(),
            buf,
            registered_desc: desc.clone(),
            migration,
            filter: filter.clone(),
            filter_pushdown_audit,
            structured_part_audit: self.cfg.part_decode_format(),
            fetch_permit,
            _phantom: PhantomData,
            fetch_config: self.cfg.fetch_config(),
        };
        Ok(Ok(fetched_blob))
    }

    /// Diagnoses a missing-blob fetch failure for a part leased by the given
    /// reader. See the free function `missing_blob_diagnostics`.
    pub async fn missing_blob_diagnostics(
        &self,
        reader_id: &LeasedReaderId,
    ) -> MissingBlobDiagnosis {
        missing_blob_diagnostics(self.schema_cache.applier(), reader_id.clone()).await
    }
}

/// How long [missing_blob_diagnostics] waits to refresh state.
const MISSING_BLOB_DIAGNOSIS_TIMEOUT: Duration = Duration::from_secs(30);

/// The result of [BatchFetcher::missing_blob_diagnostics].
#[derive(Debug)]
pub enum MissingBlobDiagnosis {
    /// The reader has been expired out of state, so its lease was lost.
    LeaseExpired {
        /// The reader that leased the part.
        reader_id: LeasedReaderId,
    },
    /// The shard was tombstoned, which removes every reader. Not a lost lease.
    ShardTombstoned {
        /// The reader that leased the part.
        reader_id: LeasedReaderId,
    },
    /// The reader is still in state, so its hold did not protect the blob.
    LeasePresent {
        /// The reader that leased the part.
        reader_id: LeasedReaderId,
        /// The reader's lease state, for the error message.
        lease_state: String,
    },
    /// State could not be refreshed in time to tell.
    Unknown {
        /// The reader that leased the part.
        reader_id: LeasedReaderId,
    },
}

/// How a fetch that found its part's blob missing should fail.
#[derive(Debug)]
pub(crate) enum MissingBlobExit {
    /// Halt with [READER_LEASE_EXPIRED_EXIT_CODE].
    LeaseExpired,
    /// Halt: the shard was tombstoned.
    Halt,
    /// Panic: a GC or lease bug, so it reaches Sentry.
    Panic,
}

impl MissingBlobDiagnosis {
    /// Classifies this diagnosis. Counts a lost lease in `expired_live_read`.
    pub(crate) fn exit(&self, expired_live_read: &IntCounter) -> MissingBlobExit {
        match self {
            MissingBlobDiagnosis::LeaseExpired { .. } => {
                expired_live_read.inc();
                MissingBlobExit::LeaseExpired
            }
            MissingBlobDiagnosis::ShardTombstoned { .. } => MissingBlobExit::Halt,
            // `Unknown` means the state refresh timed out, for example because this
            // process is partitioned from consensus. That can also cost the lease,
            // but we can't confirm it here, so it is classed as a bug.
            MissingBlobDiagnosis::LeasePresent { .. } | MissingBlobDiagnosis::Unknown { .. } => {
                MissingBlobExit::Panic
            }
        }
    }
}

impl fmt::Display for MissingBlobDiagnosis {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MissingBlobDiagnosis::LeaseExpired { reader_id } => write!(
                f,
                "reader {reader_id} has been expired out of state; \
                 the process likely failed to heartbeat it within the lease duration \
                 (machine sleep, CPU/memory starvation, or a partition from consensus?)"
            ),
            MissingBlobDiagnosis::ShardTombstoned { reader_id } => write!(
                f,
                "reader {reader_id}: the shard has been tombstoned, which removes every reader"
            ),
            MissingBlobDiagnosis::LeasePresent {
                reader_id,
                lease_state,
            } => write!(
                f,
                "reader {reader_id} is still present in state ({lease_state}); \
                 a missing blob despite a live lease indicates a GC bug"
            ),
            MissingBlobDiagnosis::Unknown { reader_id } => write!(
                f,
                "reader {reader_id}: could not refresh state within {}s to diagnose the lease; \
                 partitioned from consensus?",
                MISSING_BLOB_DIAGNOSIS_TIMEOUT.as_secs()
            ),
        }
    }
}

/// Diagnoses a missing-blob fetch failure: refreshes the shard state and
/// reports whether the reader that leased the part is still present in it.
///
/// A missing blob means garbage collection deleted a blob that the part's
/// lease (a seqno hold in shard state) should have protected. See
/// [MissingBlobDiagnosis] for what each outcome means.
pub(crate) async fn missing_blob_diagnostics<K, V, T, D>(
    applier: &Applier<K, V, T, D>,
    reader_id: LeasedReaderId,
) -> MissingBlobDiagnosis
where
    K: Debug + Codec,
    V: Debug + Codec,
    T: Timestamp + Lattice + Codec64 + Sync,
    D: Monoid + Codec64,
{
    // Refreshing state talks to consensus; this runs on an already-fatal path
    // and a partition from consensus may be the very reason the lease was
    // lost, so don't let the diagnosis block the restart indefinitely.
    let refresh = applier.fetch_and_update_state(None);
    if tokio::time::timeout(MISSING_BLOB_DIAGNOSIS_TIMEOUT, refresh)
        .await
        .is_err()
    {
        return MissingBlobDiagnosis::Unknown { reader_id };
    }
    if applier.is_tombstone() {
        return MissingBlobDiagnosis::ShardTombstoned { reader_id };
    }
    match applier.reader_lease(reader_id.clone()) {
        Some(lease_state) => MissingBlobDiagnosis::LeasePresent {
            reader_id,
            lease_state: format!("{lease_state:?}"),
        },
        None => MissingBlobDiagnosis::LeaseExpired { reader_id },
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum FetchBatchFilter<T> {
    Snapshot {
        as_of: Antichain<T>,
    },
    Listen {
        as_of: Antichain<T>,
        lower: Antichain<T>,
    },
    Compaction {
        since: Antichain<T>,
    },
}

impl<T: Timestamp + Lattice> FetchBatchFilter<T> {
    pub(crate) fn filter_ts(&self, t: &mut T) -> bool {
        match self {
            FetchBatchFilter::Snapshot { as_of } => {
                // This time is covered by a listen
                if as_of.less_than(t) {
                    return false;
                }
                t.advance_by(as_of.borrow());
                true
            }
            FetchBatchFilter::Listen { as_of, lower } => {
                // This time is covered by a snapshot
                if !as_of.less_than(t) {
                    return false;
                }

                // Because of compaction, the next batch we get might also
                // contain updates we've already emitted. For example, we
                // emitted `[1, 2)` and then compaction combined that batch with
                // a `[2, 3)` batch into a new `[1, 3)` batch. If this happens,
                // we just need to filter out anything < the frontier. This
                // frontier was the upper of the last batch (and thus exclusive)
                // so for the == case, we still emit.
                if !lower.less_equal(t) {
                    return false;
                }
                true
            }
            FetchBatchFilter::Compaction { since } => {
                t.advance_by(since.borrow());
                true
            }
        }
    }
}

/// Trade in an exchange-able [LeasedBatchPart] for the data it represents.
///
/// Note to check the `LeasedBatchPart` documentation for how to handle the
/// returned value.
pub(crate) async fn fetch_leased_part<K, V, T, D>(
    cfg: &PersistConfig,
    part: &LeasedBatchPart<T>,
    blob: &dyn Blob,
    metrics: Arc<Metrics>,
    read_metrics: &ReadMetrics,
    shard_metrics: &ShardMetrics,
    reader_id: &LeasedReaderId,
    read_schemas: Schemas<K, V>,
    schema_cache: &mut SchemaCache<K, V, T, D>,
) -> FetchedPart<K, V, T, D>
where
    K: Debug + Codec,
    V: Debug + Codec,
    T: Timestamp + Lattice + Codec64 + Sync,
    D: Monoid + Codec64 + Send + Sync,
{
    let fetch_config = FetchConfig::from_persist_config(cfg);
    let fetched = match &part.part {
        BatchPart::Hollow(x) => fetch_batch_part_blob(
            &part.shard_id,
            blob,
            &metrics,
            shard_metrics,
            read_metrics,
            x,
        )
        .await
        .map(|buf| {
            PartSource::from_hollow_blob(
                &fetch_config,
                &metrics,
                read_metrics,
                part.desc.clone(),
                x,
                &buf,
            )
        }),
        BatchPart::Inline {
            updates,
            ts_rewrite,
            ..
        } => Ok(PartSource::Whole(EncodedPart::from_inline(
            &fetch_config,
            &metrics,
            read_metrics.clone(),
            part.desc.clone(),
            updates,
            ts_rewrite.as_ref(),
        ))),
    };
    let source = match fetched {
        Ok(x) => x,
        Err(blob_key) => {
            // Ideally, readers should never encounter a missing blob. They place a seqno
            // hold as they consume their snapshot/listen, preventing any blobs they need
            // from being deleted by garbage collection, and all blob implementations are
            // linearizable so there should be no possibility of stale reads.
            //
            // So a missing blob means a lost lease or a bug. Callers have no error channel, so exit.
            let diagnosis =
                missing_blob_diagnostics(schema_cache.applier(), reader_id.clone()).await;
            let message = format_args!("could not fetch batch part {blob_key}: {diagnosis}");
            match diagnosis.exit(&metrics.lease.expired_live_read) {
                MissingBlobExit::LeaseExpired => {
                    halt_with_code(READER_LEASE_EXPIRED_EXIT_CODE, message)
                }
                MissingBlobExit::Halt => halt!("{message}"),
                MissingBlobExit::Panic => panic!("{message}"),
            }
        }
    };
    let part_cfg = BatchFetcherConfig::new(cfg);
    let migration = PartMigration::new(&part.part, read_schemas, schema_cache)
        .await
        .unwrap_or_else(|read_schemas| {
            panic!(
                "could not decode part {:?} with schema: {:?}",
                part.part.schema_id(),
                read_schemas
            )
        });
    FetchedPart::new(
        metrics,
        source,
        migration,
        part.filter.clone(),
        part.filter_pushdown_audit,
        part_cfg.part_decode_format(),
        part.part.stats(),
    )
}

pub(crate) async fn fetch_batch_part_blob<T>(
    shard_id: &ShardId,
    blob: &dyn Blob,
    metrics: &Metrics,
    shard_metrics: &ShardMetrics,
    read_metrics: &ReadMetrics,
    part: &HollowBatchPart<T>,
) -> Result<SegmentedBytes, BlobKey> {
    let now = Instant::now();
    let get_span = debug_span!("fetch_batch::get");
    let blob_key = part.key.complete(shard_id);
    let value = retry_external(&metrics.retries.external.fetch_batch_get, || async {
        shard_metrics.blob_gets.inc();
        // Name the blob in the error. A GET stuck retrying forever surfaces only in the retry log
        // (see `retry_external`), which prints the error, so without this the log cannot say which
        // blob, and thus which shard, is wedged.
        blob.get(&blob_key)
            .await
            .map_err(|err| err.context(format!("blob {blob_key}")))
    })
    .instrument(get_span.clone())
    .await
    .ok_or(blob_key)?;

    drop(get_span);

    read_metrics.part_count.inc();
    read_metrics.part_bytes.inc_by(u64::cast_from(value.len()));
    read_metrics.seconds.inc_by(now.elapsed().as_secs_f64());

    Ok(value)
}

pub(crate) fn decode_batch_part_blob<T>(
    cfg: &FetchConfig,
    metrics: &Metrics,
    read_metrics: &ReadMetrics,
    registered_desc: Description<T>,
    part: &HollowBatchPart<T>,
    buf: &SegmentedBytes,
) -> EncodedPart<T>
where
    T: Timestamp + Lattice + Codec64,
{
    trace_span!("fetch_batch::decode").in_scope(|| {
        let parsed = metrics
            .codecs
            .batch
            .decode(|| BlobTraceBatchPart::decode(buf, &metrics.columnar))
            .map_err(|err| anyhow!("couldn't decode batch at key {}: {}", part.key, err))
            // We received a State that we couldn't decode. This could happen if
            // persist messes up backward/forward compatibility, if the durable
            // data was corrupted, or if operations messes up deployment. In any
            // case, fail loudly.
            .expect("internal error: invalid encoded state");
        read_metrics
            .part_goodbytes
            .inc_by(u64::cast_from(parsed.updates.goodbytes()));
        EncodedPart::from_hollow(cfg, read_metrics.clone(), registered_desc, part, parsed)
    })
}

pub(crate) async fn fetch_batch_part<T>(
    cfg: &FetchConfig,
    shard_id: &ShardId,
    blob: &dyn Blob,
    metrics: &Metrics,
    shard_metrics: &ShardMetrics,
    read_metrics: &ReadMetrics,
    registered_desc: &Description<T>,
    part: &HollowBatchPart<T>,
) -> Result<EncodedPart<T>, BlobKey>
where
    T: Timestamp + Lattice + Codec64,
{
    let buf =
        fetch_batch_part_blob(shard_id, blob, metrics, shard_metrics, read_metrics, part).await?;
    let part = decode_batch_part_blob(
        cfg,
        metrics,
        read_metrics,
        registered_desc.clone(),
        part,
        &buf,
    );
    Ok(part)
}

/// This represents the lease of a seqno. It's generally paired with some external state,
/// like a hollow part: holding this lease indicates that we may still want to fetch that part,
/// and should hold back GC to keep it around.
///
/// Generally the state and lease are bundled together, as in [LeasedBatchPart]... but sometimes
/// it's necessary to handle them separately, so this struct is exposed as well. Handle with care.
#[derive(Clone, Debug)]
pub struct Lease(Arc<SeqNo>);

impl Lease {
    /// Creates a new [Lease] that holds the given [SeqNo].
    pub fn new(seqno: SeqNo) -> Self {
        Self(Arc::new(seqno))
    }

    /// Returns the inner [SeqNo] of this [Lease].
    pub fn seqno(&self) -> SeqNo {
        *self.0
    }

    /// Returns the number of live copies of this lease, including this one.
    pub fn count(&self) -> usize {
        Arc::strong_count(&self.0)
    }
}

/// A token representing one fetch-able batch part.
///
/// It is tradeable via `crate::fetch::fetch_batch` for the resulting data
/// stored in the part.
///
/// # Exchange
///
/// You can exchange `LeasedBatchPart`:
/// - If `leased_seqno.is_none()`
/// - By converting it to [`ExchangeableBatchPart`] through
///   `Self::into_exchangeable_part`. [`ExchangeableBatchPart`] is exchangeable,
///   including over the network.
///
/// n.b. `Self::into_exchangeable_part` is known to be equivalent to
/// `SerdeLeasedBatchPart::from(self)`, but we want the additional warning message to
/// be visible and sufficiently scary.
///
/// # Panics
/// `LeasedBatchPart` panics when dropped unless a very strict set of invariants are
/// held:
///
/// `LeasedBatchPart` may only be dropped if it:
/// - Does not have a leased `SeqNo (i.e. `self.leased_seqno.is_none()`)
///
/// In any other circumstance, dropping `LeasedBatchPart` panics.
#[derive(Debug)]
pub struct LeasedBatchPart<T> {
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) shard_id: ShardId,
    pub(crate) filter: FetchBatchFilter<T>,
    pub(crate) desc: Description<T>,
    pub(crate) part: BatchPart<T>,
    /// The lease that prevents this part from being GCed. Code should ensure that this lease
    /// lives as long as the part is needed.
    pub(crate) lease: Lease,
    /// The id of the reader that leased this part, for diagnostics: if the
    /// blob backing the part goes missing, knowing whether this reader is
    /// still present in state distinguishes a lost lease from a GC bug.
    pub(crate) reader_id: LeasedReaderId,
    pub(crate) filter_pushdown_audit: bool,
    /// Whether the containing batch has a run that may hold updates outside
    /// the registered desc (see `RunMeta::bounds_truncated`). A fetch filters
    /// those updates out, but write-time part statistics count them, so
    /// optimizations that substitute statistics for a fetch must not fire.
    pub(crate) bounds_truncated: bool,
}

impl<T> LeasedBatchPart<T>
where
    T: Timestamp + Codec64,
{
    /// Takes `self` into a [`ExchangeableBatchPart`], which allows `self` to be
    /// exchanged (potentially across the network).
    ///
    /// !!!WARNING!!!
    ///
    /// This method also returns the [Lease] associated with the given part, since
    /// that can't travel across process boundaries. The caller is responsible for
    /// ensuring that the lease is held for as long as the batch part may be in use:
    /// dropping it too early may cause a fetch to fail.
    pub(crate) fn into_exchangeable_part(self) -> (ExchangeableBatchPart<T>, Lease) {
        // If `x` has a lease, we've effectively transferred it to `r`.
        let lease = self.lease.clone();
        let part = ExchangeableBatchPart {
            shard_id: self.shard_id,
            encoded_size_bytes: self.part.encoded_size_bytes(),
            desc: self.desc.clone(),
            filter: self.filter.clone(),
            part: LazyProto::from(&self.part.into_proto()),
            reader_id: self.reader_id.clone(),
            filter_pushdown_audit: self.filter_pushdown_audit,
        };
        (part, lease)
    }

    /// The encoded size of this part in bytes
    pub fn encoded_size_bytes(&self) -> usize {
        self.part.encoded_size_bytes()
    }

    /// The filter has indicated we don't need this part, we can verify the
    /// ongoing end-to-end correctness of corner cases via "audit". This means
    /// we fetch the part like normal and if the MFP keeps anything from it,
    /// then something has gone horribly wrong.
    pub fn request_filter_pushdown_audit(&mut self) {
        self.filter_pushdown_audit = true;
    }

    /// Returns the pushdown stats for this part.
    ///
    /// Stats written by a newer version may not decode; those return `None`,
    /// the same as a part that carries no stats.
    pub fn stats(&self) -> Option<PartStats> {
        self.part.stats().and_then(|x| x.try_decode().ok())
    }

    /// Apply any relevant projection pushdown optimizations, assuming that the data in the part
    /// is equivalent to the provided key and value.
    pub fn maybe_optimize(&mut self, cfg: &ConfigSet, key: ArrayRef, val: ArrayRef) {
        assert_eq!(key.len(), 1, "expect a single-row key array");
        assert_eq!(val.len(), 1, "expect a single-row val array");
        let as_of = match &self.filter {
            FetchBatchFilter::Snapshot { as_of } => as_of,
            FetchBatchFilter::Listen { .. } | FetchBatchFilter::Compaction { .. } => return,
        };
        if !OPTIMIZE_IGNORED_DATA_FETCH.get(cfg) {
            return;
        }
        // A truncated batch's parts may physically hold updates outside the
        // registered desc. A fetch filters those out, but the write-time
        // diffs_sum counts them, so substituting it would fabricate data.
        if self.bounds_truncated {
            return;
        }
        let (diffs_sum, _stats) = match &self.part {
            BatchPart::Hollow(x) => (x.diffs_sum, x.stats.as_ref()),
            BatchPart::Inline { .. } => return,
        };
        debug!(
            "try_optimize_ignored_data_fetch diffs_sum={:?} as_of={:?} lower={:?} upper={:?}",
            // This is only used for debugging, so hack to assume that D is i64.
            diffs_sum.map(i64::decode),
            as_of.elements(),
            self.desc.lower().elements(),
            self.desc.upper().elements()
        );
        let as_of = match &as_of.elements() {
            &[as_of] => as_of,
            _ => return,
        };
        // NOTE: `diffs_sum` sums every row physically in the blob, while
        // reads truncate rows outside the registered desc. Substituting it is
        // sound only while no writer registers a batch with tighter bounds
        // than the blob holds (none does today, and rewritten batches prove
        // it), which nothing here can re-check without fetching the blob.
        let eligible = self.desc.upper().less_equal(as_of) && self.desc.since().less_equal(as_of);
        if !eligible {
            return;
        }
        let Some(diffs_sum) = diffs_sum else {
            return;
        };

        debug!(
            "try_optimize_ignored_data_fetch faked {:?} diffs at ts {:?} skipping fetch of {} bytes",
            // This is only used for debugging, so hack to assume that D is i64.
            i64::decode(diffs_sum),
            as_of,
            self.part.encoded_size_bytes(),
        );
        self.metrics.pushdown.parts_faked_count.inc();
        self.metrics
            .pushdown
            .parts_faked_bytes
            .inc_by(u64::cast_from(self.part.encoded_size_bytes()));
        let timestamps = {
            let mut col = Codec64Mut::with_capacity(1);
            col.push(as_of);
            col.finish()
        };
        let diffs = {
            let mut col = Codec64Mut::with_capacity(1);
            col.push_raw(diffs_sum);
            col.finish()
        };
        let updates = BlobTraceUpdates::Structured {
            key_values: ColumnarRecordsStructuredExt { key, val },
            timestamps,
            diffs,
        };
        let faked_data = LazyInlineBatchPart::from(&ProtoInlineBatchPart {
            desc: Some(self.desc.into_proto()),
            index: 0,
            updates: Some(updates.into_proto()),
        });
        self.part = BatchPart::Inline {
            updates: faked_data,
            ts_rewrite: None,
            schema_id: None,
            deprecated_schema_id: None,
        };
    }
}

impl<T> Drop for LeasedBatchPart<T> {
    /// For details, see [`LeasedBatchPart`].
    fn drop(&mut self) {
        self.metrics.lease.dropped_part.inc()
    }
}

/// A [Blob] object that has been fetched, but not at all decoded.
///
/// In contrast to [FetchedPart], this representation hasn't yet done parquet
/// decoding.
#[derive(Debug)]
pub struct FetchedBlob<K: Codec, V: Codec, T, D> {
    metrics: Arc<Metrics>,
    read_metrics: ReadMetrics,
    buf: FetchedBlobBuf<T>,
    registered_desc: Description<T>,
    migration: PartMigration<K, V>,
    filter: FetchBatchFilter<T>,
    filter_pushdown_audit: bool,
    structured_part_audit: PartDecodeFormat,
    fetch_permit: Option<Arc<MetricsPermits>>,
    fetch_config: FetchConfig,
    _phantom: PhantomData<fn() -> D>,
}

#[derive(Debug, Clone)]
enum FetchedBlobBuf<T> {
    Hollow {
        buf: SegmentedBytes,
        part: HollowBatchPart<T>,
    },
    Inline {
        desc: Description<T>,
        updates: LazyInlineBatchPart,
        ts_rewrite: Option<Antichain<T>>,
    },
}

impl<K: Codec, V: Codec, T: Clone, D> Clone for FetchedBlob<K, V, T, D> {
    fn clone(&self) -> Self {
        Self {
            metrics: Arc::clone(&self.metrics),
            read_metrics: self.read_metrics.clone(),
            buf: self.buf.clone(),
            registered_desc: self.registered_desc.clone(),
            migration: self.migration.clone(),
            filter: self.filter.clone(),
            filter_pushdown_audit: self.filter_pushdown_audit.clone(),
            fetch_permit: self.fetch_permit.clone(),
            structured_part_audit: self.structured_part_audit.clone(),
            fetch_config: self.fetch_config.clone(),
            _phantom: self._phantom.clone(),
        }
    }
}

/// [FetchedPart] but with an accompanying permit from the fetch mem/disk
/// semaphore.
pub struct ShardSourcePart<K: Codec, V: Codec, T, D> {
    /// The underlying [FetchedPart].
    pub part: FetchedPart<K, V, T, D>,
    fetch_permit: Option<Arc<MetricsPermits>>,
}

impl<K, V, T: Debug, D: Debug> Debug for ShardSourcePart<K, V, T, D>
where
    K: Codec + Debug,
    <K as Codec>::Storage: Debug,
    V: Codec + Debug,
    <V as Codec>::Storage: Debug,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ShardSourcePart { part, fetch_permit } = self;
        f.debug_struct("ShardSourcePart")
            .field("part", part)
            .field("fetch_permit", fetch_permit)
            .finish()
    }
}

impl<K: Codec, V: Codec, T: Timestamp + Lattice + Codec64, D> FetchedBlob<K, V, T, D> {
    /// Partially decodes this blob into a [FetchedPart].
    pub fn parse(&self) -> ShardSourcePart<K, V, T, D> {
        self.parse_internal(&self.fetch_config)
    }

    /// Partially decodes this blob into a [FetchedPart].
    pub(crate) fn parse_internal(&self, cfg: &FetchConfig) -> ShardSourcePart<K, V, T, D> {
        let (part, stats) = match &self.buf {
            FetchedBlobBuf::Hollow { buf, part } => {
                let source = PartSource::from_hollow_blob(
                    cfg,
                    &self.metrics,
                    &self.read_metrics,
                    self.registered_desc.clone(),
                    part,
                    buf,
                );
                (source, part.stats.as_ref())
            }
            FetchedBlobBuf::Inline {
                desc,
                updates,
                ts_rewrite,
            } => {
                let parsed = EncodedPart::from_inline(
                    cfg,
                    &self.metrics,
                    self.read_metrics.clone(),
                    desc.clone(),
                    updates,
                    ts_rewrite.as_ref(),
                );
                (PartSource::Whole(parsed), None)
            }
        };
        let part = FetchedPart::new(
            Arc::clone(&self.metrics),
            part,
            self.migration.clone(),
            self.filter.clone(),
            self.filter_pushdown_audit,
            self.structured_part_audit,
            stats,
        );
        ShardSourcePart {
            part,
            fetch_permit: self.fetch_permit.clone(),
        }
    }

    /// Decodes and returns the pushdown stats for this part, if known.
    ///
    /// Stats written by a newer version may not decode; those return `None`,
    /// the same as a part that carries no stats.
    pub fn stats(&self) -> Option<PartStats> {
        match &self.buf {
            FetchedBlobBuf::Hollow { part, .. } => {
                part.stats.as_ref().and_then(|x| x.try_decode().ok())
            }
            FetchedBlobBuf::Inline { .. } => None,
        }
    }
}

/// A [Blob] object that has been fetched, but not yet fully decoded.
///
/// In contrast to [FetchedBlob], this representation has already done parquet
/// decoding.
#[derive(Debug)]
pub struct FetchedPart<K: Codec, V: Codec, T, D> {
    metrics: Arc<Metrics>,
    ts_filter: FetchBatchFilter<T>,
    // The decoded rows of the whole part, or of the current batch of
    // `batches`. `None` before the first batch and after the last.
    rows: Option<DecodedRows<K, V>>,
    // Batches not yet decoded into `rows`, if the part is decoded in batches.
    batches: Option<EncodedPartBatches<T>>,
    part_decode_format: PartDecodeFormat,
    // Row count of the whole part before normalization.
    part_rows: usize,
    migration: PartMigration<K, V>,
    filter_pushdown_audit: Option<LazyPartStats>,
    peek_stash: Option<((K, V), T, D)>,
    key_storage: Option<K::Storage>,
    val_storage: Option<V::Storage>,

    _phantom: PhantomData<fn() -> D>,
}

/// Decoded rows of a [`FetchedPart`] and the cursor into them.
#[derive(Debug)]
struct DecodedRows<K: Codec, V: Codec> {
    // If migration is Either, then the columnar one will have already been
    // applied here on the structured data only.
    part: EitherOrBoth<
        ColumnarRecords,
        (
            <K::Schema as Schema<K>>::Decoder,
            <V::Schema as Schema<V>>::Decoder,
        ),
    >,
    timestamps: Int64Array,
    diffs: Int64Array,
    cursor: usize,
}

impl<K: Codec, V: Codec, T: Timestamp + Lattice + Codec64, D> FetchedPart<K, V, T, D> {
    pub(crate) fn new(
        metrics: Arc<Metrics>,
        source: PartSource<T>,
        migration: PartMigration<K, V>,
        ts_filter: FetchBatchFilter<T>,
        filter_pushdown_audit: bool,
        part_decode_format: PartDecodeFormat,
        stats: Option<&LazyPartStats>,
    ) -> Self {
        let (updates, batches, part_rows) = match source {
            PartSource::Whole(part) => {
                let part_rows = part.updates().len();
                (Some(part.normalize(&metrics.columnar)), None, part_rows)
            }
            PartSource::Batched(batches) => {
                let part_rows = batches.reader.num_rows();
                (None, Some(batches), part_rows)
            }
        };
        let part_len = u64::cast_from(part_rows);
        match &migration {
            PartMigration::SameSchema { .. } => metrics.schema.migration_count_same.inc(),
            PartMigration::Schemaless { .. } => {
                metrics.schema.migration_count_codec.inc();
                metrics.schema.migration_len_legacy_codec.inc_by(part_len);
            }
            PartMigration::Either { .. } => {
                metrics.schema.migration_count_either.inc();
                match part_decode_format {
                    PartDecodeFormat::Row {
                        validate_structured: false,
                    } => metrics.schema.migration_len_either_codec.inc_by(part_len),
                    PartDecodeFormat::Row {
                        validate_structured: true,
                    } => {
                        metrics.schema.migration_len_either_codec.inc_by(part_len);
                        metrics.schema.migration_len_either_arrow.inc_by(part_len);
                    }
                    PartDecodeFormat::Arrow => {
                        metrics.schema.migration_len_either_arrow.inc_by(part_len)
                    }
                }
            }
        }

        let filter_pushdown_audit = if filter_pushdown_audit {
            stats.cloned()
        } else {
            None
        };

        let mut ret = FetchedPart {
            metrics,
            ts_filter,
            rows: None,
            peek_stash: None,
            batches,
            part_decode_format,
            part_rows,
            migration,
            filter_pushdown_audit,
            key_storage: None,
            val_storage: None,
            _phantom: PhantomData,
        };
        ret.rows = updates.map(|updates| ret.decode_rows(updates));
        ret
    }

    /// Replaces the current decoded rows with the next batch, if any.
    ///
    /// Returns false once all batches have been decoded, or if the part was
    /// decoded whole.
    fn next_batch(&mut self) -> bool {
        let Some(batches) = self.batches.as_mut() else {
            return false;
        };
        // Release the current batch before decoding the next, so at most one
        // decoded batch is alive.
        self.rows = None;
        match batches.next_updates(&self.metrics) {
            Some(updates) => {
                self.rows = Some(self.decode_rows(updates));
                true
            }
            None => {
                self.batches = None;
                false
            }
        }
    }

    /// Builds decoders over normalized `updates`.
    fn decode_rows(&self, updates: BlobTraceUpdates) -> DecodedRows<K, V> {
        let metrics = &*self.metrics;
        let migration = &self.migration;
        let downcast_structured = |structured: ColumnarRecordsStructuredExt,
                                   structured_only: bool| {
            let key_size_before = ArrayOrd::new(&structured.key).goodbytes();

            let structured = match migration {
                PartMigration::SameSchema { .. } => structured,
                PartMigration::Schemaless { read } if structured_only => {
                    // We don't know the source schema, but we do know the source datatype; migrate it directly.
                    let start = Instant::now();
                    let read_key = data_type::<K>(&*read.key).ok()?;
                    let read_val = data_type::<V>(&*read.val).ok()?;
                    let key_migration = backward_compatible(structured.key.data_type(), &read_key)?;
                    let val_migration = backward_compatible(structured.val.data_type(), &read_val)?;
                    let key = key_migration.migrate(structured.key);
                    let val = val_migration.migrate(structured.val);
                    metrics
                        .schema
                        .migration_migrate_seconds
                        .inc_by(start.elapsed().as_secs_f64());
                    ColumnarRecordsStructuredExt { key, val }
                }
                PartMigration::Schemaless { .. } => return None,
                PartMigration::Either {
                    write: _,
                    read: _,
                    key_migration,
                    val_migration,
                } => {
                    let start = Instant::now();
                    let key = key_migration.migrate(structured.key);
                    let val = val_migration.migrate(structured.val);
                    metrics
                        .schema
                        .migration_migrate_seconds
                        .inc_by(start.elapsed().as_secs_f64());
                    ColumnarRecordsStructuredExt { key, val }
                }
            };

            let read_schema = migration.codec_read();
            let key = K::Schema::decoder_any(&*read_schema.key, &*structured.key);
            let val = V::Schema::decoder_any(&*read_schema.val, &*structured.val);

            match &key {
                Ok(key_decoder) => {
                    let key_size_after = key_decoder.goodbytes();
                    let key_diff = key_size_before.saturating_sub(key_size_after);
                    metrics
                        .pushdown
                        .parts_projection_trimmed_bytes
                        .inc_by(u64::cast_from(key_diff));
                }
                Err(e) => {
                    soft_panic_or_log!("failed to create decoder: {e:#?}");
                }
            }

            Some((key.ok()?, val.ok()?))
        };

        let timestamps = updates.timestamps().clone();
        let diffs = updates.diffs().clone();
        let part = match updates {
            // If only one encoding is available, decode via that encoding.
            BlobTraceUpdates::Row(records) => EitherOrBoth::Left(records),
            BlobTraceUpdates::Structured { key_values, .. } => EitherOrBoth::Right(
                // The structured-only data format was added after schema ids were recorded everywhere,
                // so we expect this data to be present.
                downcast_structured(key_values, true).expect("valid schemas for structured data"),
            ),
            // If both are available, respect the specified part decode format.
            BlobTraceUpdates::Both(records, ext) => match self.part_decode_format {
                PartDecodeFormat::Row {
                    validate_structured: false,
                } => EitherOrBoth::Left(records),
                PartDecodeFormat::Row {
                    validate_structured: true,
                } => match downcast_structured(ext, false) {
                    Some(decoders) => EitherOrBoth::Both(records, decoders),
                    None => EitherOrBoth::Left(records),
                },
                PartDecodeFormat::Arrow => match downcast_structured(ext, false) {
                    Some(decoders) => EitherOrBoth::Right(decoders),
                    None => EitherOrBoth::Left(records),
                },
            },
        };

        DecodedRows {
            part,
            timestamps,
            diffs,
            cursor: 0,
        }
    }

    /// Returns Some if this part was only fetched as part of a filter pushdown
    /// audit. See [LeasedBatchPart::request_filter_pushdown_audit].
    ///
    /// If set, the value in the Option is for debugging and should be included
    /// in any error messages.
    pub fn is_filter_pushdown_audit(&self) -> Option<impl std::fmt::Debug + use<K, V, T, D>> {
        self.filter_pushdown_audit.clone()
    }
}

/// A [Blob] object that has been fetched, but has no associated decoding
/// logic.
#[derive(Debug)]
pub(crate) struct EncodedPart<T> {
    part: BlobTraceBatchPart<T>,
    normalization: PartNormalization<T>,
}

/// The updates [`FetchedPart`] reads: a part decoded whole, or one decoded
/// in bounded batches on demand.
///
/// Readers decode hollow parts in batches when
/// [`FetchConfig::part_decode_batch_rows`] is set. Inline parts, and
/// all parts read through [`EncodedPart`] directly (compaction, consolidating
/// iteration, inspect), are decoded whole.
#[derive(Debug)]
pub(crate) enum PartSource<T> {
    Whole(EncodedPart<T>),
    Batched(EncodedPartBatches<T>),
}

impl<T: Timestamp + Lattice + Codec64> PartSource<T> {
    /// Decodes the fetched blob `buf` of the hollow `part`, in batches if
    /// [`FetchConfig::part_decode_batch_rows`] is set.
    pub(crate) fn from_hollow_blob(
        cfg: &FetchConfig,
        metrics: &Metrics,
        read_metrics: &ReadMetrics,
        registered_desc: Description<T>,
        part: &HollowBatchPart<T>,
        buf: &SegmentedBytes,
    ) -> Self {
        match cfg.part_decode_batch_rows {
            None => PartSource::Whole(decode_batch_part_blob(
                cfg,
                metrics,
                read_metrics,
                registered_desc,
                part,
                buf,
            )),
            Some(batch_rows) => PartSource::Batched(EncodedPartBatches::new(
                cfg,
                batch_rows,
                metrics,
                read_metrics.clone(),
                registered_desc,
                part,
                buf.clone(),
            )),
        }
    }
}

/// The normalization of a fetched part's updates to its registered
/// description: truncation to the registered bounds and `ts_rewrite`.
#[derive(Debug)]
struct PartNormalization<T> {
    metrics: ReadMetrics,
    registered_desc: Description<T>,
    needs_truncation: bool,
    ts_rewrite: Option<Antichain<T>>,
}

/// A hollow part decoded into normalized updates in batches of at most
/// `batch_rows` rows.
///
/// Holds the encoded bytes until the last batch is decoded.
#[derive(Debug)]
pub(crate) struct EncodedPartBatches<T> {
    reader: BlobTraceBatchPartReader<T>,
    /// The number of rows that are not decoded yet.
    remaining_rows: usize,
    normalization: PartNormalization<T>,
}

impl<T: Timestamp + Lattice + Codec64> EncodedPartBatches<T> {
    pub(crate) fn new(
        cfg: &FetchConfig,
        batch_rows: usize,
        metrics: &Metrics,
        read_metrics: ReadMetrics,
        registered_desc: Description<T>,
        part: &HollowBatchPart<T>,
        buf: SegmentedBytes,
    ) -> Self {
        let reader = metrics
            .codecs
            .batch
            .decode(|| BlobTraceBatchPartReader::new(buf, batch_rows))
            .map_err(|err| anyhow!("couldn't decode batch at key {}: {}", part.key, err))
            // Same as `decode_batch_part_blob`: undecodable durable data is
            // not recoverable.
            .expect("internal error: invalid encoded state");
        let normalization = PartNormalization::new(
            cfg,
            read_metrics,
            registered_desc,
            &part.key.0,
            part.ts_rewrite.as_ref(),
            reader.desc(),
        );
        EncodedPartBatches {
            remaining_rows: reader.num_rows(),
            reader,
            normalization,
        }
    }

    /// Whether every row has been decoded, so that [`Self::next_updates`] returns `None`.
    pub(crate) fn is_exhausted(&self) -> bool {
        self.remaining_rows == 0
    }

    /// Decodes and normalizes the next batch, or returns `None` once all rows
    /// have been returned.
    pub(crate) fn next_updates(&mut self, metrics: &Metrics) -> Option<BlobTraceUpdates> {
        let start = Instant::now();
        let updates = self
            .reader
            .next_updates(&metrics.columnar)?
            .expect("internal error: invalid encoded state");
        self.remaining_rows -= updates.len();
        // Counts parts, not batches, so only the open in `new` increments
        // `decode_count`.
        metrics
            .codecs
            .batch
            .decode_seconds
            .inc_by(start.elapsed().as_secs_f64());
        self.normalization
            .metrics
            .part_goodbytes
            .inc_by(u64::cast_from(updates.goodbytes()));
        Some(self.normalization.normalize(&updates, &metrics.columnar))
    }
}

impl<K, V, T, D> FetchedPart<K, V, T, D>
where
    K: Debug + Codec,
    V: Debug + Codec,
    T: Timestamp + Lattice + Codec64,
    D: Monoid + Codec64 + Send + Sync,
{
    /// [Self::next] but optionally providing a `K` and `V` for alloc reuse.
    ///
    /// When `result_override` is specified, return it instead of decoding data.
    /// This is used when we know the decoded result will be ignored.
    pub fn next_with_storage(
        &mut self,
        key: &mut Option<K>,
        val: &mut Option<V>,
    ) -> Option<((K, V), T, D)> {
        let mut consolidated = self.peek_stash.take();
        loop {
            // Fetch and decode the next tuple in the sequence. (Or break if there is none.)
            let row = match &mut self.rows {
                Some(rows) if rows.cursor < rows.timestamps.len() => {
                    let idx = rows.cursor;
                    rows.cursor += 1;
                    Some((idx, rows.timestamps.values()[idx], rows.diffs.values()[idx]))
                }
                _ => None,
            };
            let next = if let Some((next_idx, t, d)) = row {
                // These `to_le_bytes` calls were previously encapsulated by `ColumnarRecords`.
                // TODO(structured): re-encapsulate these once we've finished the structured migration.
                let mut t = T::decode(t.to_le_bytes());
                if !self.ts_filter.filter_ts(&mut t) {
                    continue;
                }
                let d = D::decode(d.to_le_bytes());
                if d.is_zero() {
                    continue;
                }
                let kv = self.decode_kv(next_idx, key, val);
                (kv, t, d)
            } else if self.next_batch() {
                // `consolidated` and `peek_stash` are owned, so consolidation
                // continues across the batch boundary.
                continue;
            } else {
                break;
            };

            // Attempt to consolidate in the next tuple, stashing it if that's not possible.
            if let Some((kv, t, d)) = &mut consolidated {
                let (kv_next, t_next, d_next) = &next;
                if kv == kv_next && t == t_next {
                    d.plus_equals(d_next);
                    if d.is_zero() {
                        consolidated = None;
                    }
                } else {
                    self.peek_stash = Some(next);
                    break;
                }
            } else {
                consolidated = Some(next);
            }
        }

        let (kv, t, d) = consolidated?;

        Some((kv, t, d))
    }

    fn decode_kv(&mut self, index: usize, key: &mut Option<K>, val: &mut Option<V>) -> (K, V) {
        let decoded = self
            .rows
            .as_ref()
            .expect("decoded rows present while the cursor is in bounds")
            .part
            .as_ref()
            .map_left(|codec| {
                let ((ck, cv), _, _) = codec.get(index).expect("valid index");
                let (k, v) = Self::decode_codec(
                    &*self.metrics,
                    self.migration.codec_read(),
                    ck,
                    cv,
                    key,
                    val,
                    &mut self.key_storage,
                    &mut self.val_storage,
                );
                (k.expect("valid legacy key"), v.expect("valid legacy value"))
            })
            .map_right(|(structured_key, structured_val)| {
                self.decode_structured(index, structured_key, structured_val, key, val)
            });

        match decoded {
            EitherOrBoth::Both((k, v), (k_s, v_s)) => {
                // Purposefully do not trace to prevent blowing up Sentry.
                let is_valid = self
                    .metrics
                    .columnar
                    .arrow()
                    .key()
                    .report_valid(|| k_s == k);
                if !is_valid {
                    soft_panic_no_log!("structured key did not match, {k_s:?} != {k:?}");
                }
                // Purposefully do not trace to prevent blowing up Sentry.
                let is_valid = self
                    .metrics
                    .columnar
                    .arrow()
                    .val()
                    .report_valid(|| v_s == v);
                if !is_valid {
                    soft_panic_no_log!("structured val did not match, {v_s:?} != {v:?}");
                }

                (k, v)
            }
            EitherOrBoth::Left(kv) => kv,
            EitherOrBoth::Right(kv) => kv,
        }
    }

    fn decode_codec(
        metrics: &Metrics,
        read_schemas: &Schemas<K, V>,
        key_buf: &[u8],
        val_buf: &[u8],
        key: &mut Option<K>,
        val: &mut Option<V>,
        key_storage: &mut Option<K::Storage>,
        val_storage: &mut Option<V::Storage>,
    ) -> (Result<K, String>, Result<V, String>) {
        let k = metrics.codecs.key.decode(|| match key.take() {
            Some(mut key) => {
                match K::decode_from(&mut key, key_buf, key_storage, &read_schemas.key) {
                    Ok(()) => Ok(key),
                    Err(err) => Err(err),
                }
            }
            None => K::decode(key_buf, &read_schemas.key),
        });
        let v = metrics.codecs.val.decode(|| match val.take() {
            Some(mut val) => {
                match V::decode_from(&mut val, val_buf, val_storage, &read_schemas.val) {
                    Ok(()) => Ok(val),
                    Err(err) => Err(err),
                }
            }
            None => V::decode(val_buf, &read_schemas.val),
        });
        (k, v)
    }

    fn decode_structured(
        &self,
        idx: usize,
        keys: &<K::Schema as Schema<K>>::Decoder,
        vals: &<V::Schema as Schema<V>>::Decoder,
        key: &mut Option<K>,
        val: &mut Option<V>,
    ) -> (K, V) {
        let mut key = key.take().unwrap_or_default();
        keys.decode(idx, &mut key);

        let mut val = val.take().unwrap_or_default();
        vals.decode(idx, &mut val);

        (key, val)
    }
}

impl<K, V, T, D> Iterator for FetchedPart<K, V, T, D>
where
    K: Debug + Codec,
    V: Debug + Codec,
    T: Timestamp + Lattice + Codec64,
    D: Monoid + Codec64 + Send + Sync,
{
    type Item = ((K, V), T, D);

    fn next(&mut self) -> Option<Self::Item> {
        self.next_with_storage(&mut None, &mut None)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        // We don't know in advance how restrictive the filter will be.
        let max_len = self.part_rows;
        (0, Some(max_len))
    }
}

impl<T> EncodedPart<T>
where
    T: Timestamp + Lattice + Codec64,
{
    pub async fn fetch(
        cfg: &FetchConfig,
        shard_id: &ShardId,
        blob: &dyn Blob,
        metrics: &Metrics,
        shard_metrics: &ShardMetrics,
        read_metrics: &ReadMetrics,
        registered_desc: &Description<T>,
        part: &BatchPart<T>,
    ) -> Result<Self, BlobKey> {
        match part {
            BatchPart::Hollow(x) => {
                fetch_batch_part(
                    cfg,
                    shard_id,
                    blob,
                    metrics,
                    shard_metrics,
                    read_metrics,
                    registered_desc,
                    x,
                )
                .await
            }
            BatchPart::Inline {
                updates,
                ts_rewrite,
                ..
            } => Ok(EncodedPart::from_inline(
                cfg,
                metrics,
                read_metrics.clone(),
                registered_desc.clone(),
                updates,
                ts_rewrite.as_ref(),
            )),
        }
    }

    pub(crate) fn from_inline(
        cfg: &FetchConfig,
        metrics: &Metrics,
        read_metrics: ReadMetrics,
        desc: Description<T>,
        x: &LazyInlineBatchPart,
        ts_rewrite: Option<&Antichain<T>>,
    ) -> Self {
        let parsed = x.decode(&metrics.columnar).expect("valid inline part");
        Self::new(cfg, read_metrics, desc, "inline", ts_rewrite, parsed)
    }

    pub(crate) fn from_hollow(
        cfg: &FetchConfig,
        metrics: ReadMetrics,
        registered_desc: Description<T>,
        part: &HollowBatchPart<T>,
        parsed: BlobTraceBatchPart<T>,
    ) -> Self {
        Self::new(
            cfg,
            metrics,
            registered_desc,
            &part.key.0,
            part.ts_rewrite.as_ref(),
            parsed,
        )
    }

    pub(crate) fn new(
        cfg: &FetchConfig,
        metrics: ReadMetrics,
        registered_desc: Description<T>,
        printable_name: &str,
        ts_rewrite: Option<&Antichain<T>>,
        parsed: BlobTraceBatchPart<T>,
    ) -> Self {
        let normalization = PartNormalization::new(
            cfg,
            metrics,
            registered_desc,
            printable_name,
            ts_rewrite,
            &parsed.desc,
        );
        EncodedPart {
            part: parsed,
            normalization,
        }
    }

    pub(crate) fn maybe_unconsolidated(&self) -> bool {
        // At time of writing, only user parts may be unconsolidated, and they are always
        // written with a since of [T::minimum()].
        self.part.desc.since().borrow() == AntichainRef::new(&[T::minimum()])
    }

    pub(crate) fn updates(&self) -> &BlobTraceUpdates {
        &self.part.updates
    }

    /// Returns the updates with all truncation / timestamp rewriting applied.
    pub(crate) fn normalize(&self, metrics: &ColumnarMetrics) -> BlobTraceUpdates {
        self.normalization.normalize(&self.part.updates, metrics)
    }
}

impl<T: Timestamp + Lattice + Codec64> PartNormalization<T> {
    fn new(
        cfg: &FetchConfig,
        metrics: ReadMetrics,
        registered_desc: Description<T>,
        printable_name: &str,
        ts_rewrite: Option<&Antichain<T>>,
        inline_desc: &Description<T>,
    ) -> Self {
        // There are two types of batches in persist:
        // - Batches written by a persist user (either directly or indirectly
        //   via BatchBuilder). These always have a since of the minimum
        //   timestamp and may be registered in persist state with a tighter set
        //   of bounds than are inline in the batch (truncation). To read one of
        //   these batches, all data physically in the batch but outside of the
        //   truncated bounds must be ignored. Not every user batch is
        //   truncated.
        // - Batches written by compaction. These always have an inline desc
        //   lower and upper that matches the registered desc lower and upper,
        //   and a since that is less than or equal to the registered desc.
        //   The inline since may be less than the registered desc since,
        //   this is because of incremental compaction, where we might rewrite
        //   certain runs in a batch but not others.
        let needs_truncation = inline_desc.lower() != registered_desc.lower()
            || inline_desc.upper() != registered_desc.upper();
        if needs_truncation {
            if cfg.validate_bounds_on_read {
                soft_assert_or_log!(
                    PartialOrder::less_equal(inline_desc.lower(), registered_desc.lower()),
                    "key={} inline={:?} registered={:?}",
                    printable_name,
                    inline_desc,
                    registered_desc
                );

                if ts_rewrite.is_none() {
                    // The ts rewrite feature allows us to advance the registered
                    // upper of a batch that's already been staged (the inline
                    // upper), so if it's been used, then there's no useful
                    // invariant that we can assert here.
                    soft_assert_or_log!(
                        PartialOrder::less_equal(registered_desc.upper(), inline_desc.upper()),
                        "key={} inline={:?} registered={:?}",
                        printable_name,
                        inline_desc,
                        registered_desc
                    );
                }
            }
            // As mentioned above, batches that needs truncation will always have a
            // since of the minimum timestamp. Technically we could truncate any
            // batch where the since is less_than the output_desc's lower, but we're
            // strict here so we don't get any surprises.
            assert_eq!(
                inline_desc.since(),
                &Antichain::from_elem(T::minimum()),
                "key={} inline={:?} registered={:?}",
                printable_name,
                inline_desc,
                registered_desc
            );
        } else {
            soft_assert_or_log!(
                PartialOrder::less_equal(inline_desc.since(), registered_desc.since()),
                "key={} inline={:?} registered={:?}",
                printable_name,
                inline_desc,
                registered_desc
            );
            assert_eq!(
                inline_desc.lower(),
                registered_desc.lower(),
                "key={} inline={:?} registered={:?}",
                printable_name,
                inline_desc,
                registered_desc
            );
            assert_eq!(
                inline_desc.upper(),
                registered_desc.upper(),
                "key={} inline={:?} registered={:?}",
                printable_name,
                inline_desc,
                registered_desc
            );
        }

        PartNormalization {
            metrics,
            registered_desc,
            needs_truncation,
            ts_rewrite: ts_rewrite.cloned(),
        }
    }

    /// Returns `updates` with all truncation / timestamp rewriting applied.
    fn normalize(&self, updates: &BlobTraceUpdates, metrics: &ColumnarMetrics) -> BlobTraceUpdates {
        let updates = updates.clone();
        if !self.needs_truncation && self.ts_rewrite.is_none() {
            return updates;
        }

        let mut codec = updates
            .records()
            .map(|r| (r.keys().clone(), r.vals().clone()));
        let mut structured = updates.structured().cloned();
        let mut timestamps = updates.timestamps().clone();
        let mut diffs = updates.diffs().clone();

        if let Some(rewrite) = self.ts_rewrite.as_ref() {
            timestamps = arrow::compute::unary(&timestamps, |i: i64| {
                let mut t = T::decode(i.to_le_bytes());
                t.advance_by(rewrite.borrow());
                i64::from_le_bytes(T::encode(&t))
            });
        }

        let reallocated = if self.needs_truncation {
            let filter = BooleanArray::from_unary(&timestamps, |i| {
                let t = T::decode(i.to_le_bytes());
                let truncate_t = {
                    !self.registered_desc.lower().less_equal(&t)
                        || self.registered_desc.upper().less_equal(&t)
                };
                !truncate_t
            });
            if filter.false_count() == 0 {
                // If we're not filtering anything in practice, skip filtering and reallocating.
                false
            } else {
                let filter = FilterBuilder::new(&filter).optimize().build();
                let do_filter = |array: &dyn Array| filter.filter(array).expect("valid filter len");
                if let Some((keys, vals)) = codec {
                    codec = Some((
                        realloc_array(do_filter(&keys).as_binary(), metrics),
                        realloc_array(do_filter(&vals).as_binary(), metrics),
                    ));
                }
                if let Some(ext) = structured {
                    structured = Some(ColumnarRecordsStructuredExt {
                        key: realloc_any(do_filter(&*ext.key), metrics),
                        val: realloc_any(do_filter(&*ext.val), metrics),
                    });
                }
                timestamps = realloc_array(do_filter(&timestamps).as_primitive(), metrics);
                diffs = realloc_array(do_filter(&diffs).as_primitive(), metrics);
                true
            }
        } else {
            false
        };

        if self.ts_rewrite.is_some() && !reallocated {
            timestamps = realloc_array(&timestamps, metrics);
        }

        if self.ts_rewrite.is_some() {
            self.metrics
                .ts_rewrite
                .inc_by(u64::cast_from(timestamps.len()));
        }

        match (codec, structured) {
            (Some((key, value)), None) => {
                BlobTraceUpdates::Row(ColumnarRecords::new(key, value, timestamps, diffs))
            }
            (Some((key, value)), Some(ext)) => {
                BlobTraceUpdates::Both(ColumnarRecords::new(key, value, timestamps, diffs), ext)
            }
            (None, Some(ext)) => BlobTraceUpdates::Structured {
                key_values: ext,
                timestamps,
                diffs,
            },
            (None, None) => unreachable!(),
        }
    }
}

/// This represents the serde encoding for [`LeasedBatchPart`]. We expose the struct
/// itself (unlike other encodable structs) to attempt to provide stricter drop
/// semantics on `LeasedBatchPart`, i.e. `SerdeLeasedBatchPart` is exchangeable
/// (including over the network), where `LeasedBatchPart` is not.
///
/// For more details see documentation and comments on:
/// - [`LeasedBatchPart`]
/// - `From<SerdeLeasedBatchPart>` for `LeasedBatchPart<T>`
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ExchangeableBatchPart<T> {
    shard_id: ShardId,
    // Duplicated with the one serialized in the proto for use in backpressure.
    encoded_size_bytes: usize,
    desc: Description<T>,
    filter: FetchBatchFilter<T>,
    part: LazyProto<ProtoHollowBatchPart>,
    /// The id of the reader that leased this part. See the corresponding field
    /// on [LeasedBatchPart].
    reader_id: LeasedReaderId,
    filter_pushdown_audit: bool,
}

impl<T> ExchangeableBatchPart<T> {
    /// Returns the encoded size of the given part.
    pub fn encoded_size_bytes(&self) -> usize {
        self.encoded_size_bytes
    }

    /// Returns the id of the reader that leased this part.
    pub fn reader_id(&self) -> &LeasedReaderId {
        &self.reader_id
    }
}

/// Format we'll use when decoding a [`Part`].
///
/// [`Part`]: mz_persist_types::part::Part
#[derive(Debug, Copy, Clone)]
pub enum PartDecodeFormat {
    /// Decode from opaque `Codec` data.
    Row {
        /// Will also decode the structured data, and validate it matches.
        validate_structured: bool,
    },
    /// Decode from arrow data
    Arrow,
}

impl PartDecodeFormat {
    /// Returns a default value for [`PartDecodeFormat`].
    pub const fn default() -> Self {
        PartDecodeFormat::Arrow
    }

    /// Parses a [`PartDecodeFormat`] from the provided string, falling back to the default if the
    /// provided value is unrecognized.
    pub fn from_str(s: &str) -> Self {
        match s {
            "row" => PartDecodeFormat::Row {
                validate_structured: false,
            },
            "row_with_validate" => PartDecodeFormat::Row {
                validate_structured: true,
            },
            "arrow" => PartDecodeFormat::Arrow,
            x => {
                let default = PartDecodeFormat::default();
                soft_panic_or_log!("Invalid part decode format: '{x}', falling back to {default}");
                default
            }
        }
    }

    /// Returns a string representation of [`PartDecodeFormat`].
    pub const fn as_str(&self) -> &'static str {
        match self {
            PartDecodeFormat::Row {
                validate_structured: false,
            } => "row",
            PartDecodeFormat::Row {
                validate_structured: true,
            } => "row_with_validate",
            PartDecodeFormat::Arrow => "arrow",
        }
    }
}

impl fmt::Display for PartDecodeFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[mz_ore::test]
fn client_exchange_data() {
    // The whole point of SerdeLeasedBatchPart is that it can be exchanged
    // between timely workers, including over the network. Enforce then that it
    // implements ExchangeData.
    fn is_exchange_data<T: timely::ExchangeData>() {}
    is_exchange_data::<ExchangeableBatchPart<u64>>();
    is_exchange_data::<ExchangeableBatchPart<u64>>();
}

#[cfg(test)]
mod tests;
