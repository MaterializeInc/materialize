// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Iceberg sink implementation.
//!
//! This code renders a [`IcebergSinkConnection`] into a dataflow that writes
//! data to an Iceberg table. `SinkRender::render_sink` hands the sink a stream
//! of arrangement batches keyed on the sink key (the upstream arrangement's
//! trace reader is already dropped, so the spine is free to compact as
//! batches flow). A small `walk_sink_arrangement` operator consumes that
//! stream and emits one `DiffPair` per `(key, timestamp)` update into the
//! pipeline below.
//!
//! ```text
//!        ┏━━━━━━━━━━━━━━┓
//!        ┃   persist    ┃
//!        ┃    source    ┃
//!        ┗━━━━━━┯━━━━━━━┛
//!               │ stream of arrangement batches (trace reader dropped)
//!               │
//!        ┏━━━━━━v━━━━━━━┓
//!        ┃    walk      ┃
//!        ┃ arrangement  ┃ yields individual DiffPairs per (key, timestamp)
//!        ┗━━━━━━┯━━━━━━━┛
//!               │ (Option<Row>, DiffPair<Row>) rows
//!               │
//!        ┏━━━━━━v━━━━━━━┓
//!        ┃     mint     ┃ (single worker)
//!        ┃    batch     ┃ loads/creates the Iceberg table,
//!        ┃ descriptions ┃ determines resume upper
//!        ┗━━━┯━━━━━┯━━━━┛
//!            │     │ batch descriptions (broadcast)
//!       rows │     ├─────────────────────────┐
//!            │     │                         │
//!        ┏━━━v━━━━━v━━━━┓    ╭─────────────╮ │
//!        ┃    write     ┃───>│ S3 / object │ │
//!        ┃  data files  ┃    │   storage   │ │
//!        ┗━━━━━━┯━━━━━━━┛    ╰─────────────╯ │
//!               │ file metadata              │
//!               │                            │
//!        ┏━━━━━━v━━━━━━━━━━━━━━━━━━━━━━━━━━━━v┓
//!        ┃           commit to                ┃ (single worker)
//!        ┃             iceberg                ┃
//!        ┗━━━━━━━━━━━━━┯━━━━━━━━━━━━━━━━━━━━━━┛
//!                      │
//!              ╭───────v───────╮
//!              │ Iceberg table │
//!              │  (snapshots)  │
//!              ╰───────────────╯
//! ```
//! # Minting batch descriptions
//! The "mint batch descriptions" operator is responsible for generating
//! time-based batch boundaries that group writes into Iceberg snapshots.
//! It maintains a sliding window of future batch descriptions so that
//! writers can start processing data even while earlier batches are still being written.
//! Knowing the batch boundaries ahead of time is important because we need to
//! be able to make the claim that all data files written for a given batch
//! include all data up to the upper `t` but not beyond it.
//! This could be trivially achieved by waiting for all data to arrive up to a certain
//! frontier, but that would prevent us from streaming writes out to object storage
//! until the entire batch is complete, which would increase latency and reduce throughput.
//!
//! # Writing data files
//! The "write data files" operator receives rows along with batch descriptions.
//! It matches rows to batches by timestamp; if a batch description hasn't arrived yet,
//! rows are stashed until it does. This allows batches to be minted ahead of data arrival.
//! The operator uses an Iceberg `DeltaWriter` to write Parquet data files
//! (and position delete files if necessary) to object storage.
//! It outputs metadata about the written files along with their batch descriptions
//! for the commit operator to consume.
//!
//! # Committing to Iceberg
//! The "commit to iceberg" operator receives metadata about written data files
//! along with their batch descriptions. It groups files by batch and creates
//! Iceberg snapshots that include all files for each batch. It updates the Iceberg
//! table's metadata to reflect the new snapshots, including updating the
//! `mz-frontier` property to track progress.

use std::cmp::Ordering;
use std::collections::{BTreeSet, VecDeque};
use std::convert::Infallible;
use std::future::Future;
use std::time::Instant;
use std::{cell::RefCell, rc::Rc, sync::Arc};

use anyhow::{Context, anyhow};
use arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
use differential_dataflow::trace::Span;
use differential_dataflow::trace::implementations::ord_neu::OrdValBatch;
use differential_dataflow::trace::implementations::spine_fueled::SpineBatch;
use differential_dataflow::trace::implementations::{BatchContainer, Layout};
use differential_dataflow::{Hashable, VecCollection};
use futures::StreamExt;
use iceberg::ErrorKind;
use iceberg::arrow::{
    arrow_schema_to_schema, arrow_schema_to_schema_auto_assign_ids, schema_to_arrow_schema,
};
use iceberg::spec::{
    DataFile, FormatVersion, NestedField, NestedFieldRef, PrimitiveType, Snapshot, StructType,
    Type, read_data_files_from_avro, write_data_files_to_avro,
};
use iceberg::spec::{Schema, SchemaRef};
use iceberg::table::Table;
use iceberg::transaction::{RowDeltaAction, TransactionAction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::base_writer::equality_delete_writer::{
    EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig,
};
use iceberg::writer::base_writer::position_delete_writer::{
    PositionDeleteFileWriterBuilder, PositionDeleteWriterConfig,
};
use iceberg::writer::combined_writer::delta_writer::DeltaWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, NamespaceIdent, TableCommit, TableCreation, TableIdent};
use itertools::Itertools;
use mz_arrow_util::builder::{
    ARROW_EXTENSION_NAME_KEY, ArrowBuilder, ArrowEncoding, JsonbStringEncoding,
};
use mz_interchange::avro::DiffPair;
use mz_interchange::envelopes::for_each_diff_pair_async;
use mz_ore::cast::CastFrom;
use mz_ore::error::ErrorExt;
use mz_ore::future::InTask;
use mz_ore::result::ResultExt;
use mz_ore::retry::{Retry, RetryResult};
use mz_persist_client::Diagnostics;
use mz_persist_client::write::WriteHandle;
use mz_persist_types::codec_impls::UnitSchema;
use mz_repr::{Diff, GlobalId, Row, Timestamp};
use mz_row_spine::ArcBatch;
use mz_storage_types::StorageDiff;
use mz_storage_types::configuration::StorageConfiguration;
use mz_storage_types::controller::CollectionMetadata;
use mz_storage_types::errors::DataflowError;
use mz_storage_types::sinks::{
    IcebergSinkConnection, SinkEnvelope, StorageSinkDesc, iceberg_type_overrides,
};
use mz_storage_types::sources::SourceData;
use mz_timely_util::antichain::AntichainExt;
use mz_timely_util::builder_async::{Event, OperatorBuilder, PressOnDropButton};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};
use timely::PartialOrder;
use timely::container::CapacityContainerBuilder;
use timely::dataflow::StreamVec;
use timely::dataflow::channels::pact::{Exchange, Pipeline};
use timely::dataflow::operators::vec::{Broadcast, Map, ToStream};
use timely::dataflow::operators::{CapabilitySet, Concatenate};
use timely::progress::{Antichain, Timestamp as _};
use tracing::{debug, info};

use crate::healthcheck::{HealthStatusMessage, HealthStatusUpdate, StatusNamespace};
use crate::metrics::sink::iceberg::IcebergSinkMetrics;
use crate::render::sinks::{PkViolationWarner, SinkBatchStream, SinkRender};
use crate::statistics::SinkStatistics;
use crate::storage_state::StorageState;

/// The number of buffered rows at which they are written out as one record batch.
const MAX_BUFFERED_ROWS: usize = 1024;
/// The size of buffered rows, as measured by [`ArrowBuilder::buffered_bytes`], at which they
/// are written out early. Bounds the memory a batch of very wide rows can hold.
const MAX_BUFFERED_BYTES: usize = 8 * 1024 * 1024;
/// Set the default buffer capacity for the string and binary array builders inside the
/// ArrowBuilder. This is the number of bytes each builder can hold before it needs to allocate
/// more memory.
const DEFAULT_ARRAY_BUILDER_DATA_CAPACITY: usize = 1024;

/// A row group is uploaded in one request, which OpenDAL's `TimeoutLayer` aborts after 10 seconds.
const TARGET_FILE_SIZE: usize = 64 * 1024 * 1024;
/// The prefix for Parquet files written by this sink.
const PARQUET_FILE_PREFIX: &str = "mz_data";
/// The number of batch descriptions to mint ahead of the observed frontier. This determines how
/// many batches we have in-flight at any given time.
const INITIAL_DESCRIPTIONS_TO_MINT: u64 = 3;

/// Shared state produced by the async setup in [`write_data_files`] that both
/// envelope handlers need to construct Parquet writers.
struct WriterContext {
    /// Arrow schema for data columns, with Materialize extension metadata merged in.
    arrow_schema: Arc<ArrowSchema>,
    /// Iceberg table schema, used to configure Parquet writers.
    current_schema: Arc<Schema>,
    /// File I/O for writing Parquet files to object storage.
    file_io: iceberg::io::FileIO,
    /// Generates file paths under the table's data directory.
    location_generator: DefaultLocationGenerator,
    /// Generates unique file names with a per-worker UUID suffix.
    file_name_generator: DefaultFileNameGenerator,
    writer_properties: WriterProperties,
    encoding: ArrowEncoding,
}

/// Envelope-specific logic for writing Iceberg data files.
trait EnvelopeHandler: Send {
    /// Construct from the shared writer context after async setup completes.
    fn new(
        ctx: WriterContext,
        connection: &IcebergSinkConnection,
        materialize_arrow_schema: &Arc<ArrowSchema>,
    ) -> anyhow::Result<Self>
    where
        Self: Sized;

    /// Create an [`IcebergWriter`] for a new batch.
    ///
    /// `is_snapshot` is true for the initial "snapshot" batch (lower == as_of), which
    /// contains all pre-existing data and can be very large. Implementations may use
    /// this to disable memory-intensive optimisations like seen-rows deduplication.
    async fn create_writer(&self, is_snapshot: bool) -> anyhow::Result<Box<dyn IcebergWriter>>;

    /// Create an empty [`RowBatchBuilder`] whose batches the writers from
    /// [`Self::create_writer`] accept.
    fn new_row_batch(&self) -> RowBatchBuilder;
}

/// Buffers the rows of consecutive diff pairs, so that they reach the writer in few
/// [`RecordBatch`]es.
struct RowBatchBuilder {
    /// The buffered retractions, if they form a batch of their own that is written ahead of
    /// `rows`.
    retractions: Option<RowBatch>,
    /// The buffered insertions. If `retractions` is `None`, also the retractions, in the
    /// order the rows were pushed.
    rows: RowBatch,
    /// The key of the diff pair pushed last. Only tracked if `retractions` is `Some`.
    last_key: Option<Row>,
}

impl RowBatchBuilder {
    fn new(
        row_schema: Arc<ArrowSchema>,
        batch_schema: Arc<ArrowSchema>,
        with_timestamps: bool,
        retractions_first: bool,
        encoding: ArrowEncoding,
    ) -> Self {
        let batch = || RowBatch {
            row_schema: Arc::clone(&row_schema),
            batch_schema: Arc::clone(&batch_schema),
            encoding,
            rows: None,
            diffs: Vec::new(),
            timestamps: with_timestamps.then(Vec::new),
        };
        Self {
            retractions: retractions_first.then(batch),
            rows: batch(),
            last_key: None,
        }
    }

    /// Buffers the `before` half of `diff_pair` as a retraction and its `after` half as an
    /// insertion, first writing the buffered rows to `writer` if `diff_pair` cannot join
    /// them. Returns how many rows were written.
    ///
    /// All diff pairs of a `key` must be pushed consecutively.
    async fn push(
        &mut self,
        key: &Option<Row>,
        diff_pair: DiffPair<Row>,
        ts: Timestamp,
        writer: &mut Box<dyn IcebergWriter>,
    ) -> anyhow::Result<u64> {
        let mut must_flush = self.rows.is_full();
        if let Some(retractions) = &mut self.retractions {
            // Writing the retractions first moves the retraction of this diff pair ahead of
            // the insertions buffered before it. A retraction written ahead of the insertion
            // it retracts leaves that row in the table, so the two must not share a flush.
            // They share a key, so it suffices to flush whenever the key repeats.
            must_flush |= retractions.is_full() || self.last_key == *key;
            self.last_key.clone_from(key);
        }
        let written = if must_flush {
            self.flush(writer).await?
        } else {
            0
        };

        if let Some(before) = &diff_pair.before {
            let retractions = self.retractions.as_mut().unwrap_or(&mut self.rows);
            retractions.push(before, -1, ts)?;
        }
        if let Some(after) = &diff_pair.after {
            self.rows.push(after, 1, ts)?;
        }
        Ok(written)
    }

    /// Writes the buffered rows to `writer`, returning how many there were.
    async fn flush(&mut self, writer: &mut Box<dyn IcebergWriter>) -> anyhow::Result<u64> {
        let mut written = 0;
        if let Some(retractions) = &mut self.retractions {
            written += retractions.flush(writer).await?;
        }
        written += self.rows.flush(writer).await?;
        Ok(written)
    }
}

/// The rows buffered for one [`RecordBatch`], in the order they were pushed.
struct RowBatch {
    /// Schema of the row data alone, without the columns [`Self::flush`] appends.
    row_schema: Arc<ArrowSchema>,
    /// Schema of the produced batch: the row columns, then a diff column, then a timestamp
    /// column if `timestamps` is tracked.
    batch_schema: Arc<ArrowSchema>,
    encoding: ArrowEncoding,
    /// `None` while no rows are buffered, so that an idle sink holds no column buffers.
    rows: Option<ArrowBuilder>,
    /// Per buffered row, -1 for a retraction and +1 for an insertion.
    diffs: Vec<i32>,
    /// Per buffered row, the timestamp of its diff pair. `None` if `batch_schema` has no
    /// timestamp column.
    timestamps: Option<Vec<i64>>,
}

impl RowBatch {
    fn push(&mut self, row: &Row, diff: i32, ts: Timestamp) -> anyhow::Result<()> {
        let rows = match &mut self.rows {
            Some(rows) => rows,
            None => self.rows.insert(
                // A batch may end up with a single row, so the array builders start empty
                // and grow with it. Preallocating `MAX_BUFFERED_ROWS` items was not
                // measurably faster for full batches.
                ArrowBuilder::new_with_schema(
                    Arc::clone(&self.row_schema),
                    0,
                    DEFAULT_ARRAY_BUILDER_DATA_CAPACITY,
                    self.encoding,
                )
                .context("Failed to create builder")?,
            ),
        };
        rows.add_row(row)
            .context("failed to convert row to recordbatch")?;
        self.diffs.push(diff);
        if let Some(timestamps) = &mut self.timestamps {
            timestamps.push(i64::try_from(u64::from(ts)).unwrap_or(i64::MAX));
        }
        Ok(())
    }

    /// Whether the buffered rows should be written out before buffering more.
    fn is_full(&mut self) -> bool {
        let Some(rows) = &mut self.rows else {
            return false;
        };
        self.diffs.len() >= MAX_BUFFERED_ROWS || rows.buffered_bytes() >= MAX_BUFFERED_BYTES
    }

    /// Writes the buffered rows to `writer` as one batch, returning how many there were.
    async fn flush(&mut self, writer: &mut Box<dyn IcebergWriter>) -> anyhow::Result<u64> {
        let Some(rows) = self.rows.take() else {
            return Ok(0);
        };
        let batch = rows
            .to_record_batch()
            .context("Failed to create record batch")?;

        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        columns.push(Arc::new(Int32Array::from(std::mem::take(&mut self.diffs))));
        if let Some(timestamps) = &mut self.timestamps {
            columns.push(Arc::new(Int64Array::from(std::mem::take(timestamps))));
        }
        let batch = RecordBatch::try_new(Arc::clone(&self.batch_schema), columns)
            .context("Failed to append envelope columns to record batch")?;

        let num_rows = u64::cast_from(batch.num_rows());
        writer
            .write(batch)
            .await
            .context("failed to write recordbatch")?;
        Ok(num_rows)
    }
}

struct UpsertEnvelopeHandler {
    ctx: WriterContext,
    /// Iceberg field IDs of the key columns, used for equality delete files.
    equality_ids: Vec<i32>,
    /// Iceberg schema for position delete files.
    pos_schema: Arc<Schema>,
    /// Iceberg schema for equality delete files (projected to key columns only).
    eq_schema: Arc<Schema>,
    /// Configuration for the equality delete writer (projected schema + column IDs).
    eq_config: EqualityDeleteWriterConfig,
    /// Arrow schema with an appended `__op` column that the
    /// [`DeltaWriter`](iceberg::writer::combined_writer::delta_writer::DeltaWriter)
    /// uses to distinguish inserts (+1) from deletes (-1).
    schema_with_op: Arc<ArrowSchema>,
}

impl EnvelopeHandler for UpsertEnvelopeHandler {
    fn new(
        ctx: WriterContext,
        connection: &IcebergSinkConnection,
        materialize_arrow_schema: &Arc<ArrowSchema>,
    ) -> anyhow::Result<Self> {
        let Some((_, equality_indices)) = &connection.key_desc_and_indices else {
            return Err(StallingError::MissingKey.into());
        };

        let equality_ids = equality_ids_for_indices(
            ctx.current_schema.as_ref(),
            materialize_arrow_schema.as_ref(),
            equality_indices,
        )?;

        let pos_arrow_schema = PositionDeleteWriterConfig::arrow_schema();
        let pos_schema = Arc::new(
            arrow_schema_to_schema(&pos_arrow_schema)
                .context("Failed to convert position delete Arrow schema to Iceberg schema")?,
        );

        let eq_config =
            EqualityDeleteWriterConfig::new(equality_ids.clone(), Arc::clone(&ctx.current_schema))
                .context("Failed to create EqualityDeleteWriterConfig")?;
        let eq_schema = Arc::new(
            arrow_schema_to_schema(eq_config.projected_arrow_schema_ref())
                .context("Failed to convert equality delete Arrow schema to Iceberg schema")?,
        );

        let schema_with_op = Arc::new(build_schema_with_op_column(&ctx.arrow_schema));

        Ok(Self {
            ctx,
            equality_ids,
            pos_schema,
            eq_schema,
            eq_config,
            schema_with_op,
        })
    }

    async fn create_writer(&self, is_snapshot: bool) -> anyhow::Result<Box<dyn IcebergWriter>> {
        let data_parquet_writer = ParquetWriterBuilder::new(
            self.ctx.writer_properties.clone(),
            Arc::clone(&self.ctx.current_schema),
        )
        .with_arrow_schema(Arc::clone(&self.ctx.arrow_schema))
        .context("Arrow schema validation failed")?;
        let data_rolling_writer = RollingFileWriterBuilder::new(
            data_parquet_writer,
            Arc::clone(&self.ctx.current_schema),
            TARGET_FILE_SIZE,
            self.ctx.file_io.clone(),
            self.ctx.location_generator.clone(),
            self.ctx.file_name_generator.clone(),
        );
        let data_writer_builder = DataFileWriterBuilder::new(data_rolling_writer);

        let pos_config = PositionDeleteWriterConfig::new(None, 0, None);
        let pos_parquet_writer = ParquetWriterBuilder::new(
            self.ctx.writer_properties.clone(),
            Arc::clone(&self.pos_schema),
        );
        let pos_rolling_writer = RollingFileWriterBuilder::new(
            pos_parquet_writer,
            Arc::clone(&self.ctx.current_schema),
            TARGET_FILE_SIZE,
            self.ctx.file_io.clone(),
            self.ctx.location_generator.clone(),
            self.ctx.file_name_generator.clone(),
        );
        let pos_delete_writer_builder =
            PositionDeleteFileWriterBuilder::new(pos_rolling_writer, pos_config);

        let eq_parquet_writer = ParquetWriterBuilder::new(
            self.ctx.writer_properties.clone(),
            Arc::clone(&self.eq_schema),
        );
        let eq_rolling_writer = RollingFileWriterBuilder::new(
            eq_parquet_writer,
            Arc::clone(&self.ctx.current_schema),
            TARGET_FILE_SIZE,
            self.ctx.file_io.clone(),
            self.ctx.location_generator.clone(),
            self.ctx.file_name_generator.clone(),
        );
        let eq_delete_writer_builder =
            EqualityDeleteFileWriterBuilder::new(eq_rolling_writer, self.eq_config.clone());

        let mut builder = DeltaWriterBuilder::new(
            data_writer_builder,
            pos_delete_writer_builder,
            eq_delete_writer_builder,
            self.equality_ids.clone(),
        );

        builder = if is_snapshot {
            // Snapshot batches only produce inserts, so disable seen_rows tracking to save memory.
            builder.with_max_seen_rows(0)
        } else {
            // For incremental batches, keep all "seen" rows. Do not evict any rows.
            // The DeltaWriter issues an equality delete if we update (or delete) a row outside the "seen" cache.
            // But equality deletes only apply to prior snapshots (lower sequence number).
            //
            // i.e. The DeltaWriter assumes that rows outside the "seen" cache come from prior snapshots.
            //
            // If we insert a row a=foo during this snapshot and then evict it from the "seen" cache,
            // a subsequent update a=bar (also during this snapshot) will lead to:
            //   1. Equality delete for a=foo (does nothing because a=foo is from this snapshot, not a prior snapshot)
            //   2. Insert a=bar
            // Because the deletion does nothing, we have a=foo and a=bar in the same snapshot.
            builder.with_max_seen_rows(usize::MAX)
        };

        Ok(Box::new(
            builder
                .build(None)
                .await
                .context("Failed to create DeltaWriter")?,
        ))
    }

    /// The `__op` column indicates whether each row is an insert (+1) or delete (-1),
    /// which the DeltaWriter uses to generate the appropriate Iceberg data/delete files.
    fn new_row_batch(&self) -> RowBatchBuilder {
        RowBatchBuilder::new(
            Arc::clone(&self.ctx.arrow_schema),
            Arc::clone(&self.schema_with_op),
            false,
            // The DeltaWriter hands each run of equal ops to its data or delete writers as a
            // slice of the batch. A slice of a list or map column still references the
            // elements of all rows of the batch, and the data writer counts the NaNs among
            // all of them into the file's metrics, once per slice. Updates alternate ops,
            // so only a batch of their own gives the retractions runs longer than a row.
            true,
            self.ctx.encoding,
        )
    }
}

struct AppendEnvelopeHandler {
    ctx: WriterContext,
    /// Arrow schema with only user columns (no `_mz_diff`/`_mz_timestamp`), used by
    /// [`ArrowBuilder`] to serialize row data before the extra columns are appended.
    user_schema_for_append: Arc<ArrowSchema>,
}

impl EnvelopeHandler for AppendEnvelopeHandler {
    fn new(
        ctx: WriterContext,
        _connection: &IcebergSinkConnection,
        _materialize_arrow_schema: &Arc<ArrowSchema>,
    ) -> anyhow::Result<Self> {
        // arrow_schema already includes _mz_diff + _mz_timestamp (added in render_sink); strip
        // the last two fields so ArrowBuilder only processes the user columns.
        let n = ctx.arrow_schema.fields().len().saturating_sub(2);
        let user_schema_for_append =
            Arc::new(ArrowSchema::new(ctx.arrow_schema.fields()[..n].to_vec()));

        Ok(Self {
            ctx,
            user_schema_for_append,
        })
    }

    async fn create_writer(&self, _is_snapshot: bool) -> anyhow::Result<Box<dyn IcebergWriter>> {
        let data_parquet_writer = ParquetWriterBuilder::new(
            self.ctx.writer_properties.clone(),
            Arc::clone(&self.ctx.current_schema),
        )
        .with_arrow_schema(Arc::clone(&self.ctx.arrow_schema))
        .context("Arrow schema validation failed")?;
        let data_rolling_writer = RollingFileWriterBuilder::new(
            data_parquet_writer,
            Arc::clone(&self.ctx.current_schema),
            TARGET_FILE_SIZE,
            self.ctx.file_io.clone(),
            self.ctx.location_generator.clone(),
            self.ctx.file_name_generator.clone(),
        );
        Ok(Box::new(
            DataFileWriterBuilder::new(data_rolling_writer)
                .build(None)
                .await
                .context("Failed to create DataFileWriter")?,
        ))
    }

    /// Every change is written as a plain data row: the `before` half (if present) gets
    /// `_mz_diff = -1` and the `after` half gets `_mz_diff = +1`. Both carry the same `_mz_timestamp`.
    fn new_row_batch(&self) -> RowBatchBuilder {
        RowBatchBuilder::new(
            Arc::clone(&self.user_schema_for_append),
            Arc::clone(&self.ctx.arrow_schema),
            true,
            false,
            self.ctx.encoding,
        )
    }
}

/// Add Parquet field IDs to an Arrow schema. Iceberg requires field IDs in the
/// Parquet metadata for schema evolution tracking. Field IDs are assigned
/// recursively to all nested fields (structs, lists, maps) using a depth-first,
/// pre-order traversal.
fn add_field_ids_to_arrow_schema(schema: ArrowSchema) -> ArrowSchema {
    let mut next_field_id = 1i32;
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| add_field_ids_recursive(field, &mut next_field_id))
        .collect();
    ArrowSchema::new(fields).with_metadata(schema.metadata().clone())
}

/// Recursively add field IDs to a field and all its nested children.
fn add_field_ids_recursive(field: &Field, next_id: &mut i32) -> Field {
    let current_id = *next_id;
    *next_id += 1;

    let mut metadata = field.metadata().clone();
    metadata.insert(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        current_id.to_string(),
    );

    let new_data_type = add_field_ids_to_datatype(field.data_type(), next_id);

    Field::new(field.name(), new_data_type, field.is_nullable()).with_metadata(metadata)
}

/// Add field IDs to nested fields within a DataType.
fn add_field_ids_to_datatype(data_type: &DataType, next_id: &mut i32) -> DataType {
    match data_type {
        DataType::Struct(fields) => {
            let new_fields: Vec<Field> = fields
                .iter()
                .map(|f| add_field_ids_recursive(f, next_id))
                .collect();
            DataType::Struct(new_fields.into())
        }
        DataType::List(element_field) => {
            let new_element = add_field_ids_recursive(element_field, next_id);
            DataType::List(Arc::new(new_element))
        }
        DataType::LargeList(element_field) => {
            let new_element = add_field_ids_recursive(element_field, next_id);
            DataType::LargeList(Arc::new(new_element))
        }
        DataType::Map(entries_field, sorted) => {
            let new_entries = add_field_ids_recursive(entries_field, next_id);
            DataType::Map(Arc::new(new_entries), *sorted)
        }
        _ => data_type.clone(),
    }
}

/// Merge Materialize extension metadata into Iceberg's Arrow schema.
/// This uses Iceberg's data types (e.g. Utf8) and field IDs while preserving
/// Materialize's extension names for ArrowBuilder compatibility.
/// Handles nested types (structs, lists, maps) recursively.
fn merge_materialize_metadata_into_iceberg_schema(
    materialize_arrow_schema: &ArrowSchema,
    iceberg_schema: &Schema,
) -> anyhow::Result<ArrowSchema> {
    // First, convert Iceberg schema to Arrow (this gives us the correct data types)
    let iceberg_arrow_schema = schema_to_arrow_schema(iceberg_schema)
        .context("Failed to convert Iceberg schema to Arrow schema")?;

    // Now merge in the Materialize extension metadata
    let fields: Vec<Field> = iceberg_arrow_schema
        .fields()
        .iter()
        .map(|iceberg_field| {
            // Find the corresponding Materialize field by name to get extension metadata
            let mz_field = materialize_arrow_schema
                .field_with_name(iceberg_field.name())
                .with_context(|| {
                    format!(
                        "Field '{}' not found in Materialize schema",
                        iceberg_field.name()
                    )
                })?;

            merge_field_metadata_recursive(iceberg_field, Some(mz_field))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;

    Ok(ArrowSchema::new(fields).with_metadata(iceberg_arrow_schema.metadata().clone()))
}

/// Recursively merge Materialize extension metadata into an Iceberg field.
fn merge_field_metadata_recursive(
    iceberg_field: &Field,
    mz_field: Option<&Field>,
) -> anyhow::Result<Field> {
    // Start with Iceberg field's metadata (which includes field IDs)
    let mut metadata = iceberg_field.metadata().clone();

    // Add Materialize extension name if available
    if let Some(mz_f) = mz_field {
        if let Some(extension_name) = mz_f.metadata().get(ARROW_EXTENSION_NAME_KEY) {
            metadata.insert(ARROW_EXTENSION_NAME_KEY.to_string(), extension_name.clone());
        }
    }

    // Recursively process nested types
    let new_data_type = match iceberg_field.data_type() {
        DataType::Struct(iceberg_fields) => {
            let mz_struct_fields = match mz_field {
                Some(f) => match f.data_type() {
                    DataType::Struct(fields) => Some(fields),
                    other => anyhow::bail!(
                        "Type mismatch for field '{}': Iceberg schema has Struct, but Materialize schema has {:?}",
                        iceberg_field.name(),
                        other
                    ),
                },
                None => None,
            };

            let new_fields: Vec<Field> = iceberg_fields
                .iter()
                .map(|iceberg_inner| {
                    let mz_inner = mz_struct_fields.and_then(|fields| {
                        fields.iter().find(|f| f.name() == iceberg_inner.name())
                    });
                    merge_field_metadata_recursive(iceberg_inner, mz_inner.map(|f| f.as_ref()))
                })
                .collect::<anyhow::Result<Vec<_>>>()?;

            DataType::Struct(new_fields.into())
        }
        DataType::List(iceberg_element) => {
            let mz_element = match mz_field {
                Some(f) => match f.data_type() {
                    DataType::List(element) => Some(element.as_ref()),
                    other => anyhow::bail!(
                        "Type mismatch for field '{}': Iceberg schema has List, but Materialize schema has {:?}",
                        iceberg_field.name(),
                        other
                    ),
                },
                None => None,
            };
            let new_element = merge_field_metadata_recursive(iceberg_element, mz_element)?;
            DataType::List(Arc::new(new_element))
        }
        DataType::LargeList(iceberg_element) => {
            let mz_element = match mz_field {
                Some(f) => match f.data_type() {
                    DataType::LargeList(element) => Some(element.as_ref()),
                    other => anyhow::bail!(
                        "Type mismatch for field '{}': Iceberg schema has LargeList, but Materialize schema has {:?}",
                        iceberg_field.name(),
                        other
                    ),
                },
                None => None,
            };
            let new_element = merge_field_metadata_recursive(iceberg_element, mz_element)?;
            DataType::LargeList(Arc::new(new_element))
        }
        DataType::Map(iceberg_entries, sorted) => {
            let mz_entries = match mz_field {
                Some(f) => match f.data_type() {
                    DataType::Map(entries, _) => Some(entries.as_ref()),
                    other => anyhow::bail!(
                        "Type mismatch for field '{}': Iceberg schema has Map, but Materialize schema has {:?}",
                        iceberg_field.name(),
                        other
                    ),
                },
                None => None,
            };
            // The Iceberg arrow representation names map fields differently from
            // Materialize (`key_value`/`key`/`value` vs `entries`/`keys`/`values`),
            // so name-based matching on the entries struct would drop the value
            // field's extension metadata. Merge the entries struct positionally.
            let new_entries = match mz_entries {
                Some(mz_entries) => merge_map_entries_metadata(iceberg_entries, mz_entries)?,
                None => iceberg_entries.as_ref().clone(),
            };
            DataType::Map(Arc::new(new_entries), *sorted)
        }
        other => other.clone(),
    };

    Ok(Field::new(
        iceberg_field.name(),
        new_data_type,
        iceberg_field.is_nullable(),
    )
    .with_metadata(metadata))
}

/// Merge metadata into a Map's entries struct, matching key/value positionally.
///
/// Iceberg's arrow representation names map fields `key_value`/`key`/`value`,
/// while Materialize uses `entries`/`keys`/`values`. Name-based matching would
/// drop the materialize extension metadata for the value field, which then
/// causes `ArrowBuilder` to fail with "Field 'value' missing extension metadata".
///
/// Positional matching is safe because the Arrow spec defines Map structurally,
/// not by field name: `List<entries: Struct<key: K, value: V>>` with exactly
/// two struct children — key first, value second — and the names are only
/// conventional. See `Map` in apache/arrow `format/Schema.fbs`:
/// <https://github.com/apache/arrow/blob/main/format/Schema.fbs> — "The names
/// of the child fields may be respectively 'entries', 'key', and 'value', but
/// this is not enforced."
///
/// Future cleanup: we could instead align Materialize's arrow map field names
/// with the Parquet/Iceberg convention (`key_value`/`key`/`value`) in
/// `mz_arrow_util::builder::scalar_to_arrow_datatype_impl` and drop this
/// positional helper. That would also affect `COPY TO S3 ... FORMAT = 'parquet'`
/// output schemas, so we'd need to confirm no downstream consumers depend on
/// the current `entries`/`keys`/`values` names before flipping.
fn merge_map_entries_metadata(
    iceberg_entries: &Field,
    mz_entries: &Field,
) -> anyhow::Result<Field> {
    let mut metadata = iceberg_entries.metadata().clone();
    if let Some(extension_name) = mz_entries.metadata().get(ARROW_EXTENSION_NAME_KEY) {
        metadata.insert(ARROW_EXTENSION_NAME_KEY.to_string(), extension_name.clone());
    }

    let iceberg_fields = match iceberg_entries.data_type() {
        DataType::Struct(fields) => fields,
        other => anyhow::bail!(
            "Iceberg map entries field '{}' is not a Struct: {:?}",
            iceberg_entries.name(),
            other
        ),
    };
    let mz_fields = match mz_entries.data_type() {
        DataType::Struct(fields) => fields,
        other => anyhow::bail!(
            "Materialize map entries field '{}' is not a Struct: {:?}",
            mz_entries.name(),
            other
        ),
    };

    let new_fields: Vec<Field> = iceberg_fields
        .iter()
        .enumerate()
        .map(|(idx, iceberg_inner)| {
            let mz_inner = mz_fields.get(idx).map(|f| f.as_ref());
            merge_field_metadata_recursive(iceberg_inner, mz_inner)
        })
        .collect::<anyhow::Result<Vec<_>>>()?;

    Ok(Field::new(
        iceberg_entries.name(),
        DataType::Struct(new_fields.into()),
        iceberg_entries.is_nullable(),
    )
    .with_metadata(metadata))
}

async fn reload_table(
    catalog: &dyn Catalog,
    namespace: String,
    table_name: String,
    current_table: &Table,
) -> anyhow::Result<Table> {
    let namespace_ident = NamespaceIdent::new(namespace.clone());
    let table_ident = TableIdent::new(namespace_ident, table_name.clone());
    let current_schema = current_table.metadata().current_schema_id();
    let current_partition_spec = current_table.metadata().default_partition_spec_id();

    match catalog.load_table(&table_ident).await {
        Ok(table) => {
            let reloaded_schema = table.metadata().current_schema_id();
            let reloaded_partition_spec = table.metadata().default_partition_spec_id();
            if reloaded_schema != current_schema {
                return Err(anyhow::anyhow!(
                    "Iceberg table '{}' schema changed during operation but schema evolution isn't supported, expected schema ID {}, got {}",
                    table_name,
                    current_schema,
                    reloaded_schema
                ));
            }

            if reloaded_partition_spec != current_partition_spec {
                return Err(anyhow::anyhow!(
                    "Iceberg table '{}' partition spec changed during operation but partition spec evolution isn't supported, expected partition spec ID {}, got {}",
                    table_name,
                    current_partition_spec,
                    reloaded_partition_spec
                ));
            }

            Ok(table)
        }
        Err(err) => Err(err).context("Failed to reload Iceberg table"),
    }
}

/// A failed commit attempt, split by whether the commit request reached the catalog.
enum CommitError {
    /// Failed while building the commit locally. Nothing was sent to the catalog,
    /// so the commit definitely didn't happen.
    Local(iceberg::Error),
    /// The update request failed. Depending on the error kind,
    /// it's still possible the catalog applied the commit.
    Request(iceberg::Error),
}

/// Build a row delta commit against the given table and send it to the catalog.
///
/// We can't use iceberg-rust's `Transaction::commit` (a retry wrapper for `Transaction::do_commit`)
/// because it automatically rebases the transaction onto the latest state of the table.
///
/// That behavior leads to duplicate writes because there's no way to check:
/// 1. Have we already committed this data?
/// 2. Has another (newer) writer taken over?
///
/// So this implementation doesn't do that (details inline).
async fn do_commit(
    table: &Table,
    catalog: &dyn Catalog,
    snapshot_properties: Vec<(String, String)>,
    data_files: Vec<DataFile>,
    delete_files: Vec<DataFile>,
) -> Result<Table, CommitError> {
    let mut action = RowDeltaAction::new()
        .set_snapshot_properties(snapshot_properties.into_iter().collect())
        .with_check_duplicate(false);

    if !data_files.is_empty() || !delete_files.is_empty() {
        action = action
            .add_data_files(data_files)
            .add_delete_files(delete_files);
    }

    // Divergence: `Transaction::do_commit` reloads the table and rebases the transaction onto it.
    // We do not reload the table and rebase the transaction.
    // The caller must check the transaction against the table before committing because
    // the Iceberg Catalog's conflict check is not sufficient to prevent duplicate commits.

    let mut action_commit = Arc::new(action)
        .commit(table)
        .await
        .map_err(CommitError::Local)?;

    // Divergence: `Transaction::do_commit` also checks each action's requirements
    // against the local metadata and applies its updates to a local copy of the table,
    // so the next action in the transaction can build on the result.
    // We only commit a single action, so we skip that step.

    let table_commit = TableCommit::builder()
        .ident(table.identifier().clone())
        .updates(action_commit.take_updates())
        .requirements(action_commit.take_requirements())
        .build();

    catalog
        .update_table(table_commit)
        .await
        .map_err(CommitError::Request)
}

/// Attempt a single commit of a batch of data files to an Iceberg table.
async fn try_commit_batch(
    table: Table,
    snapshot_properties: Vec<(String, String)>,
    data_files: Vec<DataFile>,
    delete_files: Vec<DataFile>,
    catalog: &dyn Catalog,
    conn_namespace: &str,
    conn_table: &str,
    sink_id: GlobalId,
    sink_version: u64,
    batch_lower: &Antichain<Timestamp>,
    batch_upper: &Antichain<Timestamp>,
    metrics: &IcebergSinkMetrics,
) -> (Table, RetryResult<(), anyhow::Error>) {
    // We begin the attempt by evaluating our current state.
    // 1. Load the table from the catalog.
    // 2. Check if the table metadata says it's safe to write to.
    let table = match reload_table(
        catalog,
        conn_namespace.to_string(),
        conn_table.to_string(),
        &table,
    )
    .await
    {
        Ok(table) => table,
        Err(e) => {
            // We can't proceed without a fresh view of the table, so we must retry.
            return (table, RetryResult::RetryableErr(anyhow!(e)));
        }
    };

    let mut snapshots: Vec<_> = table.metadata().snapshots().cloned().collect();
    let last = match retrieve_upper_from_snapshots(&mut snapshots) {
        Ok(last) => last,
        Err(e) => return (table, RetryResult::RetryableErr(e.into())),
    };
    if let Some((last_frontier, last_id, last_version)) = last {
        // Just in case the sink was recreated, check both sink ID and version to see if it was us.
        if last_id == sink_id && last_version == sink_version && last_frontier == *batch_upper {
            // Our own commit for this batch is already on the table.
            // We must've missed the response.
            info!(
                namespace = %conn_namespace,
                table = %conn_table,
                lower = %batch_lower.pretty(),
                upper = %batch_upper.pretty(),
                "found iceberg commit from previous attempt, treating as success"
            );
            return (table, RetryResult::Ok(()));
        }

        if last_version > sink_version {
            // We've been superseded by a new version of the sink.
            return (
                table,
                RetryResult::FatalErr(
                    StallingError::FencedAtCommit {
                        table: conn_table.to_string(),
                        writer_version: last_version,
                        sink_version,
                    }
                    .into(),
                ),
            );
        }

        if PartialOrder::less_equal(batch_upper, &last_frontier)
            || PartialOrder::less_than(batch_lower, &last_frontier)
        {
            // This batch contains records someone else has already written.
            return (
                table,
                RetryResult::FatalErr(anyhow!(
                    "Iceberg table '{}' has been modified by another writer. \
                    Current frontier: {:?}, last frontier: {:?}.",
                    conn_table,
                    batch_upper,
                    last_frontier,
                )),
            );
        }
    }

    match do_commit(
        &table,
        catalog,
        snapshot_properties,
        data_files,
        delete_files,
    )
    .await
    {
        Ok(new_table) => (new_table, RetryResult::Ok(())),
        Err(CommitError::Local(e)) => {
            // Nothing was sent to the catalog, so this commit definitely didn't happen.
            // Next attempt should reload the table and try again from scratch.
            metrics.commit_failures.inc();
            (
                table,
                RetryResult::RetryableErr(anyhow!("Failed to build iceberg table commit: {}", e)),
            )
        }
        Err(CommitError::Request(e)) => match e.kind() {
            ErrorKind::CatalogCommitConflicts => {
                // Our view of the table was outdated.
                // Next attempt should reload the table and try again from scratch.
                metrics.commit_conflicts.inc();
                (table, RetryResult::RetryableErr(anyhow!(e)))
            }
            ErrorKind::Unexpected => {
                // The catalog may have applied this commit before the success response was lost.
                // Next attempt should reload the table and see if the commit landed.
                metrics.commit_failures.inc();
                (table, RetryResult::RetryableErr(anyhow!(e)))
            }
            _ => {
                // All other errors are definite: retrying will not change the outcome.
                metrics.commit_failures.inc();
                (table, RetryResult::FatalErr(anyhow!(e)))
            }
        },
    }
}

/// Why the sink can't write into a table that already carries `current`,
/// where `expected` is the schema the sink would create today, or `None` if it
/// can. The reason names one field, so it stays short however wide the schema
/// is.
///
/// Names and nullability have to match. Types have to match too,
/// except that a column may be `fixed[16]` where `expected` has `string`. Uuid
/// columns were written as fixed binary before, and a table holding one stays
/// writable, because the writer builds its Arrow columns from the table's own
/// schema rather than from `expected`. Rejecting it would strand the sink.
///
/// NOTE: the tolerance keys on the Iceberg types alone, so it also accepts a
/// `fixed[16]` column where the relation has `text`. Such a table fails on the
/// first row written instead of here. Only a table created outside Materialize
/// can be in that state, since the sink never creates one.
///
/// Field IDs are not checked as Materialize may generate them differently than
/// the catalog (i.e., DFS vs BFS for nested types), which could result in
/// failures on sink restart.
fn schema_mismatch(current: &Schema, expected: &Schema) -> Option<String> {
    struct_mismatch(None, current.as_struct(), expected.as_struct())
}

fn struct_mismatch(
    parent: Option<&str>,
    current: &StructType,
    expected: &StructType,
) -> Option<String> {
    let (current, expected) = (current.fields(), expected.fields());
    // An added or removed field shifts every later position, so name it before
    // comparing by position.
    let names = |fields: &[NestedFieldRef]| -> BTreeSet<String> {
        fields.iter().map(|field| field.name.clone()).collect()
    };
    let (current_names, expected_names) = (names(current), names(expected));
    if let Some(missing) = expected
        .iter()
        .find(|field| !current_names.contains(&field.name))
    {
        return Some(format!(
            "the table is missing `{}`",
            field_path(parent, &missing.name)
        ));
    }
    if let Some(extra) = current
        .iter()
        .find(|field| !expected_names.contains(&field.name))
    {
        return Some(format!(
            "the table has an extra field `{}`",
            field_path(parent, &extra.name)
        ));
    }
    // Both sides hold the same names, and `Schema::build` rejects duplicates, so
    // they have the same length.
    std::iter::zip(current, expected).find_map(|(current_field, expected_field)| {
        field_mismatch(parent, current_field, expected_field)
    })
}

fn field_mismatch(
    parent: Option<&str>,
    current: &NestedField,
    expected: &NestedField,
) -> Option<String> {
    let path = field_path(parent, &expected.name);
    if current.name != expected.name {
        return Some(format!(
            "the table has `{}` where `{path}` is expected",
            field_path(parent, &current.name)
        ));
    }
    if current.required != expected.required {
        let nullability = |required| if required { "required" } else { "optional" };
        return Some(format!(
            "`{path}` is {} in the table but {} in the sink",
            nullability(current.required),
            nullability(expected.required)
        ));
    }
    match (&*current.field_type, &*expected.field_type) {
        // A uuid column written before uuids became strings.
        (Type::Primitive(PrimitiveType::Fixed(16)), Type::Primitive(PrimitiveType::String)) => None,
        (Type::Struct(current_struct), Type::Struct(expected_struct)) => {
            struct_mismatch(Some(&path), current_struct, expected_struct)
        }
        (Type::List(current_list), Type::List(expected_list)) => field_mismatch(
            Some(&path),
            &current_list.element_field,
            &expected_list.element_field,
        ),
        (Type::Map(current_map), Type::Map(expected_map)) => {
            let parent = Some(path.as_str());
            field_mismatch(parent, &current_map.key_field, &expected_map.key_field).or_else(|| {
                field_mismatch(parent, &current_map.value_field, &expected_map.value_field)
            })
        }
        (current_type, expected_type) if current_type == expected_type => None,
        (current_type, expected_type) => Some(format!(
            "`{path}` has type {} in the table but {} in the sink",
            type_name(current_type),
            type_name(expected_type)
        )),
    }
}

fn field_path(parent: Option<&str>, name: &str) -> String {
    match parent {
        Some(parent) => format!("{parent}.{name}"),
        None => name.to_string(),
    }
}

/// A primitive's full name, but only the kind of a nested type, whose full
/// name would spell out its whole subtree.
fn type_name(ty: &Type) -> String {
    match ty {
        Type::Primitive(primitive) => primitive.to_string(),
        Type::Struct(_) => "struct".to_string(),
        Type::List(_) => "list".to_string(),
        Type::Map(_) => "map".to_string(),
    }
}

/// An error a restart cannot clear, so the sink stalls without restarting until a user intervenes.
#[derive(Debug, thiserror::Error)]
enum StallingError {
    #[error("Iceberg table '{table_name}' schema does not match expected schema: {mismatch}")]
    SchemaMismatch {
        table_name: String,
        mismatch: String,
    },
    #[error("{0}")]
    Overcompacted(String),
    #[error(
        "Fenced off by newer sink version: resume_version {resume_version}, sink_version {sink_version}"
    )]
    FencedAtStartup {
        resume_version: u64,
        sink_version: u64,
    },
    #[error(
        "Iceberg table '{table}' has been modified by another writer with version \
         {writer_version}. Current sink version: {sink_version}. Frontiers may be out of sync, \
         aborting to avoid data loss."
    )]
    FencedAtCommit {
        table: String,
        writer_version: u64,
        sink_version: u64,
    },
    #[error(
        "Iceberg table is in an inconsistent state: snapshot {snapshot_id} has operation \
         '{operation}' but is missing 'mz-frontier' property. Schema or partition spec evolution \
         is not supported."
    )]
    MissingFrontier { snapshot_id: i64, operation: String },
    #[error("Failed to parse {property} from snapshot properties")]
    InvalidSnapshotProperty {
        property: &'static str,
        #[source]
        source: anyhow::Error,
    },
    #[error(transparent)]
    InvalidSchema(anyhow::Error),
    #[error("Iceberg sink requires key columns for equality deletes")]
    MissingKey,
}

/// The status an operator reports for `error`.
fn error_status(error: &anyhow::Error) -> HealthStatusMessage {
    let message = format!("{}", error.display_with_causes());
    let update = if error.is::<StallingError>() {
        HealthStatusUpdate::suspending(message, None)
    } else {
        HealthStatusUpdate::halting(message, None)
    };
    HealthStatusMessage {
        id: None,
        update,
        namespace: StatusNamespace::Iceberg,
    }
}

/// Load an existing Iceberg table or create it if it doesn't exist.
async fn load_or_create_table(
    catalog: &dyn Catalog,
    namespace: String,
    table_name: String,
    schema: &Schema,
) -> anyhow::Result<iceberg::table::Table> {
    let namespace_ident = NamespaceIdent::new(namespace.clone());
    let table_ident = TableIdent::new(namespace_ident.clone(), table_name.clone());

    // Try to load the table first
    match catalog.load_table(&table_ident).await {
        Ok(table) => {
            // Table exists, return it
            // TODO: Add proper schema evolution/validation to ensure compatibility
            let current_schema = table.metadata().current_schema();
            if let Some(mismatch) = schema_mismatch(current_schema, schema) {
                return Err(StallingError::SchemaMismatch {
                    table_name,
                    mismatch,
                }
                .into());
            }
            Ok(table)
        }
        Err(err) => {
            if matches!(err.kind(), ErrorKind::TableNotFound { .. })
                || err
                    .message()
                    .contains("Tried to load a table that does not exist")
            {
                // Table doesn't exist, create it
                // Note: location is not specified, letting the catalog determine the default location
                // based on its warehouse configuration
                let table_creation = TableCreation::builder()
                    .name(table_name.clone())
                    .schema(schema.clone())
                    // Use unpartitioned spec by default
                    // TODO: Consider making partition spec configurable
                    // .partition_spec(UnboundPartitionSpec::builder().build())
                    .build();

                catalog
                    .create_table(&namespace_ident, table_creation)
                    .await
                    .with_context(|| {
                        format!(
                            "Failed to create Iceberg table '{}' in namespace '{}'",
                            table_name, namespace
                        )
                    })
            } else {
                // Some other error occurred
                Err(err).context("Failed to load Iceberg table")
            }
        }
    }
}

/// Find the most recent Materialize frontier from Iceberg snapshots.
/// Returns: (frontier, sink id, sink version)
///
/// We store the frontier in snapshot metadata to track where we left off after restarts.
/// Snapshots with operation="replace" (compactions) don't have our metadata and are skipped.
/// The input slice will be sorted by sequence number in descending order.
fn retrieve_upper_from_snapshots(
    snapshots: &mut [Arc<Snapshot>],
) -> Result<Option<(Antichain<Timestamp>, GlobalId, u64)>, StallingError> {
    fn invalid_property<E: Into<anyhow::Error>>(
        property: &'static str,
    ) -> impl FnOnce(E) -> StallingError {
        move |source| StallingError::InvalidSnapshotProperty {
            property,
            source: source.into(),
        }
    }

    snapshots.sort_by(|a, b| Ord::cmp(&b.sequence_number(), &a.sequence_number()));

    for snapshot in snapshots {
        let props = &snapshot.summary().additional_properties;
        if let (Some(frontier_json), Some(sink_id_str), Some(sink_version_str)) = (
            props.get("mz-frontier"),
            props.get("mz-sink-id"),
            props.get("mz-sink-version"),
        ) {
            let frontier: Vec<Timestamp> =
                serde_json::from_str(frontier_json).map_err(invalid_property("mz-frontier"))?;
            let frontier = Antichain::from_iter(frontier);

            let sink_id = sink_id_str
                .parse::<GlobalId>()
                .map_err(invalid_property("mz-sink-id"))?;

            let sink_version = sink_version_str
                .parse::<u64>()
                .map_err(invalid_property("mz-sink-version"))?;

            return Ok(Some((frontier, sink_id, sink_version)));
        }
        if snapshot.summary().operation.as_str() != "replace" {
            // This is a bad heuristic, but we have no real other way to identify compactions
            // right now other than assume they will be the only operation writing "replace" operations.
            // That means if we find a snapshot with some other operation, but no mz-frontier, we are in an
            // inconsistent state and have to error out.
            return Err(StallingError::MissingFrontier {
                snapshot_id: snapshot.snapshot_id(),
                operation: snapshot.summary().operation.as_str().to_string(),
            });
        }
    }

    Ok(None)
}

/// Convert a Materialize RelationDesc into Arrow and Iceberg schemas.
///
/// Returns a tuple of:
/// - The Arrow schema (with field IDs and Iceberg-compatible types) for writing Parquet files
/// - The Iceberg schema for table creation/validation
///
/// Iceberg doesn't support unsigned integer types, so we use `iceberg_type_overrides`
/// to map them to compatible types (e.g., UInt64 -> Decimal128(20,0)). The ArrowBuilder
/// handles the cross-type conversion (Datum::UInt64 -> Decimal128Builder) automatically.
fn relation_desc_to_iceberg_schema(
    desc: &mz_repr::RelationDesc,
) -> anyhow::Result<(ArrowSchema, SchemaRef)> {
    let arrow_schema =
        mz_arrow_util::builder::desc_to_schema_with_overrides(desc, iceberg_type_overrides)
            .context("Failed to convert RelationDesc to Iceberg-compatible Arrow schema")?;

    let arrow_schema_with_ids = add_field_ids_to_arrow_schema(arrow_schema);

    let iceberg_schema = arrow_schema_to_schema_auto_assign_ids(&arrow_schema_with_ids)
        .context("Failed to convert Arrow schema to Iceberg schema")?;

    Ok((arrow_schema_with_ids, Arc::new(iceberg_schema)))
}

/// Resolve Materialize key column indexes to Iceberg top-level field IDs.
///
/// Iceberg field IDs are assigned recursively, so a top-level column's field ID
/// is not necessarily `column_index + 1` once nested fields are present.
fn equality_ids_for_indices(
    current_schema: &Schema,
    materialize_arrow_schema: &ArrowSchema,
    equality_indices: &[usize],
) -> anyhow::Result<Vec<i32>> {
    let top_level_fields = current_schema.as_struct();

    equality_indices
        .iter()
        .map(|index| {
            let mz_field = materialize_arrow_schema
                .fields()
                .get(*index)
                .with_context(|| format!("Equality delete key index {index} is out of bounds"))?;
            let field_name = mz_field.name();
            let iceberg_field = top_level_fields
                .field_by_name(field_name)
                .with_context(|| {
                    format!(
                        "Equality delete key column '{}' not found in Iceberg table schema",
                        field_name
                    )
                })?;
            Ok(iceberg_field.id)
        })
        .collect()
}

/// Build a new Arrow schema by adding an __op column to the existing schema.
fn build_schema_with_op_column(schema: &ArrowSchema) -> ArrowSchema {
    let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new("__op", DataType::Int32, false)));
    ArrowSchema::new(fields)
}

/// Build a new Arrow schema by appending `_mz_diff` (Int32) and `_mz_timestamp` (Int64) columns.
/// These are user-visible Iceberg columns written in append mode. Parquet field IDs are
/// assigned sequentially after the existing maximum field ID so the extended schema can
/// be converted to a valid Iceberg schema via `arrow_schema_to_schema`.
#[allow(clippy::disallowed_types)]
fn build_schema_with_append_columns(schema: &ArrowSchema) -> ArrowSchema {
    use mz_storage_types::sinks::{ICEBERG_APPEND_DIFF_COLUMN, ICEBERG_APPEND_TIMESTAMP_COLUMN};
    let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(
        ICEBERG_APPEND_DIFF_COLUMN,
        DataType::Int32,
        false,
    )));
    fields.push(Arc::new(Field::new(
        ICEBERG_APPEND_TIMESTAMP_COLUMN,
        DataType::Int64,
        false,
    )));

    add_field_ids_to_arrow_schema(ArrowSchema::new(fields).with_metadata(schema.metadata().clone()))
}

/// Generate time-based batch boundaries for grouping writes into Iceberg snapshots.
/// Batches are minted with configurable windows to balance write efficiency with latency.
/// We maintain a sliding window of future batch descriptions so writers can start
/// processing data even while earlier batches are still being written.
fn mint_batch_descriptions<'scope>(
    name: String,
    sink_id: GlobalId,
    input: SinkBatchStream<'scope>,
    sink: &StorageSinkDesc<CollectionMetadata, Timestamp>,
    connection: IcebergSinkConnection,
    storage_configuration: StorageConfiguration,
    initial_schema: SchemaRef,
) -> (
    StreamVec<'scope, Timestamp, (Antichain<Timestamp>, Antichain<Timestamp>)>,
    StreamVec<'scope, Timestamp, Infallible>,
    StreamVec<'scope, Timestamp, HealthStatusMessage>,
    PressOnDropButton,
) {
    let scope = input.scope();
    let name_for_error = name.clone();
    let name_for_logging = name.clone();
    let mut builder = OperatorBuilder::new(name, scope.clone());
    let sink_version = sink.version;

    let hashed_id = sink_id.hashed();
    let is_active_worker = usize::cast_from(hashed_id) % scope.peers() == scope.index();
    let (_, table_ready_stream) = builder.new_output::<CapacityContainerBuilder<Vec<_>>>();
    let (batch_desc_output, batch_desc_stream) =
        builder.new_output::<CapacityContainerBuilder<Vec<_>>>();
    let mut input = builder.new_input_for(input, Pipeline, &batch_desc_output);

    let as_of = sink.as_of.clone();
    let commit_interval = sink
        .commit_interval
        .expect("the planner should have enforced this")
        .clone();

    let (button, errors): (_, StreamVec<'scope, Timestamp, Rc<anyhow::Error>>) =
        builder.build_fallible(move |caps| {
        Box::pin(async move {
            let [table_ready_capset, capset]: &mut [_; 2] = caps.try_into().unwrap();

            if !is_active_worker {
                // Only the active worker mints batch descriptions.
                return Ok(());
            }

            fail::fail_point!("iceberg_sink_creation_error", |_| Err(anyhow::anyhow!(
                "synthetic error"
            )));

            let table_ident = TableIdent::new(
                NamespaceIdent::new(connection.namespace.clone()),
                connection.table.clone(),
            );
            let catalog = connection
                .catalog_connection
                .connect(&storage_configuration, InTask::Yes, Some(&table_ident))
                .await
                .with_context(|| {
                    format!(
                        "Failed to connect to Iceberg catalog '{}' for table '{}.{}'",
                        connection.catalog_connection.uri, connection.namespace, connection.table
                    )
                })?;

            let table = load_or_create_table(
                catalog.as_ref(),
                connection.namespace.clone(),
                connection.table.clone(),
                initial_schema.as_ref(),
            )
            .await?;
            debug!(
                ?sink_id,
                %name_for_logging,
                namespace = %connection.namespace,
                table = %connection.table,
                "iceberg mint loaded/created table"
            );

            *table_ready_capset = CapabilitySet::new();

            let mut snapshots: Vec<_> = table.metadata().snapshots().cloned().collect();
            let resume = retrieve_upper_from_snapshots(&mut snapshots)?;
            let (resume_upper, resume_version) = match resume {
                Some((f, _, v)) => (f, v),
                None => (Antichain::from_elem(Timestamp::minimum()), 0),
            };
            debug!(
                ?sink_id,
                %name_for_logging,
                resume_upper = %resume_upper.pretty(),
                resume_version,
                as_of = %as_of.pretty(),
                "iceberg mint resume position loaded"
            );

            // The input has overcompacted if
            let overcompacted =
                // ..we have made some progress in the past
                *resume_upper != [Timestamp::minimum()] &&
                // ..but the since frontier is now beyond that
                PartialOrder::less_than(&resume_upper, &as_of);

            if overcompacted {
                // The resume upper is read from the table's snapshots regardless of which
                // sink wrote them, so recreating the sink against the same table fails again.
                let err = super::overcompacted_error(
                    &name_for_error,
                    &as_of,
                    &resume_upper,
                    "drop the Iceberg table and recreate the sink",
                );
                return Err(StallingError::Overcompacted(err).into());
            };

            if resume_version > sink_version {
                return Err(StallingError::FencedAtStartup {
                    resume_version,
                    sink_version,
                }
                .into());
            }

            let mut initialized = false;
            let mut observed_frontier;
            // Track minted batches to maintain a sliding window of open batch descriptions.
            // This is needed to know when to retire old batches and mint new ones.
            // It's "sortedness" is derived from the monotonicity of batch descriptions,
            // and the fact that we only ever push new descriptions to the back and pop from the front.
            let mut minted_batches = VecDeque::new();

            // Once we start seeing new data, we'll roll everything into a single catch-up commit
            // before beginning the steady state commit interval.
            let catchup_start = if *resume_upper == [Timestamp::minimum()] {
                // If we're hydrating from a source snapshot, we immediately emit the snapshot's batch description.
                let batch_upper = Antichain::from_elem(
                    as_of.as_option().expect("as_of not empty").step_forward());
                let batch = (as_of.clone(), batch_upper.clone());
                minted_batches.push_back(batch.clone());
                batch_desc_output.give(&capset[0], batch);
                capset.downgrade(batch_upper.clone());

                // The "catch-up" batch starts at the end of the snapshot batch.
                batch_upper
            } else {
                // If we're resuming, the "catch-up" batch starts at the start of data, i.e. resume_upper.
                resume_upper.clone()
            };

            loop {
                if let Some(event) = input.next().await {
                    match event {
                        Event::Data(_, _) => continue,
                        Event::Progress(frontier) => {
                            observed_frontier = frontier;
                        }
                    }
                } else {
                    return Ok(());
                }

                if !initialized {
                    if observed_frontier.is_empty() {
                        // Bounded inputs can close (frontier becomes empty) before we finish
                        // initialization. For example, a loadgen source configured for a finite
                        // dataset may emit all rows at time t and then immediately close.
                        // Mint one final batch with an empty upper. The input is closed, so
                        // that batch covers all remaining data on every worker, and committing
                        // it records the sink as complete.
                        if catchup_start.is_empty() {
                            // A previous incarnation already committed through the empty
                            // frontier. Nothing left to do.
                            return Ok(());
                        }
                        debug!(
                            ?sink_id,
                            %name_for_logging,
                            batch_lower = %catchup_start.pretty(),
                            "iceberg mint input closed before initialization; minting final batch"
                        );
                        let batch = (catchup_start.clone(), Antichain::new());
                        batch_desc_output.give(&capset[0], batch);
                        return Ok(());
                    }

                    // Don't make empty commits while we wait ^for the first data to be ready.
                    // (^for the frontier to indicate there _could_ be data ready)
                    if !PartialOrder::less_than(&catchup_start, &observed_frontier)
                    {
                        continue;
                    }

                    let mut batch_descriptions = vec![];
                    let mut current_upper = observed_frontier.clone();
                    let current_upper_ts = observed_frontier.as_option().expect("frontier not empty").clone();
                    debug!(
                        ?sink_id,
                        %name_for_logging,
                        batch_lower = %catchup_start.pretty(),
                        current_upper = %current_upper.pretty(),
                        "iceberg mint initializing (catch-up batch)"
                    );
                    debug!(
                        "{}: creating catch-up batch [{}, {})",
                        name_for_logging,
                        catchup_start.pretty(),
                        current_upper.pretty()
                    );
                    batch_descriptions.push((catchup_start.clone(), current_upper.clone()));

                    // Mint initial future batch descriptions at configurable intervals
                    for i in 1..INITIAL_DESCRIPTIONS_TO_MINT {
                        let duration_millis = commit_interval.as_millis()
                            .checked_mul(u128::from(i))
                            .expect("commit interval multiplication overflow");
                        let duration_ts = Timestamp::new(
                            u64::try_from(duration_millis)
                                .expect("commit interval too large for u64"),
                        );
                        let desired_batch_upper = Antichain::from_elem(
                            current_upper_ts.step_forward_by(&duration_ts),
                        );

                        let batch_description =
                            (current_upper.clone(), desired_batch_upper.clone());
                        debug!(
                            "{}: minting future batch {}/{} [{}, {})",
                            name_for_logging,
                            i,
                            INITIAL_DESCRIPTIONS_TO_MINT,
                            current_upper.pretty(),
                            desired_batch_upper.pretty()
                        );
                        current_upper = batch_description.1.clone();
                        batch_descriptions.push(batch_description);
                    }

                    minted_batches.extend(batch_descriptions.clone());

                    for desc in batch_descriptions {
                        batch_desc_output.give(&capset[0], desc);
                    }

                    capset.downgrade(current_upper);

                    initialized = true;
                } else {
                    if observed_frontier.is_empty() {
                        // We're done!
                        return Ok(());
                    }
                    // Maintain a sliding window: when the oldest batch becomes ready, retire it
                    // and mint a new future batch to keep the pipeline full
                    while let Some(oldest_desc) = minted_batches.front() {
                        let oldest_upper = &oldest_desc.1;
                        if !PartialOrder::less_equal(oldest_upper, &observed_frontier) {
                            break;
                        }

                        let newest_upper = minted_batches.back().unwrap().1.clone();
                        let new_lower = newest_upper.clone();
                        let duration_ts = Timestamp::new(commit_interval.as_millis()
                            .try_into()
                            .expect("commit interval too large for u64"));
                        let new_upper = Antichain::from_elem(newest_upper
                            .as_option()
                            .unwrap()
                            .step_forward_by(&duration_ts));

                        let new_batch_description = (new_lower.clone(), new_upper.clone());
                        minted_batches.pop_front();
                        minted_batches.push_back(new_batch_description.clone());

                        batch_desc_output.give(&capset[0], new_batch_description);

                        capset.downgrade(new_upper);
                    }
                }
            }
        })
    });

    let statuses = errors.map(|error| error_status(&error));
    (
        batch_desc_stream,
        table_ready_stream,
        statuses,
        button.press_on_drop(),
    )
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(try_from = "AvroDataFile", into = "AvroDataFile")]
struct SerializableDataFile {
    pub data_file: DataFile,
    pub schema: Schema,
}

/// A wrapper around Iceberg's DataFile that implements Serialize and Deserialize.
/// This is slightly complicated by the fact that Iceberg's DataFile doesn't implement
/// these traits directly, so we serialize to/from Avro bytes (which Iceberg supports natively).
/// The avro ser(de) also requires the Iceberg schema to be provided, so we include that as well.
/// It is distinctly possible that this is overkill, but it avoids re-implementing
/// Iceberg's serialization logic here.
/// If at some point this becomes a serious overhead, we can revisit this decision.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct AvroDataFile {
    pub data_file: Vec<u8>,
    /// Schema serialized as JSON bytes to avoid bincode issues with HashMap
    pub schema: Vec<u8>,
}

impl From<SerializableDataFile> for AvroDataFile {
    fn from(value: SerializableDataFile) -> Self {
        let mut data_file = Vec::new();
        write_data_files_to_avro(
            &mut data_file,
            [value.data_file],
            &StructType::new(vec![]),
            FormatVersion::V2,
        )
        .expect("serialization into buffer");
        let schema = serde_json::to_vec(&value.schema).expect("schema serialization");
        AvroDataFile { data_file, schema }
    }
}

impl TryFrom<AvroDataFile> for SerializableDataFile {
    type Error = String;

    fn try_from(value: AvroDataFile) -> Result<Self, Self::Error> {
        let schema: Schema = serde_json::from_slice(&value.schema)
            .map_err(|e| format!("Failed to deserialize schema: {}", e))?;
        let data_files = read_data_files_from_avro(
            &mut &*value.data_file,
            &schema,
            0,
            &StructType::new(vec![]),
            FormatVersion::V2,
        )
        .map_err_to_string_with_causes()?;
        let Some(data_file) = data_files.into_iter().next() else {
            return Err("No DataFile found in Avro data".into());
        };
        Ok(SerializableDataFile { data_file, schema })
    }
}

/// A DataFile along with its associated batch description (lower and upper bounds).
#[derive(Clone, Debug, Serialize, Deserialize)]
struct BoundedDataFile {
    pub data_file: SerializableDataFile,
    pub batch_desc: (Antichain<Timestamp>, Antichain<Timestamp>),
}

impl BoundedDataFile {
    pub fn new(
        file: DataFile,
        schema: Schema,
        batch_desc: (Antichain<Timestamp>, Antichain<Timestamp>),
    ) -> Self {
        Self {
            data_file: SerializableDataFile {
                data_file: file,
                schema,
            },
            batch_desc,
        }
    }

    pub fn batch_desc(&self) -> &(Antichain<Timestamp>, Antichain<Timestamp>) {
        &self.batch_desc
    }

    pub fn data_file(&self) -> &DataFile {
        &self.data_file.data_file
    }

    pub fn into_data_file(self) -> DataFile {
        self.data_file.data_file
    }
}

/// A set of DataFiles along with their associated batch descriptions.
#[derive(Clone, Debug, Default)]
struct BoundedDataFileSet {
    pub data_files: Vec<BoundedDataFile>,
}

/// Returns the base location for the table's data files, with no trailing separator.
///
/// `configured_path` is the catalog's `write.data.path`, or `write.folder-storage.path` where
/// only the older property is set. `location` is the table's own location, used when the catalog
/// configures neither.
///
/// The result never ends in `/`. Callers join it with a `/` and a file name, and the joined URI
/// is what lands in the manifest, so a separator left on the end here produces a manifest entry
/// naming an object that was never written.
fn data_file_location(configured_path: Option<&str>, location: &str) -> String {
    // Both properties may legally end in `/`. `DefaultLocationGenerator` stores the value
    // verbatim and `generate_location` appends `/` plus the file name, so `s3://b/t/data/`
    // yields `s3://b/t/data//f.parquet`. OpenDAL collapses the `//` when it writes the object,
    // but the Parquet writer copies the unnormalized URI into the `DataFile`, leaving the
    // manifest pointing at a key that does not exist and the table unreadable to anyone else.
    // The reference Iceberg location provider strips them for this reason.
    if let Some(path) = configured_path {
        return path.trim_end_matches('/').to_string();
    }

    // WORKAROUND: S3 Tables catalog incorrectly sets location to the metadata file path
    // instead of the warehouse root. Strip off the /metadata/*.metadata.json suffix. No
    // clear way to detect this properly right now, so we use heuristics.
    let corrected_location = match location.rsplit_once("/metadata/") {
        Some((a, b)) if b.ends_with(".metadata.json") => a,
        _ => location,
    };
    // Trimmed before the join, not after, or a location ending in `/` moves the doubled
    // separator into the middle of the URI where a trailing trim cannot reach it.
    format!("{}/data", corrected_location.trim_end_matches('/'))
}

/// Construct the envelope-specific closures that [`write_data_files`] needs.
///
/// Write rows into Parquet data files bounded by batch descriptions.
/// Rows are matched to batches by timestamp; if a batch description hasn't arrived yet,
/// rows are stashed until it does. This allows batches to be minted ahead of data arrival.
fn write_data_files<'scope, H: EnvelopeHandler + 'static>(
    name: String,
    input: SinkBatchStream<'scope>,
    batch_desc_input: StreamVec<'scope, Timestamp, (Antichain<Timestamp>, Antichain<Timestamp>)>,
    table_ready_stream: StreamVec<'scope, Timestamp, Infallible>,
    sink_id: GlobalId,
    from_id: GlobalId,
    key_is_synthetic: bool,
    as_of: Antichain<Timestamp>,
    encoding: ArrowEncoding,
    connection: IcebergSinkConnection,
    storage_configuration: StorageConfiguration,
    materialize_arrow_schema: Arc<ArrowSchema>,
    metrics: Arc<IcebergSinkMetrics>,
    statistics: SinkStatistics,
) -> (
    StreamVec<'scope, Timestamp, BoundedDataFile>,
    StreamVec<'scope, Timestamp, HealthStatusMessage>,
    PressOnDropButton,
) {
    let scope = input.scope();
    let name_for_logging = name.clone();
    let mut builder = OperatorBuilder::new(name, scope.clone());

    let (output, output_stream) = builder.new_output::<CapacityContainerBuilder<_>>();

    let mut table_ready_input = builder.new_disconnected_input(table_ready_stream, Pipeline);
    let mut batch_desc_input =
        builder.new_input_for(batch_desc_input.broadcast(), Pipeline, &output);
    let mut input = builder.new_disconnected_input(input, Pipeline);

    let (button, errors): (_, StreamVec<'scope, Timestamp, Rc<anyhow::Error>>) = builder
        .build_fallible(move |caps| {
            Box::pin(async move {
                let [capset]: &mut [_; 1] = caps.try_into().unwrap();
                let namespace_ident = NamespaceIdent::new(connection.namespace.clone());
                let table_ident = TableIdent::new(namespace_ident, connection.table.clone());
                let catalog = connection
                    .catalog_connection
                    .connect(&storage_configuration, InTask::Yes, Some(&table_ident))
                    .await
                    .with_context(|| {
                        format!(
                            "Failed to connect to Iceberg catalog '{}' for table '{}.{}'",
                            connection.catalog_connection.uri,
                            connection.namespace,
                            connection.table
                        )
                    })?;

                while let Some(_) = table_ready_input.next().await {
                    // Wait for table to be ready
                }
                let table = catalog.load_table(&table_ident).await.with_context(|| {
                    format!(
                        "Failed to load Iceberg table '{}.{}' in write_data_files operator",
                        connection.namespace, connection.table
                    )
                })?;

                let table_metadata = table.metadata().clone();
                let current_schema = Arc::clone(table_metadata.current_schema());

                // Merge Materialize extension metadata into the Iceberg schema.
                // We need extension metadata for ArrowBuilder to work correctly (it uses
                // extension names to know how to handle different types like records vs arrays).
                let arrow_schema = Arc::new(
                    merge_materialize_metadata_into_iceberg_schema(
                        materialize_arrow_schema.as_ref(),
                        current_schema.as_ref(),
                    )
                    .context("Failed to merge Materialize metadata into Iceberg schema")
                    .map_err(StallingError::InvalidSchema)?,
                );

                // A catalog that manages where data files live advertises it through
                // `write.data.path`. Honor it: catalogs backing an Iceberg table with
                // their own storage layout reject a commit whose data files sit outside
                // that path. Unity Catalog, for one, has to register the files in the
                // Delta log that actually backs the table, and answers a commit
                // referencing files under `<location>/data` with a 500.
                //
                // `DefaultLocationGenerator::new` reads these same properties, but its
                // fallback misses the S3 Tables correction, so choose explicitly.
                let properties = table_metadata.properties();
                let configured_path = properties
                    .get("write.data.path")
                    .or_else(|| properties.get("write.folder-storage.path"));
                let data_location = data_file_location(
                    configured_path.map(String::as_str),
                    table_metadata.location(),
                );
                debug!(%data_location, "iceberg sink data file location");
                let location_generator =
                    DefaultLocationGenerator::with_data_location(data_location);

                // Add a unique suffix to avoid filename collisions across restarts and workers
                let unique_suffix = format!("-{}", uuid::Uuid::new_v4());
                let file_name_generator = DefaultFileNameGenerator::new(
                    PARQUET_FILE_PREFIX.to_string(),
                    Some(unique_suffix),
                    iceberg::spec::DataFileFormat::Parquet,
                );

                let file_io = table.file_io().clone();

                // With several row groups a file can get wrong bounds (apache/iceberg-rust#3536).
                let writer_properties = WriterProperties::builder()
                    .set_max_row_group_row_count(None)
                    .build();

                let ctx = WriterContext {
                    arrow_schema,
                    current_schema: Arc::clone(&current_schema),
                    file_io,
                    location_generator,
                    file_name_generator,
                    writer_properties,
                    encoding,
                };
                let handler = H::new(ctx, &connection, &materialize_arrow_schema)?;
                // Empty between `write_rows` calls.
                let mut row_batch = handler.new_row_batch();
                let mut pk_warner =
                    (!key_is_synthetic).then(|| PkViolationWarner::new(sink_id, from_id));

                // Rows can arrive before their batch description due to dataflow parallelism.
                // Stash them until we know which batch they belong to.
                // Keyed by the lower bound (per arrangement batch) of the rows.
                let mut stashed_rows: VecDeque<Span<Timestamp, ArcBatch<OrdValBatch<_>>>> =
                    VecDeque::new();

                // Track batches currently being written. When a row arrives, we check if it belongs
                // to an in-flight batch. When frontiers advance to a batch's upper, we close the
                // writer and emit its data files downstream.
                let mut in_flight_batches: VecDeque<(
                    (Antichain<Timestamp>, Antichain<Timestamp>),
                    Box<dyn IcebergWriter>,
                )> = VecDeque::new();

                // The bounds of the most recently received batch description and input batch.
                // `with_ready_batches` relies on both inputs arriving in order and
                // non-overlapping. These track that invariant for the checks below.
                let mut last_batch_desc: Option<BatchDescription> = None;
                let mut last_input_bounds: Option<(Antichain<Timestamp>, Antichain<Timestamp>)> =
                    None;

                let mut batch_description_frontier = Antichain::from_elem(Timestamp::minimum());
                let mut input_frontier = Antichain::from_elem(Timestamp::minimum());

                while !(batch_description_frontier.is_empty() && input_frontier.is_empty()) {
                    tokio::select! {
                        _ = batch_desc_input.ready() => {},
                        _ = input.ready() => {}
                    }

                    // Operator Recipe Step 1: Read all the input.

                    // Read all the incoming batch descriptions.
                    while let Some(event) = batch_desc_input.next_sync() {
                        match event {
                            Event::Data(_cap, data) => {
                                for batch_desc in data {
                                    let (lower, upper) = &batch_desc;

                                    if let Some((prev_lower, prev_upper)) = last_batch_desc.as_ref()
                                    {
                                        if prev_upper != lower {
                                            anyhow::bail!(
                                                "batch descriptions must arrive in order, non-overlapping, \
                                                and without gaps: previous [{}, {}), new [{}, {})",
                                                prev_lower.pretty(),
                                                prev_upper.pretty(),
                                                lower.pretty(),
                                                upper.pretty(),
                                            );
                                        }
                                    }
                                    last_batch_desc = Some(batch_desc.clone());

                                    // Disable seen_rows tracking for snapshot batch to save memory
                                    let is_snapshot = lower == &as_of;
                                    debug!(
                                        "{}: received batch description [{}, {}), snapshot={}",
                                        name_for_logging,
                                        lower.pretty(),
                                        upper.pretty(),
                                        is_snapshot
                                    );
                                    let batch_writer = handler.create_writer(is_snapshot).await?;
                                    in_flight_batches.push_back((batch_desc.clone(), batch_writer));
                                }
                            }
                            Event::Progress(frontier) => {
                                batch_description_frontier = frontier;
                            }
                        }
                    }

                    // Read all the incoming (arrangement batches of) rows.
                    while let Some(event) = input.next_sync() {
                        match event {
                            Event::Data(_cap, data) => {
                                for rows in &data {
                                    if let Some((prev_lower, prev_upper)) =
                                        last_input_bounds.as_ref()
                                    {
                                        // If the collection doesn't change and the frontier advances,
                                        // we can (correctly) observe gaps between input batches.
                                        // This differs from output batch descriptions, which are constructed without gaps.
                                        if !PartialOrder::less_equal(prev_upper, rows.lower()) {
                                            anyhow::bail!(
                                                "input batches must arrive in order and \
                                                non-overlapping: previous [{}, {}), new [{}, {})",
                                                prev_lower.pretty(),
                                                prev_upper.pretty(),
                                                rows.lower().pretty(),
                                                rows.upper().pretty(),
                                            );
                                        }
                                    }
                                    last_input_bounds =
                                        Some((rows.lower().clone(), rows.upper().clone()));

                                    stashed_rows.push_back(rows.clone());
                                }
                            }
                            Event::Progress(frontier) => {
                                input_frontier = frontier;
                            }
                        }
                    }

                    metrics.stashed_rows.set(u64::cast_from(
                        stashed_rows
                            .iter()
                            .map(|rows| rows.inner.as_ref().map_or(0, |b| b.len()))
                            .sum::<usize>(),
                    ));

                    // Operator Recipe Steps 2-4: Consult frontiers. Plan work. Do all the work.

                    // Report staged messages periodically during writes so progress is
                    // visible while a large batch is still open.
                    let mut staged_messages_since_flush: u64 = 0;

                    // How to write rows from a(n arrangement) batch into a(n Iceberg) batch.
                    let write_rows = async |rows: &Span<Timestamp, ArcBatch<OrdValBatch<_>>>,
                                            (lower, upper): BatchDescription,
                                            batch_writer: &mut Box<dyn IcebergWriter>|
                           -> Result<(), anyhow::Error> {
                        // A span with no updates has no rows to write.
                        let Some(rows) = &rows.inner else {
                            return Ok(());
                        };
                        for_each_diff_pair_async(
                            rows,
                            Some(lower),
                            Some(upper),
                            async |key, time, diff_pair| -> Result<(), anyhow::Error> {
                                if let Some(warner) = pk_warner.as_mut() {
                                    warner.observe(key, time);
                                }

                                staged_messages_since_flush +=
                                    row_batch.push(key, diff_pair, time, batch_writer).await?;
                                if staged_messages_since_flush >= 10_000 {
                                    statistics.inc_messages_staged_by(staged_messages_since_flush);
                                    staged_messages_since_flush = 0;
                                }
                                Ok(())
                            },
                        )
                        .await?;
                        // The next rows may belong to another writer, and the caller may
                        // close this one as soon as we return. The next span may also repeat
                        // keys of this one, which `push` expects consecutively.
                        staged_messages_since_flush += row_batch.flush(batch_writer).await?;
                        // Flush after each batch so the final `(key, time)` group of the walk is
                        // resolved immediately — a PK violation in the last group is otherwise held
                        // until more data arrives or the operator shuts down.
                        if let Some(warner) = pk_warner.as_mut() {
                            warner.flush();
                        }
                        Ok(())
                    };

                    // How to seal the data files for an Iceberg commit.
                    let close_batch = async |batch_desc: BatchDescription,
                                             batch_writer: &mut Box<dyn IcebergWriter>|
                           -> Result<(), anyhow::Error> {
                        let close_started_at = Instant::now();
                        let data_files = batch_writer.close().await;
                        metrics
                            .writer_close_duration_seconds
                            .observe(close_started_at.elapsed().as_secs_f64());
                        let data_files = data_files.context("Failed to close batch writer")?;
                        debug!(
                            "{}: closed batch [{}, {}), wrote {} files",
                            name_for_logging,
                            batch_desc.0.pretty(),
                            batch_desc.1.pretty(),
                            data_files.len()
                        );
                        for data_file in data_files {
                            match data_file.content_type() {
                                iceberg::spec::DataContentType::Data => {
                                    metrics.data_files_written.inc();
                                }
                                iceberg::spec::DataContentType::PositionDeletes
                                | iceberg::spec::DataContentType::EqualityDeletes => {
                                    metrics.delete_files_written.inc();
                                }
                            }
                            statistics.inc_bytes_staged_by(data_file.file_size_in_bytes());
                            let file = BoundedDataFile::new(
                                data_file,
                                current_schema.as_ref().clone(),
                                batch_desc.clone(),
                            );
                            output.give(&capset[0], file);
                        }

                        // Operator Recipe Step 5: Downgrade or drop capabilities.

                        capset.downgrade(batch_desc.1.clone());
                        Ok(())
                    };

                    // Write the rows and seal the data files.
                    with_ready_batches(
                        input_frontier.clone(),
                        &mut stashed_rows,
                        batch_description_frontier.clone(),
                        &mut in_flight_batches,
                        write_rows,
                        close_batch,
                    )
                    .await?;

                    if staged_messages_since_flush > 0 {
                        statistics.inc_messages_staged_by(staged_messages_since_flush);
                    }
                    metrics.stashed_rows.set(u64::cast_from(
                        stashed_rows
                            .iter()
                            .map(|rows| rows.inner.as_ref().map_or(0, |b| b.len()))
                            .sum::<usize>(),
                    ));
                }
                Ok(())
            })
        });

    let statuses = errors.map(|error| error_status(&error));
    (output_stream, statuses, button.press_on_drop())
}

/// The `[lower, upper)` frontier bounds of one Iceberg commit.
type BatchDescription = (Antichain<Timestamp>, Antichain<Timestamp>);

/// Write out as much of the input as we can.
///
/// Drop input batches when:
/// - their contents have all been written out
/// - no possible future output batch could need their contents
///
/// Close and drop output batches when:
/// - no possible future input batch could overlap with their time window
///
/// Invariant: We assume the batches in each stream (input vs output)
/// are in order and non-overlapping.
async fn with_ready_batches<L: Layout, W, Write, Close>(
    input_frontier: Antichain<Timestamp>,
    input_batches: &mut VecDeque<Span<Timestamp, ArcBatch<OrdValBatch<L>>>>,
    output_frontier: Antichain<Timestamp>,
    output_batches: &mut VecDeque<(BatchDescription, W)>,
    mut write_rows: Write,
    mut close_batch: Close,
) -> Result<(), anyhow::Error>
where
    L::TimeContainer: BatchContainer<Owned = Timestamp>,
    Write: AsyncFnMut(
        &Span<Timestamp, ArcBatch<OrdValBatch<L>>>,
        BatchDescription,
        &mut W,
    ) -> Result<(), anyhow::Error>,
    Close: AsyncFnMut(BatchDescription, &mut W) -> Result<(), anyhow::Error>,
{
    loop {
        {
            // Drop any input batches that fall below the lowest output batch.
            // No future output batch could need these inputs.
            let output_lower = output_batches
                .front()
                .map_or(&output_frontier, |((lower, _), _)| lower);
            while input_batches
                .pop_front_if(|rows| PartialOrder::less_equal(rows.upper(), output_lower))
                .is_some()
            {}
        }

        {
            // Close and drop any output batches that fall below the lowest input batch.
            // No future inputs can arrive for these batches.
            let input_lower = input_batches
                .front()
                .map_or(&input_frontier, |rows| rows.lower());
            while let Some((batch_desc, mut batch_writer)) =
                output_batches.pop_front_if(|((_, batch_upper), _)| {
                    PartialOrder::less_equal(batch_upper, input_lower)
                })
            {
                close_batch(batch_desc, &mut batch_writer).await?;
            }
        }

        let Some((batch_desc, batch_writer)) = output_batches.front_mut() else {
            // We're still waiting for descriptions of batches to write to.
            break;
        };

        let Some(rows) = input_batches.front() else {
            // We're still waiting for rows to write.
            break;
        };

        // If there were no overlap between the lowest input batch and the lowest output batch,
        // we'd have dropped the lower one already.
        // Since we still have both a lowest input batch and a lowest output batch,
        // there must be overlap.

        // Write (the relevant portion of) the lowest input batch to the lowest output batch.
        // Drop whichever one's "upper" comes first. If they end simultaneously, drop both.
        write_rows(rows, batch_desc.clone(), batch_writer).await?;
        let output_upper = batch_desc.1.clone();
        let rows_upper = rows.upper();
        if PartialOrder::less_equal(&output_upper, rows_upper) {
            // Close and drop the output batch.
            let (batch_desc, mut batch_writer) =
                output_batches.pop_front().expect("already checked front");
            close_batch(batch_desc, &mut batch_writer).await?;
        }
        if PartialOrder::less_equal(rows_upper, &output_upper) {
            // Drop the input batch.
            input_batches.pop_front();
        }

        // At least one of the two conditions above must be true,
        // so every loop iteration shrinks working set (of input/output batches).
        // Therefore, this loop must terminate.
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use iceberg::spec::{ListType, MapType, PrimitiveType, Type};
    use iceberg::writer::file_writer::location_generator::LocationGenerator;
    use mz_repr::{Datum, SqlScalarType};
    use mz_storage_types::sinks::ICEBERG_UINT64_DECIMAL_PRECISION;

    use super::*;

    #[mz_ore::test]
    fn error_status_suspends_only_stalling_errors() {
        use crate::healthcheck::StallAction;

        let wrapped = Err::<(), anyhow::Error>(StallingError::MissingKey.into())
            .context("failed to commit batch")
            .unwrap_err();
        assert_eq!(
            error_status(&wrapped).update.stall_action(),
            StallAction::Suspend
        );
        assert_eq!(
            error_status(&anyhow!("catalog unreachable"))
                .update
                .stall_action(),
            StallAction::Restart
        );
    }

    /// The URI a data file is committed under, as the manifest records it.
    fn manifest_uri(configured_path: Option<&str>, location: &str) -> String {
        let data_location = data_file_location(configured_path, location);
        DefaultLocationGenerator::with_data_location(data_location)
            .generate_location(None, "part-00000.parquet")
    }

    /// Asserts the URI addresses exactly one object, i.e. it survives the path normalization
    /// the object store applies before writing. An empty path segment would make the manifest
    /// name a key that was never written.
    fn assert_addresses_one_object(uri: &str) {
        let path = uri
            .split_once("://")
            .map(|(_scheme, path)| path)
            .unwrap_or(uri);
        assert!(
            !path.contains("//"),
            "URI has an empty path segment, so it does not name the object written: {uri}"
        );
    }

    #[mz_ore::test]
    fn test_data_file_location_trims_configured_path() {
        // The property the catalog set is honored as-is when it carries no trailing separator.
        assert_eq!(
            manifest_uri(Some("s3://bucket/tbl/data"), "s3://bucket/tbl"),
            "s3://bucket/tbl/data/part-00000.parquet"
        );

        // A trailing separator is valid in the property, and must not reach the manifest.
        for configured in [
            "s3://bucket/tbl/data/",
            "s3://bucket/tbl/data//",
            "s3://bucket/tbl/data///",
        ] {
            let uri = manifest_uri(Some(configured), "s3://bucket/tbl");
            assert_addresses_one_object(&uri);
            assert_eq!(uri, "s3://bucket/tbl/data/part-00000.parquet");
        }
    }

    #[mz_ore::test]
    fn test_data_file_location_trims_table_location() {
        // With no property set, the data directory hangs off the table location.
        assert_eq!(
            manifest_uri(None, "s3://bucket/tbl"),
            "s3://bucket/tbl/data/part-00000.parquet"
        );

        // A table location ending in `/` would otherwise double the separator mid-URI, where
        // trimming the end of the joined string could not fix it.
        let uri = manifest_uri(None, "s3://bucket/tbl/");
        assert_addresses_one_object(&uri);
        assert_eq!(uri, "s3://bucket/tbl/data/part-00000.parquet");
    }

    #[mz_ore::test]
    fn test_data_file_location_corrects_s3_tables_metadata_path() {
        // S3 Tables reports the metadata file as the table location; the data directory has to
        // hang off the warehouse root instead.
        assert_eq!(
            data_file_location(None, "s3://bucket/tbl/metadata/00001-abc.metadata.json"),
            "s3://bucket/tbl/data"
        );

        // A path that merely contains `/metadata/` is not a metadata file and is left alone.
        assert_eq!(
            data_file_location(None, "s3://bucket/metadata/tbl"),
            "s3://bucket/metadata/tbl/data"
        );
    }

    #[mz_ore::test]
    fn test_iceberg_type_overrides() {
        // UInt16 should override to Int32
        let result = iceberg_type_overrides(&SqlScalarType::UInt16);
        assert_eq!(result.unwrap().0, DataType::Int32);

        // UInt32 should override to Int64
        let result = iceberg_type_overrides(&SqlScalarType::UInt32);
        assert_eq!(result.unwrap().0, DataType::Int64);

        // UInt64 should override to Decimal128(20, 0)
        let result = iceberg_type_overrides(&SqlScalarType::UInt64);
        assert_eq!(
            result.unwrap().0,
            DataType::Decimal128(ICEBERG_UINT64_DECIMAL_PRECISION, 0)
        );

        // MzTimestamp should override to Decimal128(20, 0)
        let result = iceberg_type_overrides(&SqlScalarType::MzTimestamp);
        assert_eq!(
            result.unwrap().0,
            DataType::Decimal128(ICEBERG_UINT64_DECIMAL_PRECISION, 0)
        );

        // Interval should override to LargeUtf8
        let result = iceberg_type_overrides(&SqlScalarType::Interval);
        assert_eq!(result.unwrap().0, DataType::LargeUtf8);

        // Uuid should override to Utf8
        let result = iceberg_type_overrides(&SqlScalarType::Uuid);
        assert_eq!(result.unwrap().0, DataType::Utf8);

        // Other types should return None (use default)
        assert!(iceberg_type_overrides(&SqlScalarType::Int32).is_none());
        assert!(iceberg_type_overrides(&SqlScalarType::String).is_none());
        assert!(iceberg_type_overrides(&SqlScalarType::Bool).is_none());
    }

    #[mz_ore::test]
    fn test_iceberg_schema_with_nested_uint64() {
        // Test that desc_to_schema_with_overrides handles nested UInt64
        // by using iceberg_type_overrides which applies recursively
        let desc = mz_repr::RelationDesc::builder()
            .with_column(
                "items",
                SqlScalarType::List {
                    element_type: Box::new(SqlScalarType::UInt64),
                    custom_id: None,
                }
                .nullable(true),
            )
            .finish();

        let schema =
            mz_arrow_util::builder::desc_to_schema_with_overrides(&desc, iceberg_type_overrides)
                .expect("schema conversion should succeed");

        // The inner element should be Decimal128, not UInt64
        if let DataType::List(field) = schema.field(0).data_type() {
            assert_eq!(
                field.data_type(),
                &DataType::Decimal128(ICEBERG_UINT64_DECIMAL_PRECISION, 0)
            );
        } else {
            panic!("Expected List type");
        }
    }

    #[mz_ore::test]
    fn test_iceberg_interval_override() {
        // Interval should override to LargeUtf8 (string) for Iceberg
        let result = iceberg_type_overrides(&SqlScalarType::Interval);
        assert_eq!(result.unwrap().0, DataType::LargeUtf8);

        // Test full schema conversion with interval column
        let desc = mz_repr::RelationDesc::builder()
            .with_column("id", SqlScalarType::Int32.nullable(false))
            .with_column("dur", SqlScalarType::Interval.nullable(true))
            .finish();

        let (arrow_schema, iceberg_schema) =
            relation_desc_to_iceberg_schema(&desc).expect("schema conversion should succeed");

        // Arrow schema should have LargeUtf8 for interval
        assert_eq!(arrow_schema.field(1).data_type(), &DataType::LargeUtf8);

        // Iceberg schema should have String type
        let field = iceberg_schema
            .as_struct()
            .field_by_name("dur")
            .expect("field should exist");
        assert_eq!(*field.field_type, Type::Primitive(PrimitiveType::String));
    }

    /// A uuid column must reach the Iceberg table as `string`, not as the
    /// `fixed[16]` that the default `FixedSizeBinary(16)` mapping would produce.
    #[mz_ore::test]
    fn test_iceberg_uuid_override() {
        let result = iceberg_type_overrides(&SqlScalarType::Uuid);
        assert_eq!(result.unwrap().0, DataType::Utf8);

        let desc = mz_repr::RelationDesc::builder()
            .with_column("id", SqlScalarType::Int32.nullable(false))
            .with_column("u", SqlScalarType::Uuid.nullable(true))
            .finish();

        let (arrow_schema, iceberg_schema) =
            relation_desc_to_iceberg_schema(&desc).expect("schema conversion should succeed");

        assert_eq!(arrow_schema.field(1).data_type(), &DataType::Utf8);

        let field = iceberg_schema
            .as_struct()
            .field_by_name("u")
            .expect("field should exist");
        assert_eq!(*field.field_type, Type::Primitive(PrimitiveType::String));
        assert_ne!(
            *field.field_type,
            Type::Primitive(PrimitiveType::Fixed(16)),
            "uuid must not fall back to the default FixedSizeBinary(16) mapping"
        );
    }

    /// Rebuilds `schema` with the named field's type replaced, so a fixture can
    /// differ from what the sink derives in exactly one type.
    fn with_field_type(schema: &Schema, name: &str, ty: Type) -> Schema {
        let fields = schema.as_struct().fields().iter().map(|f| {
            let mut field = (**f).clone();
            if field.name == name {
                field.field_type = Box::new(ty.clone());
            }
            Arc::new(field)
        });
        Schema::builder()
            .with_fields(fields)
            .build()
            .expect("valid schema")
    }

    /// A table created before uuid columns became strings holds `fixed[16]` and
    /// must stay writable, while any other difference is still a mismatch.
    #[mz_ore::test]
    fn test_schema_mismatch_accepts_legacy_uuid() {
        let desc = mz_repr::RelationDesc::builder()
            .with_column("id", SqlScalarType::Int32.nullable(false))
            .with_column("u", SqlScalarType::Uuid.nullable(true))
            .finish();
        let (_, expected) =
            relation_desc_to_iceberg_schema(&desc).expect("schema conversion should succeed");

        assert_eq!(schema_mismatch(&expected, &expected), None);

        // The halt this tolerance exists to prevent.
        let legacy = with_field_type(&expected, "u", Type::Primitive(PrimitiveType::Fixed(16)));
        assert_eq!(schema_mismatch(&legacy, &expected), None);

        // Only that direction: nothing produces a string column where the sink
        // derives fixed binary.
        assert!(schema_mismatch(&expected, &legacy).is_some());

        // An unrelated type difference is still a mismatch.
        let wrong_type = with_field_type(&expected, "u", Type::Primitive(PrimitiveType::Long));
        assert!(schema_mismatch(&wrong_type, &expected).is_some());

        // So is a missing column.
        let truncated = Schema::builder()
            .with_fields(expected.as_struct().fields().iter().take(1).cloned())
            .build()
            .expect("valid schema");
        assert!(schema_mismatch(&truncated, &expected).is_some());
    }

    /// The tolerance reaches a uuid nested inside a list, which the type
    /// overrides remap just like a top-level column.
    #[mz_ore::test]
    fn test_schema_mismatch_accepts_legacy_uuid_in_list() {
        let desc = mz_repr::RelationDesc::builder()
            .with_column("id", SqlScalarType::Int32.nullable(false))
            .with_column(
                "us",
                SqlScalarType::List {
                    element_type: Box::new(SqlScalarType::Uuid),
                    custom_id: None,
                }
                .nullable(true),
            )
            .finish();
        let (_, expected) =
            relation_desc_to_iceberg_schema(&desc).expect("schema conversion should succeed");

        let Type::List(list) = &*expected
            .as_struct()
            .field_by_name("us")
            .expect("field should exist")
            .field_type
        else {
            panic!("expected a list type");
        };
        let mut legacy_element = (*list.element_field).clone();
        legacy_element.field_type = Box::new(Type::Primitive(PrimitiveType::Fixed(16)));
        let legacy = with_field_type(
            &expected,
            "us",
            Type::List(ListType {
                element_field: Arc::new(legacy_element),
            }),
        );

        assert_eq!(schema_mismatch(&legacy, &expected), None);
    }

    /// Rebuilds `schema` with the field ids a Java-based REST catalog (Polaris,
    /// the Apache REST fixture) assigns when it creates the table: every direct
    /// child of a struct is numbered before any nested field, then each child's
    /// subtree is visited. The sink numbers depth-first, so for any nested type
    /// the two differ while names, types and nullability stay the same.
    #[allow(clippy::disallowed_methods)]
    #[allow(clippy::match_wildcard_for_single_variants)]
    fn with_catalog_field_ids(schema: &Schema) -> Schema {
        fn renumber_fields(fields: &[Arc<NestedField>], next: &mut i32) -> Vec<Arc<NestedField>> {
            let ids: Vec<i32> = fields
                .iter()
                .map(|_| {
                    let id = *next;
                    *next += 1;
                    id
                })
                .collect();
            fields
                .iter()
                .zip(ids)
                .map(|(f, id)| {
                    let mut field = (**f).clone();
                    field.id = id;
                    field.field_type = Box::new(renumber_type(&field.field_type, next));
                    Arc::new(field)
                })
                .collect()
        }
        fn renumber_type(ty: &Type, next: &mut i32) -> Type {
            match ty {
                Type::Struct(s) => Type::Struct(StructType::new(renumber_fields(s.fields(), next))),
                Type::List(l) => {
                    let mut element = (*l.element_field).clone();
                    element.id = *next;
                    *next += 1;
                    element.field_type = Box::new(renumber_type(&element.field_type, next));
                    Type::List(ListType {
                        element_field: Arc::new(element),
                    })
                }
                Type::Map(m) => {
                    let mut key = (*m.key_field).clone();
                    key.id = *next;
                    *next += 1;
                    let mut value = (*m.value_field).clone();
                    value.id = *next;
                    *next += 1;
                    key.field_type = Box::new(renumber_type(&key.field_type, next));
                    value.field_type = Box::new(renumber_type(&value.field_type, next));
                    Type::Map(MapType::new(Arc::new(key), Arc::new(value)))
                }
                primitive => primitive.clone(),
            }
        }
        let mut next = 1;
        Schema::builder()
            .with_fields(renumber_fields(schema.as_struct().fields(), &mut next))
            .build()
            .expect("valid schema")
    }

    /// Rebuilds `schema` with the element type of the array column `name`
    /// replaced. Arrays are `struct { items: list<element>, dimensions }`.
    fn with_array_element_type(schema: &Schema, name: &str, ty: Type) -> Schema {
        let fields = schema.as_struct().fields().iter().map(|f| {
            if f.name != name {
                return Arc::clone(f);
            }
            let Type::Struct(array) = &*f.field_type else {
                panic!("{name} should be an array struct");
            };
            let inner = array.fields().iter().map(|inner| {
                let mut inner = (**inner).clone();
                if inner.name == "items" {
                    let Type::List(list) = &*inner.field_type else {
                        panic!("items should be a list");
                    };
                    let mut element = (*list.element_field).clone();
                    element.field_type = Box::new(ty.clone());
                    inner.field_type = Box::new(Type::List(ListType {
                        element_field: Arc::new(element),
                    }));
                }
                Arc::new(inner)
            });
            let mut field = (**f).clone();
            field.field_type = Box::new(Type::Struct(StructType::new(inner.collect())));
            Arc::new(field)
        });
        Schema::builder()
            .with_fields(fields)
            .build()
            .expect("valid schema")
    }

    /// Rebuilds `schema` with the top-level field's nullability flipped.
    fn with_field_required(schema: &Schema, name: &str, required: bool) -> Schema {
        let fields = schema.as_struct().fields().iter().map(|f| {
            let mut field = (**f).clone();
            if field.name == name {
                field.required = required;
            }
            Arc::new(field)
        });
        Schema::builder()
            .with_fields(fields)
            .build()
            .expect("valid schema")
    }

    /// A REST catalog assigns its own field ids when it creates the table. On
    /// the sink's next start, `load_or_create_table` finds a table whose names,
    /// types and nullability match the schema it would create, but whose ids
    /// do not, and it must accept it (SS-522). Comparing ids strands every sink
    /// over a relation with an array column after a restart: arrays nest two
    /// levels, so the numberings always diverge. A record or map column diverges
    /// whenever another column follows it, which in MODE APPEND is always the
    /// case because `_mz_diff` and `_mz_timestamp` are appended. Flat relations
    /// pass only because the two numberings coincide.
    #[mz_ore::test]
    fn test_schema_mismatch_accepts_catalog_assigned_field_ids() {
        let desc = mz_repr::RelationDesc::builder()
            .with_column("id", SqlScalarType::Int64.nullable(true))
            .with_column(
                "a",
                SqlScalarType::Array(Box::new(SqlScalarType::Int64)).nullable(true),
            )
            .with_column("w", SqlScalarType::Int64.nullable(true))
            .finish();
        let arrow_schema =
            mz_arrow_util::builder::desc_to_schema_with_overrides(&desc, iceberg_type_overrides)
                .expect("schema conversion should succeed");

        let arrow_schema_with_ids = add_field_ids_to_arrow_schema(arrow_schema);
        let expected = arrow_schema_to_schema(&arrow_schema_with_ids)
            .expect("schema conversion should succeed");
        let catalog = with_catalog_field_ids(&expected);

        // The fixture really is what a catalog hands back: same shape, ids moved.
        let id_of = |schema: &Schema, name: &str| {
            schema
                .field_by_name(name)
                .unwrap_or_else(|| panic!("field {name} should exist"))
                .id
        };
        assert_eq!(id_of(&catalog, "id"), id_of(&expected, "id"));
        assert_ne!(id_of(&catalog, "a.items"), id_of(&expected, "a.items"));
        assert_ne!(id_of(&catalog, "w"), id_of(&expected, "w"));

        // Renumbering must not hide a real difference: a top-level type ...
        let wrong_type = with_field_type(&catalog, "w", Type::Primitive(PrimitiveType::String));
        assert!(schema_mismatch(&wrong_type, &expected).is_some());
        // ... a type nested inside the array ...
        let wrong_element =
            with_array_element_type(&catalog, "a", Type::Primitive(PrimitiveType::String));
        assert!(schema_mismatch(&wrong_element, &expected).is_some());
        // ... or nullability.
        let wrong_required = with_field_required(&catalog, "w", true);
        assert!(schema_mismatch(&wrong_required, &expected).is_some());

        // A flat relation gets identical ids under both schemes, which is why
        // such sinks never hit this.
        let flat = mz_repr::RelationDesc::builder()
            .with_column("id", SqlScalarType::Int64.nullable(true))
            .with_column("w", SqlScalarType::Int64.nullable(true))
            .finish();
        let (_, flat_expected) =
            relation_desc_to_iceberg_schema(&flat).expect("schema conversion should succeed");
        assert_eq!(
            schema_mismatch(&with_catalog_field_ids(&flat_expected), &flat_expected),
            None
        );

        // The table the catalog created differs from the expected schema only
        // in ids, and the sink must accept it.
        assert_eq!(
            schema_mismatch(&catalog, &expected),
            None,
            "a table that differs from the expected schema only in field ids must be accepted"
        );
    }

    #[mz_ore::test]
    fn test_schema_mismatch_names_the_first_differing_field() {
        let desc = mz_repr::RelationDesc::builder()
            .with_column("id", SqlScalarType::Int64.nullable(true))
            .with_column(
                "a",
                SqlScalarType::Array(Box::new(SqlScalarType::Int64)).nullable(true),
            )
            .with_column("w", SqlScalarType::Int64.nullable(true))
            .finish();
        let (_, expected) =
            relation_desc_to_iceberg_schema(&desc).expect("schema conversion should succeed");

        let wrong_type = with_field_type(&expected, "w", Type::Primitive(PrimitiveType::String));
        assert_eq!(
            schema_mismatch(&wrong_type, &expected).as_deref(),
            Some("`w` has type string in the table but long in the sink")
        );

        let wrong_element =
            with_array_element_type(&expected, "a", Type::Primitive(PrimitiveType::String));
        let mismatch = schema_mismatch(&wrong_element, &expected).expect("schemas differ");
        assert!(
            mismatch.starts_with("`a.")
                && mismatch.ends_with("has type string in the table but long in the sink"),
            "nested mismatch should name the path into the array: {mismatch}"
        );

        let wrong_required = with_field_required(&expected, "w", true);
        assert_eq!(
            schema_mismatch(&wrong_required, &expected).as_deref(),
            Some("`w` is required in the table but optional in the sink")
        );

        let truncated = Schema::builder()
            .with_fields(expected.as_struct().fields().iter().take(1).cloned())
            .build()
            .expect("valid schema");
        assert_eq!(
            schema_mismatch(&truncated, &expected).as_deref(),
            Some("the table is missing `a`")
        );
        assert_eq!(
            schema_mismatch(&expected, &truncated).as_deref(),
            Some("the table has an extra field `a`")
        );

        // A table of any width yields one line naming the column, which is what
        // keeps the sink's status rows small.
        let mut wide = mz_repr::RelationDesc::builder();
        for i in 0..500 {
            wide = wide.with_column(format!("column_{i}"), SqlScalarType::Int64.nullable(true));
        }
        let (_, wide_expected) = relation_desc_to_iceberg_schema(&wide.finish())
            .expect("schema conversion should succeed");
        let wide_current = with_field_type(
            &wide_expected,
            "column_499",
            Type::Primitive(PrimitiveType::String),
        );
        assert_eq!(
            schema_mismatch(&wide_current, &wide_expected).as_deref(),
            Some("`column_499` has type string in the table but long in the sink")
        );
    }

    #[mz_ore::test]
    fn test_schema_mismatch_names_an_added_or_removed_field() {
        let schema = |columns: &[&str]| {
            let mut desc = mz_repr::RelationDesc::builder();
            for column in columns {
                desc = desc.with_column(*column, SqlScalarType::String.nullable(true));
            }
            let (_, schema) = relation_desc_to_iceberg_schema(&desc.finish())
                .expect("schema conversion should succeed");
            schema
        };
        let before = schema(&["name", "address"]);
        let after = schema(&["id", "name", "address"]);

        assert_eq!(
            schema_mismatch(&before, &after).as_deref(),
            Some("the table is missing `id`")
        );
        assert_eq!(
            schema_mismatch(&after, &before).as_deref(),
            Some("the table has an extra field `id`")
        );
        assert_eq!(
            schema_mismatch(&schema(&["address", "name"]), &before).as_deref(),
            Some("the table has `address` where `name` is expected")
        );
    }

    #[mz_ore::test]
    fn test_iceberg_range_schema() {
        // Test full schema conversion with range column
        let desc = mz_repr::RelationDesc::builder()
            .with_column("id", SqlScalarType::Int32.nullable(false))
            .with_column(
                "r",
                SqlScalarType::Range {
                    element_type: Box::new(SqlScalarType::Int32),
                }
                .nullable(true),
            )
            .finish();

        let (_arrow_schema, iceberg_schema) =
            relation_desc_to_iceberg_schema(&desc).expect("schema conversion should succeed");

        // Iceberg schema should have a struct type for the range
        let field = iceberg_schema
            .as_struct()
            .field_by_name("r")
            .expect("field should exist");
        assert!(
            matches!(&*field.field_type, Type::Struct(_)),
            "range should be struct, got: {:?}",
            field.field_type
        );
    }

    #[mz_ore::test]
    fn equality_ids_follow_iceberg_field_ids() {
        let map_entries = Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, true),
                ]
                .into(),
            ),
            false,
        );
        let materialize_arrow_schema = ArrowSchema::new(vec![
            Field::new("attrs", DataType::Map(Arc::new(map_entries), false), true),
            Field::new("key_col", DataType::Int32, false),
        ]);
        let materialize_arrow_schema = add_field_ids_to_arrow_schema(materialize_arrow_schema);
        let iceberg_schema = arrow_schema_to_schema(&materialize_arrow_schema)
            .expect("schema conversion should succeed");

        let equality_ids =
            equality_ids_for_indices(&iceberg_schema, &materialize_arrow_schema, &[1])
                .expect("field lookup should succeed");

        let expected_id = iceberg_schema
            .as_struct()
            .field_by_name("key_col")
            .expect("top-level field should exist")
            .id;
        assert_eq!(equality_ids, vec![expected_id]);
        assert_ne!(expected_id, 2);
    }

    /// Regression test: iceberg-rust names map fields `key_value`/`key`/`value`
    /// while Materialize uses `entries`/`keys`/`values`. The schema merge must
    /// still copy the value field's extension metadata across so ArrowBuilder
    /// can build the inner builder.
    #[mz_ore::test]
    #[allow(clippy::disallowed_types)]
    fn merge_map_entries_preserves_value_extension_metadata() {
        use std::collections::HashMap;

        let mz_value_metadata = HashMap::from([(
            ARROW_EXTENSION_NAME_KEY.to_string(),
            "materialize.v1.string".to_string(),
        )]);
        let mz_entries = Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("keys", DataType::Utf8, false),
                    Field::new("values", DataType::Utf8, true).with_metadata(mz_value_metadata),
                ]
                .into(),
            ),
            false,
        );
        let mz_map = Field::new("m", DataType::Map(Arc::new(mz_entries), false), true)
            .with_metadata(HashMap::from([(
                ARROW_EXTENSION_NAME_KEY.to_string(),
                "materialize.v1.map".to_string(),
            )]));

        let iceberg_entries = Field::new(
            "key_value",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, true),
                ]
                .into(),
            ),
            false,
        );
        let iceberg_map = Field::new("m", DataType::Map(Arc::new(iceberg_entries), false), true);

        let merged = merge_field_metadata_recursive(&iceberg_map, Some(&mz_map))
            .expect("merge should succeed");

        let entries = match merged.data_type() {
            DataType::Map(entries, _) => entries.as_ref(),
            other => panic!("expected Map, got {other:?}"),
        };
        let entry_fields = match entries.data_type() {
            DataType::Struct(fields) => fields,
            other => panic!("expected Struct, got {other:?}"),
        };
        // Iceberg naming must be preserved on the merged schema...
        assert_eq!(entry_fields[0].name(), "key");
        assert_eq!(entry_fields[1].name(), "value");
        // ...and the materialize extension must have been copied positionally
        // to the value field even though its name didn't match `values`.
        assert_eq!(
            entry_fields[1].metadata().get(ARROW_EXTENSION_NAME_KEY),
            Some(&"materialize.v1.string".to_string()),
        );
    }

    /// The sizes of the files that `handler` writes for twenty updates of a 4 MiB row.
    async fn file_sizes<H: EnvelopeHandler>(handler: H) -> Vec<u64> {
        let mut writer = handler.create_writer(true).await.unwrap();
        let mut rows = handler.new_row_batch();
        for i in 0..20 {
            let row = |version| {
                let value = format!("{version}{i:03}").repeat(1 << 20);
                Some(Row::pack_slice(&[Datum::String(&value)]))
            };
            let diff_pair = DiffPair {
                before: row("a"),
                after: row("b"),
            };
            rows.push(&None, diff_pair, Timestamp::MIN, &mut writer)
                .await
                .unwrap();
        }
        rows.flush(&mut writer).await.unwrap();
        let files = writer.close().await.unwrap();
        files.iter().map(|file| file.file_size_in_bytes()).collect()
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // too slow
    async fn large_batches_are_split_into_files() {
        let desc = mz_repr::RelationDesc::builder()
            .with_column("key", SqlScalarType::String.nullable(false))
            .finish();
        let (schema, _) = relation_desc_to_iceberg_schema(&desc).unwrap();
        let writer_context = |schema: &ArrowSchema| {
            let current_schema = arrow_schema_to_schema_auto_assign_ids(schema).unwrap();
            let arrow_schema =
                merge_materialize_metadata_into_iceberg_schema(schema, &current_schema).unwrap();
            WriterContext {
                arrow_schema: Arc::new(arrow_schema),
                current_schema: Arc::new(current_schema),
                file_io: iceberg::io::FileIO::new_with_memory(),
                location_generator: DefaultLocationGenerator::with_data_location(
                    "memory://data".into(),
                ),
                file_name_generator: DefaultFileNameGenerator::new(
                    PARQUET_FILE_PREFIX.into(),
                    None,
                    iceberg::spec::DataFileFormat::Parquet,
                ),
                writer_properties: WriterProperties::new(),
                encoding: ArrowEncoding::default(),
            }
        };

        let ctx = writer_context(&build_schema_with_append_columns(&schema));
        let user_schema = ArrowSchema::new(ctx.arrow_schema.fields()[..1].to_vec());
        let append = AppendEnvelopeHandler {
            ctx,
            user_schema_for_append: Arc::new(user_schema),
        };
        let ctx = writer_context(&schema);
        let pos_schema = arrow_schema_to_schema(&PositionDeleteWriterConfig::arrow_schema());
        let eq_config =
            EqualityDeleteWriterConfig::new(vec![1], Arc::clone(&ctx.current_schema)).unwrap();
        let eq_schema = arrow_schema_to_schema(eq_config.projected_arrow_schema_ref());
        let upsert = UpsertEnvelopeHandler {
            equality_ids: vec![1],
            pos_schema: Arc::new(pos_schema.unwrap()),
            eq_schema: Arc::new(eq_schema.unwrap()),
            eq_config,
            schema_with_op: Arc::new(build_schema_with_op_column(&ctx.arrow_schema)),
            ctx,
        };

        for sizes in [file_sizes(append).await, file_sizes(upsert).await] {
            assert!(sizes.iter().sum::<u64>() >= 160 << 20, "{sizes:?}");
            // A file may exceed 64 MiB by one record batch of 8 MiB.
            assert!(sizes.iter().all(|size| *size < 73 << 20), "{sizes:?}");
        }
    }

    mod with_ready_batches {
        use differential_dataflow::trace::Description;
        use differential_dataflow::trace::implementations::Vector;

        use super::*;

        type TestBatch = OrdValBatch<Vector<((u64, u64), Timestamp, Diff)>>;

        /// A frontier at `t`, or the empty (end-of-time) frontier for `None`.
        fn frontier(t: Option<u64>) -> Antichain<Timestamp> {
            t.map_or_else(Antichain::new, |t| Antichain::from_elem(Timestamp::new(t)))
        }

        /// `[lower, upper)` bounds, with `None` for the empty upper.
        fn span(lower: u64, upper: Option<u64>) -> BatchDescription {
            (frontier(Some(lower)), frontier(upper))
        }

        /// An input span with the given bounds. The pairing logic under test
        /// only looks at bounds, so the span holds no data.
        fn input(lower: u64, upper: Option<u64>) -> Span<Timestamp, ArcBatch<TestBatch>> {
            let (lower, upper) = span(lower, upper);
            let since = Antichain::from_elem(Timestamp::MIN);
            Span::new(Description::new(lower, upper, since), None)
        }

        #[derive(Debug, PartialEq)]
        enum Call {
            /// (input batch bounds, output batch description)
            Write(BatchDescription, BatchDescription),
            Close(BatchDescription),
        }

        /// Run `with_ready_batches` with recording callbacks and return the
        /// sequence of calls it made.
        async fn run(
            input_frontier: Antichain<Timestamp>,
            input_batches: &mut VecDeque<Span<Timestamp, ArcBatch<TestBatch>>>,
            output_frontier: Antichain<Timestamp>,
            output_batches: &mut VecDeque<(BatchDescription, ())>,
        ) -> Vec<Call> {
            let calls = RefCell::new(vec![]);
            with_ready_batches(
                input_frontier,
                input_batches,
                output_frontier,
                output_batches,
                async |rows: &Span<Timestamp, ArcBatch<TestBatch>>, desc, _writer: &mut ()| {
                    let bounds = (rows.lower().clone(), rows.upper().clone());
                    calls.borrow_mut().push(Call::Write(bounds, desc));
                    Ok(())
                },
                async |desc, _writer: &mut ()| {
                    calls.borrow_mut().push(Call::Close(desc));
                    Ok(())
                },
            )
            .await
            .expect("test callbacks never fail");
            calls.into_inner()
        }

        #[mz_ore::test(tokio::test)]
        async fn input_batch_spanning_multiple_output_batches() {
            let mut inputs = VecDeque::from([input(0, Some(30))]);
            let mut outputs = VecDeque::from([
                (span(0, Some(10)), ()),
                (span(10, Some(20)), ()),
                (span(20, Some(30)), ()),
            ]);

            let calls = run(
                frontier(Some(30)),
                &mut inputs,
                frontier(Some(30)),
                &mut outputs,
            )
            .await;

            // The input batch is written once per overlapping output batch,
            // each of which closes as soon as the input covers its upper.
            assert_eq!(
                calls,
                vec![
                    Call::Write(span(0, Some(30)), span(0, Some(10))),
                    Call::Close(span(0, Some(10))),
                    Call::Write(span(0, Some(30)), span(10, Some(20))),
                    Call::Close(span(10, Some(20))),
                    Call::Write(span(0, Some(30)), span(20, Some(30))),
                    Call::Close(span(20, Some(30))),
                ]
            );
            assert!(inputs.is_empty());
            assert!(outputs.is_empty());
        }

        #[mz_ore::test(tokio::test)]
        async fn output_batch_spanning_multiple_input_batches() {
            let mut inputs =
                VecDeque::from([input(0, Some(10)), input(10, Some(20)), input(20, Some(30))]);
            let mut outputs = VecDeque::from([(span(0, Some(30)), ())]);

            let calls = run(
                frontier(Some(30)),
                &mut inputs,
                frontier(Some(30)),
                &mut outputs,
            )
            .await;

            assert_eq!(
                calls,
                vec![
                    Call::Write(span(0, Some(10)), span(0, Some(30))),
                    Call::Write(span(10, Some(20)), span(0, Some(30))),
                    Call::Write(span(20, Some(30)), span(0, Some(30))),
                    Call::Close(span(0, Some(30))),
                ]
            );
            assert!(inputs.is_empty());
            assert!(outputs.is_empty());
        }

        #[mz_ore::test(tokio::test)]
        async fn input_batch_retained_for_future_output_batches() {
            let mut inputs = VecDeque::from([input(0, Some(30))]);
            let mut outputs = VecDeque::from([(span(0, Some(10)), ())]);

            let calls = run(
                frontier(Some(30)),
                &mut inputs,
                frontier(Some(10)),
                &mut outputs,
            )
            .await;

            // The input batch extends past the only known output batch, so it
            // must stay queued for descriptions that haven't arrived yet.
            assert_eq!(
                calls,
                vec![
                    Call::Write(span(0, Some(30)), span(0, Some(10))),
                    Call::Close(span(0, Some(10))),
                ]
            );
            assert_eq!(inputs.len(), 1);
            assert!(outputs.is_empty());
        }

        #[mz_ore::test(tokio::test)]
        async fn already_committed_input_batches_dropped_unwritten() {
            let mut inputs = VecDeque::from([input(0, Some(10)), input(10, Some(20))]);
            let mut outputs = VecDeque::from([(span(20, Some(30)), ())]);

            let calls = run(
                frontier(Some(20)),
                &mut inputs,
                frontier(Some(30)),
                &mut outputs,
            )
            .await;

            // Both input batches fall below the lowest output batch, so their
            // contents are already committed and they are dropped unwritten.
            // The output batch still waits for its own input.
            assert_eq!(calls, vec![]);
            assert!(inputs.is_empty());
            assert_eq!(outputs.len(), 1);
        }

        #[mz_ore::test(tokio::test)]
        async fn output_batch_closes_empty_once_input_frontier_passes() {
            let mut outputs = VecDeque::from([(span(0, Some(10)), ())]);

            // While the input frontier is short of the batch's upper, nothing
            // may close: rows for it could still arrive.
            let calls = run(
                frontier(Some(5)),
                &mut VecDeque::new(),
                frontier(Some(10)),
                &mut outputs,
            )
            .await;
            assert_eq!(calls, vec![]);
            assert_eq!(outputs.len(), 1);

            // Once the input frontier reaches the upper, the batch closes
            // empty (an empty commit).
            let calls = run(
                frontier(Some(10)),
                &mut VecDeque::new(),
                frontier(Some(10)),
                &mut outputs,
            )
            .await;
            assert_eq!(calls, vec![Call::Close(span(0, Some(10)))]);
            assert!(outputs.is_empty());
        }

        #[mz_ore::test(tokio::test)]
        async fn final_output_batch_with_empty_upper() {
            let mut inputs = VecDeque::from([input(20, Some(30))]);
            let mut outputs = VecDeque::from([(span(20, None), ())]);

            // The sealing batch covers everything from 20 to the end of time.
            // It consumes all remaining input but only closes once the input
            // frontier is empty, i.e. the input is finished.
            let calls = run(
                frontier(Some(30)),
                &mut inputs,
                frontier(None),
                &mut outputs,
            )
            .await;
            assert_eq!(calls, vec![Call::Write(span(20, Some(30)), span(20, None))]);
            assert!(inputs.is_empty());
            assert_eq!(outputs.len(), 1);

            let calls = run(frontier(None), &mut inputs, frontier(None), &mut outputs).await;
            assert_eq!(calls, vec![Call::Close(span(20, None))]);
            assert!(outputs.is_empty());
        }
    }
}

/// Commit completed batches to Iceberg as snapshots.
/// Batches are committed in timestamp order to ensure strong consistency guarantees downstream.
/// Each snapshot includes the Materialize frontier in its metadata for resume support.
fn commit_to_iceberg<'scope>(
    name: String,
    sink_id: GlobalId,
    sink_version: u64,
    batch_input: StreamVec<'scope, Timestamp, BoundedDataFile>,
    batch_desc_input: StreamVec<'scope, Timestamp, (Antichain<Timestamp>, Antichain<Timestamp>)>,
    table_ready_stream: StreamVec<'scope, Timestamp, Infallible>,
    write_frontier: Rc<RefCell<Antichain<Timestamp>>>,
    connection: IcebergSinkConnection,
    storage_configuration: StorageConfiguration,
    write_handle: impl Future<
        Output = anyhow::Result<WriteHandle<SourceData, (), Timestamp, StorageDiff>>,
    > + 'static,
    metrics: Arc<IcebergSinkMetrics>,
    statistics: SinkStatistics,
) -> (
    StreamVec<'scope, Timestamp, HealthStatusMessage>,
    PressOnDropButton,
) {
    let scope = batch_input.scope();
    let mut builder = OperatorBuilder::new(name, scope.clone());

    let hashed_id = sink_id.hashed();
    let is_active_worker = usize::cast_from(hashed_id) % scope.peers() == scope.index();
    let name_for_logging = format!("{sink_id}-commit-to-iceberg");

    let mut input = builder.new_disconnected_input(batch_input, Exchange::new(move |_| hashed_id));
    let mut batch_desc_input =
        builder.new_disconnected_input(batch_desc_input, Exchange::new(move |_| hashed_id));
    let mut table_ready_input = builder.new_disconnected_input(table_ready_stream, Pipeline);

    let (button, errors) = builder.build_fallible(move |_caps| {
        Box::pin(async move {
            if !is_active_worker {
                write_frontier.borrow_mut().clear();
                return Ok(());
            }

            let namespace_ident = NamespaceIdent::new(connection.namespace.clone());
            let table_ident = TableIdent::new(namespace_ident, connection.table.clone());
            let catalog = connection
                .catalog_connection
                .connect(&storage_configuration, InTask::Yes, Some(&table_ident))
                .await
                .with_context(|| {
                    format!(
                        "Failed to connect to Iceberg catalog '{}' for table '{}.{}'",
                        connection.catalog_connection.uri, connection.namespace, connection.table
                    )
                })?;

            let mut write_handle = write_handle.await?;

            while let Some(_) = table_ready_input.next().await {
                // Wait for table to be ready
            }
            let mut table = catalog.load_table(&table_ident).await.with_context(|| {
                format!(
                    "Failed to load Iceberg table '{}.{}' in commit_to_iceberg operator",
                    connection.namespace, connection.table
                )
            })?;

            #[allow(clippy::disallowed_types)]
            let mut batch_descriptions: std::collections::HashMap<
                (Antichain<Timestamp>, Antichain<Timestamp>),
                BoundedDataFileSet,
            > = std::collections::HashMap::new();

            let mut batch_description_frontier = Antichain::from_elem(Timestamp::minimum());
            let mut input_frontier = Antichain::from_elem(Timestamp::minimum());

            while !(batch_description_frontier.is_empty() && input_frontier.is_empty()) {
                tokio::select! {
                    _ = batch_desc_input.ready() => {},
                    _ = input.ready() => {}
                }

                while let Some(event) = batch_desc_input.next_sync() {
                    match event {
                        Event::Data(_cap, data) => {
                            for batch_desc in data {
                                let prev = batch_descriptions
                                    .insert(batch_desc, BoundedDataFileSet { data_files: vec![] });
                                if let Some(prev) = prev {
                                    anyhow::bail!(
                                        "Duplicate batch description received \
                                         in commit operator: {:?}",
                                        prev
                                    );
                                }
                            }
                        }
                        Event::Progress(frontier) => {
                            batch_description_frontier = frontier;
                        }
                    }
                }

                let ready_events = std::iter::from_fn(|| input.next_sync()).collect_vec();
                for event in ready_events {
                    match event {
                        Event::Data(_cap, data) => {
                            for bounded_data_file in data {
                                let entry = batch_descriptions
                                    .entry(bounded_data_file.batch_desc().clone())
                                    .or_default();
                                entry.data_files.push(bounded_data_file);
                            }
                        }
                        Event::Progress(frontier) => {
                            input_frontier = frontier;
                        }
                    }
                }

                // Collect batches whose data files have all arrived.
                // The writer emits all data files for a batch at a capability <= the batch's
                // lower bound, then downgrades its capability to the batch's upper bound.
                // So once the input frontier advances past lower, we know the writer has
                // finished emitting files for this batch and dropped its capability.
                let mut done_batches: Vec<_> = batch_descriptions
                    .keys()
                    .filter(|(lower, _upper)| PartialOrder::less_than(lower, &input_frontier))
                    .cloned()
                    .collect();

                // Commit batches in timestamp order to maintain consistency
                done_batches.sort_by(|a, b| {
                    if PartialOrder::less_than(a, b) {
                        Ordering::Less
                    } else if PartialOrder::less_than(b, a) {
                        Ordering::Greater
                    } else {
                        Ordering::Equal
                    }
                });

                for batch in done_batches {
                    let file_set = batch_descriptions.remove(&batch).unwrap();

                    let mut data_files = vec![];
                    let mut delete_files = vec![];
                    // Track totals for committed statistics
                    let mut total_messages: u64 = 0;
                    let mut total_bytes: u64 = 0;
                    for file in file_set.data_files {
                        total_messages += file.data_file().record_count();
                        total_bytes += file.data_file().file_size_in_bytes();
                        match file.data_file().content_type() {
                            iceberg::spec::DataContentType::Data => {
                                data_files.push(file.into_data_file());
                            }
                            iceberg::spec::DataContentType::PositionDeletes
                            | iceberg::spec::DataContentType::EqualityDeletes => {
                                delete_files.push(file.into_data_file());
                            }
                        }
                    }

                    debug!(
                        ?sink_id,
                        %name_for_logging,
                        lower = %batch.0.pretty(),
                        upper = %batch.1.pretty(),
                        data_files = data_files.len(),
                        delete_files = delete_files.len(),
                        total_messages,
                        total_bytes,
                        "iceberg commit applying batch"
                    );

                    let instant = Instant::now();

                    let frontier = batch.1.clone();
                    let frontier_json = serde_json::to_string(&frontier.elements())
                        .context("Failed to serialize frontier to JSON")?;
                    let snapshot_properties = vec![
                        ("mz-sink-id".to_string(), sink_id.to_string()),
                        ("mz-frontier".to_string(), frontier_json),
                        ("mz-sink-version".to_string(), sink_version.to_string()),
                    ];

                    let (table_state, commit_result) = Retry::default()
                        .max_tries(5)
                        .retry_async_with_state(table, |_, table| {
                            let snapshot_properties = snapshot_properties.clone();
                            let data_files = data_files.clone();
                            let delete_files = delete_files.clone();
                            let metrics = Arc::clone(&metrics);
                            let catalog = Arc::clone(&catalog);
                            let conn_namespace = connection.namespace.clone();
                            let conn_table = connection.table.clone();
                            let batch_lower = batch.0.clone();
                            let batch_upper = batch.1.clone();
                            async move {
                                try_commit_batch(
                                    table,
                                    snapshot_properties,
                                    data_files,
                                    delete_files,
                                    catalog.as_ref(),
                                    &conn_namespace,
                                    &conn_table,
                                    sink_id,
                                    sink_version,
                                    &batch_lower,
                                    &batch_upper,
                                    &metrics,
                                )
                                .await
                            }
                        })
                        .await;
                    let commit_result = commit_result.with_context(|| {
                        format!(
                            "failed to commit batch to Iceberg table '{}.{}'",
                            connection.namespace, connection.table
                        )
                    });
                    table = table_state;
                    let duration = instant.elapsed();
                    metrics
                        .commit_duration_seconds
                        .observe(duration.as_secs_f64());
                    commit_result?;

                    debug!(
                        ?sink_id,
                        %name_for_logging,
                        lower = %batch.0.pretty(),
                        upper = %batch.1.pretty(),
                        total_messages,
                        total_bytes,
                        ?duration,
                        "iceberg commit applied batch"
                    );

                    metrics.snapshots_committed.inc();
                    statistics.inc_messages_committed_by(total_messages);
                    statistics.inc_bytes_committed_by(total_bytes);

                    let mut expect_upper = write_handle.shared_upper();
                    loop {
                        if PartialOrder::less_equal(&frontier, &expect_upper) {
                            // The frontier has already been advanced as far as necessary.
                            break;
                        }

                        const EMPTY: &[((SourceData, ()), Timestamp, StorageDiff)] = &[];
                        match write_handle
                            .compare_and_append(EMPTY, expect_upper, frontier.clone())
                            .await
                            .expect("valid usage")
                        {
                            Ok(()) => break,
                            Err(mismatch) => {
                                expect_upper = mismatch.current;
                            }
                        }
                    }
                    write_frontier.borrow_mut().clone_from(&frontier);
                }
            }

            Ok(())
        })
    });

    let statuses = errors.map(|error| error_status(&error));

    (statuses, button.press_on_drop())
}

impl<'scope> SinkRender<'scope> for IcebergSinkConnection {
    fn get_key_indices(&self) -> Option<&[usize]> {
        self.key_desc_and_indices
            .as_ref()
            .map(|(_, indices)| indices.as_slice())
    }

    fn get_relation_key_indices(&self) -> Option<&[usize]> {
        self.relation_key_indices.as_deref()
    }

    fn render_sink(
        &self,
        storage_state: &mut StorageState,
        sink: &StorageSinkDesc<CollectionMetadata, Timestamp>,
        sink_id: GlobalId,
        batches: SinkBatchStream<'scope>,
        key_is_synthetic: bool,
        _err_collection: VecCollection<'scope, Timestamp, DataflowError, Diff>,
    ) -> (
        StreamVec<'scope, Timestamp, HealthStatusMessage>,
        Vec<PressOnDropButton>,
    ) {
        let scope = batches.scope();

        let write_handle = {
            let persist = Arc::clone(&storage_state.persist_clients);
            let shard_meta = sink.to_storage_metadata.clone();
            async move {
                let client = persist.open(shard_meta.persist_location).await?;
                let handle = client
                    .open_writer(
                        shard_meta.data_shard,
                        Arc::new(shard_meta.relation_desc),
                        Arc::new(UnitSchema),
                        Diagnostics::from_purpose("sink handle"),
                    )
                    .await?;
                Ok(handle)
            }
        };

        let write_frontier = Rc::new(RefCell::new(Antichain::from_elem(Timestamp::minimum())));
        storage_state
            .sink_write_frontiers
            .insert(sink_id, Rc::clone(&write_frontier));

        let (arrow_schema_with_ids, iceberg_schema) =
            match (|| -> Result<(ArrowSchema, Arc<Schema>), anyhow::Error> {
                let (arrow_schema_with_ids, iceberg_schema) =
                    relation_desc_to_iceberg_schema(&sink.from_desc)?;

                Ok(if sink.envelope == SinkEnvelope::Append {
                    // For append mode, extend the Arrow and Iceberg schemas with the user-visible
                    // `_mz_diff` and `_mz_timestamp` columns. The minter uses `iceberg_schema` to create
                    // the Iceberg table, and `write_data_files` uses `arrow_schema_with_ids` when
                    // merging metadata. Both must include these columns before any operator starts.
                    let extended_arrow = build_schema_with_append_columns(&arrow_schema_with_ids);
                    let extended_iceberg = Arc::new(
                        arrow_schema_to_schema_auto_assign_ids(&extended_arrow)
                            .context("Failed to build Iceberg schema with append columns")?,
                    );

                    (extended_arrow, extended_iceberg)
                } else {
                    (arrow_schema_with_ids, iceberg_schema)
                })
            })() {
                Ok(schemas) => schemas,
                Err(err) => {
                    // The schemas depend only on the sink's definition.
                    let err = StallingError::InvalidSchema(err).into();
                    let error_stream = std::iter::once(error_status(&err)).to_stream(scope);
                    return (error_stream, vec![]);
                }
            };

        let metrics = Arc::new(
            storage_state
                .metrics
                .get_iceberg_sink_metrics(sink_id, scope.index()),
        );

        let statistics = storage_state
            .aggregated_statistics
            .get_sink(&sink_id)
            .expect("statistics initialized")
            .clone();

        // A sink that has written bare jsonb strings must keep doing so. Its
        // retractions and equality deletes are matched against those rows by
        // value, and would miss them in the JSON encoding.
        let encoding = ArrowEncoding {
            jsonb_strings: if sink.creation_version.iceberg_jsonb_strings_as_json() {
                JsonbStringEncoding::Json
            } else {
                JsonbStringEncoding::Raw
            },
        };

        let connection_for_minter = self.clone();
        let (batch_descriptions, table_ready, mint_status, mint_button) = mint_batch_descriptions(
            format!("{sink_id}-iceberg-mint"),
            sink_id,
            batches.clone(),
            sink,
            connection_for_minter,
            storage_state.storage_configuration.clone(),
            Arc::clone(&iceberg_schema),
        );

        let connection_for_writer = self.clone();
        let (datafiles, write_status, write_button) = match sink.envelope {
            SinkEnvelope::Upsert => write_data_files::<UpsertEnvelopeHandler>(
                format!("{sink_id}-write-data-files"),
                batches,
                batch_descriptions.clone(),
                table_ready.clone(),
                sink_id,
                sink.from,
                key_is_synthetic,
                sink.as_of.clone(),
                encoding,
                connection_for_writer,
                storage_state.storage_configuration.clone(),
                Arc::new(arrow_schema_with_ids.clone()),
                Arc::clone(&metrics),
                statistics.clone(),
            ),
            SinkEnvelope::Append => write_data_files::<AppendEnvelopeHandler>(
                format!("{sink_id}-write-data-files"),
                batches,
                batch_descriptions.clone(),
                table_ready.clone(),
                sink_id,
                sink.from,
                key_is_synthetic,
                sink.as_of.clone(),
                encoding,
                connection_for_writer,
                storage_state.storage_configuration.clone(),
                Arc::new(arrow_schema_with_ids.clone()),
                Arc::clone(&metrics),
                statistics.clone(),
            ),
            SinkEnvelope::Debezium => {
                unreachable!("Iceberg sink only supports Upsert and Append envelopes")
            }
        };

        let connection_for_committer = self.clone();
        let (commit_status, commit_button) = commit_to_iceberg(
            format!("{sink_id}-commit-to-iceberg"),
            sink_id,
            sink.version,
            datafiles,
            batch_descriptions,
            table_ready,
            Rc::clone(&write_frontier),
            connection_for_committer,
            storage_state.storage_configuration.clone(),
            write_handle,
            Arc::clone(&metrics),
            statistics,
        );

        let running_status = Some(HealthStatusMessage {
            id: None,
            update: HealthStatusUpdate::running(),
            namespace: StatusNamespace::Iceberg,
        })
        .to_stream(scope);

        let statuses =
            scope.concatenate([running_status, mint_status, write_status, commit_status]);

        (statuses, vec![mint_button, write_button, commit_button])
    }
}
