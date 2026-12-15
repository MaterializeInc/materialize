// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Code to render the ingestion dataflow of a [`SpannerSourceConnection`].
//!
//! One worker reads the change stream. A table that has no data yet, whose
//! resume upper is the minimum timestamp, is read whole at one timestamp, the
//! snapshot timestamp, and placed at the minimum timestamp. All workers share
//! that read. It runs beside the stream and every export has its own outputs,
//! so the other tables follow the stream in the meantime.
//!
//! Every replica must produce the same updates at the same times, yet each
//! picks its own snapshot timestamp. The export details therefore fix a
//! timestamp per table, `initial_ts`, the time the table was added to the
//! source. A change between `initial_ts` and the snapshot timestamp is
//! emitted at its commit timestamp and retracted at the minimum timestamp. On
//! every replica that leaves the table as of `initial_ts` at the minimum
//! timestamp, followed by the same changes. A snapshotted table needs the
//! stream from just after `initial_ts`, any other table from its resume upper.
//!
//! Errors on the error streams of the snapshot, the stream reader and the
//! progress probe become halting health updates, which restart the dataflow.

use std::collections::BTreeMap;
use std::future::Future;
use std::rc::Rc;
use std::sync::Arc;

use itertools::Itertools;
use mz_ore::error::ErrorExt;
use mz_repr::GlobalId;
use mz_spanner_util::SpannerError;
use mz_spanner_util::decode::SpannerRowDecoder;
use mz_spanner_util::desc::SpannerTableDesc;
use mz_spanner_util::timestamp::CommitTimestamp;
use mz_storage_types::errors::{DataflowError, SourceError, SourceErrorDetails};
use mz_storage_types::sources::{
    MzOffset, SourceExport, SourceExportDetails, SourceTimestamp, SpannerSourceConnection,
};
use mz_timely_util::builder_async::PressOnDropButton;
use timely::dataflow::operators::Concat;
use timely::dataflow::operators::vec::Map;
use timely::dataflow::{Scope, StreamVec};
use timely::progress::{Antichain, Timestamp};

use crate::healthcheck::{HealthStatusMessage, HealthStatusUpdate, StatusNamespace};
use crate::source::RawSourceCreationConfig;
use crate::source::types::{Probe, ResumeUppers, SourceMessage, SourceRender, StackedCollection};

mod progress;
mod replication;
mod snapshot;

#[derive(Debug, Clone)]
struct SourceOutputInfo {
    table: Arc<SpannerTableDesc>,
    /// `Err` if the table description does not fit the export's relation.
    decoder: Result<Arc<SpannerRowDecoder>, DefiniteError>,
    /// `None` once the output accepts no more data.
    resume_upper: Option<MzOffset>,
    output_index: usize,
    initial_ts: CommitTimestamp,
}

impl SourceOutputInfo {
    fn needs_snapshot(&self) -> bool {
        self.resume_upper == Some(MzOffset::minimum())
    }

    fn stream_start(&self) -> Option<CommitTimestamp> {
        match self.resume_upper? {
            upper if upper == MzOffset::minimum() => Some(self.initial_ts.step_forward()),
            upper => Some(CommitTimestamp::from(upper)),
        }
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum ReplicationError {
    #[error(transparent)]
    Transient(#[from] Rc<TransientError>),
    #[error(transparent)]
    Definite(#[from] Rc<DefiniteError>),
}

#[derive(Debug, thiserror::Error)]
pub enum TransientError {
    #[error(transparent)]
    Spanner(#[from] SpannerError),
    #[error(
        "the database is at {snapshot_ts}, before the time {initial_ts} at which table {table} \
         was added to the source"
    )]
    SnapshotBeforeInitial {
        table: String,
        snapshot_ts: CommitTimestamp,
        initial_ts: CommitTimestamp,
    },
    #[error(transparent)]
    Generic(#[from] anyhow::Error),
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum DefiniteError {
    #[error("the change stream cannot be read: {0}")]
    ChangeStream(String),
    #[error("table {table} cannot be read: {cause}")]
    Snapshot { table: String, cause: String },
    #[error("incompatible schema change for table {table}: {reason}")]
    IncompatibleSchemaChange { table: String, reason: String },
    #[error("the change stream has value capture type {found}, but {expected} is required")]
    ValueCaptureType { found: String, expected: String },
    #[error("malformed change record for table {table}: {cause}")]
    MalformedRecord { table: String, cause: String },
    #[error("programming error: {0}")]
    ProgrammingError(String),
}

impl From<DefiniteError> for DataflowError {
    fn from(val: DefiniteError) -> Self {
        let msg = val.to_string().into();
        DataflowError::SourceError(Box::new(SourceError {
            error: SourceErrorDetails::Other(msg),
            hint: None,
        }))
    }
}

impl SourceRender for SpannerSourceConnection {
    type Time = MzOffset;

    const STATUS_NAMESPACE: StatusNamespace = StatusNamespace::Spanner;

    fn render<'scope>(
        self,
        scope: Scope<'scope, MzOffset>,
        config: &RawSourceCreationConfig,
        resume_uppers: impl futures::Stream<Item = ResumeUppers<MzOffset>> + 'static,
        _start_signal: impl Future<Output = ()> + 'static,
    ) -> (
        BTreeMap<
            GlobalId,
            StackedCollection<'scope, MzOffset, Result<SourceMessage, DataflowError>>,
        >,
        StreamVec<'scope, MzOffset, HealthStatusMessage>,
        StreamVec<'scope, MzOffset, Probe<MzOffset>>,
        Vec<PressOnDropButton>,
    ) {
        let mut source_outputs = BTreeMap::new();
        for (idx, (id, export)) in config.source_exports.iter().enumerate() {
            let SourceExport {
                details,
                storage_metadata,
                data_config: _,
            } = export;

            let details = match details {
                SourceExportDetails::Spanner(details) => details,
                SourceExportDetails::None => continue,
                other => unreachable!("unexpected source export details: {other:?}"),
            };

            let decoder = details
                .table
                .decoder(&storage_metadata.relation_desc)
                .map(Arc::new)
                .map_err(|e| DefiniteError::ProgrammingError(e.to_string()));
            let resume_upper = config
                .source_resume_uppers
                .get(id)
                .expect("missing resume upper")
                .iter()
                .map(MzOffset::decode_row);

            let output_info = SourceOutputInfo {
                table: Arc::new(details.table.clone()),
                decoder,
                resume_upper: Antichain::from_iter(resume_upper).into_option(),
                output_index: idx,
                initial_ts: CommitTimestamp::from(details.initial_ts),
            };
            source_outputs.insert(*id, output_info);
        }

        let metrics = config
            .metrics
            .get_spanner_source_metrics(config.id, config.worker_id);

        let (snapshot_streams, rewinds, snapshot_errs, snapshot_token) = snapshot::render(
            scope.clone(),
            config.clone(),
            source_outputs.clone(),
            self.clone(),
            metrics.clone(),
        );

        let (repl_streams, repl_errs, running, repl_token) = replication::render(
            scope.clone(),
            config.clone(),
            source_outputs.clone(),
            self.clone(),
            metrics,
            rewinds,
        );

        let (progress_errs, progress_probes, progress_token) = progress::render(
            scope.clone(),
            config.clone(),
            self.connection.clone(),
            source_outputs,
            resume_uppers,
        );

        let mut data_collections = BTreeMap::new();
        let data_streams = snapshot_streams.into_iter().zip_eq(repl_streams);
        for (id, (snapshot, repl)) in config.source_exports.keys().zip_eq(data_streams) {
            data_collections.insert(*id, snapshot.concat(repl));
        }

        let errs = snapshot_errs.concat(repl_errs).concat(progress_errs);
        let health_errs = errs.map(move |err| {
            let err_string = err.display_with_causes().to_string();
            HealthStatusMessage {
                id: None,
                namespace: Self::STATUS_NAMESPACE,
                update: HealthStatusUpdate::halting(err_string, None),
            }
        });
        let health = running.concat(health_errs);

        (
            data_collections,
            health,
            progress_probes,
            vec![snapshot_token, repl_token, progress_token],
        )
    }
}
