// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Types related to Spanner sources.
//!
//! The timestamp of a Spanner source is [`MzOffset`], holding a commit
//! timestamp in microseconds since the Unix epoch. The source only writes to
//! its tables. Its own collection is empty.
//!
//! Every replica rebuilds a table as of the `initial_ts` of its export before
//! it applies later changes, so that all of them produce the same history.
//! The details of an export are compatible with any alteration, because the
//! source checks the description against the upstream table as it reads.

use std::sync::LazyLock;
use std::time::Duration;

use mz_dyncfg::{Config, ParameterScope};
use mz_ore::future::InTask;
use mz_repr::{CatalogItemId, GlobalId, RelationDesc, SqlScalarType};
use mz_spanner_util::timestamp::CommitTimestamp;
use serde::{Deserialize, Serialize};
use timely::progress::Antichain;

use crate::AlterCompatible;
use crate::connections::inline::{
    ConnectionAccess, ConnectionResolver, InlinedConnection, IntoInlineConnection,
    ReferencedConnection,
};
use crate::controller::AlterError;
use crate::sources::{MzOffset, SourceConnection};

include!(concat!(
    env!("OUT_DIR"),
    "/mz_storage_types.sources.spanner.rs"
));

/// Bounds how stale an idle source can be.
pub const HEARTBEAT_INTERVAL: Config<Duration> = Config::new(
    "spanner_source_heartbeat_interval",
    Duration::from_secs(1),
    "Interval at which idle Spanner change stream partitions report progress. \
    Spanner accepts 100ms to 300s.",
    ParameterScope::Replica,
);

pub const SNAPSHOT_PROGRESS_REPORT_INTERVAL: Config<Duration> = Config::new(
    "spanner_source_snapshot_progress_report_interval",
    Duration::from_secs(2),
    "Interval at which a running Spanner snapshot reports its progress.",
    ParameterScope::Replica,
);

pub const READ_STALL_TIMEOUT: Config<Duration> = Config::new(
    "spanner_source_read_stall_timeout",
    mz_spanner_util::config::DEFAULT_READ_STALL_TIMEOUT,
    "How long a Spanner read outside the change stream, such as a snapshot, may receive \
    nothing before it fails and the source restarts.",
    ParameterScope::Replica,
);

pub static SPANNER_PROGRESS_DESC: LazyLock<RelationDesc> = LazyLock::new(|| {
    RelationDesc::builder()
        .with_column(
            "commit_timestamp_micros",
            SqlScalarType::UInt64.nullable(true),
        )
        .finish()
});

impl From<CommitTimestamp> for MzOffset {
    fn from(ts: CommitTimestamp) -> Self {
        MzOffset::from(ts.micros())
    }
}

impl From<MzOffset> for CommitTimestamp {
    fn from(offset: MzOffset) -> Self {
        CommitTimestamp::from_micros(offset.offset)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SpannerSourceConnection<C: ConnectionAccess = InlinedConnection> {
    pub connection_id: CatalogItemId,
    pub connection: C::Spanner,
    pub change_stream: String,
}

impl SpannerSourceConnection<InlinedConnection> {
    /// Returns a frontier that every transaction committed before this call
    /// is behind.
    pub async fn fetch_write_frontier(
        self,
        storage_configuration: &crate::configuration::StorageConfiguration,
    ) -> Result<Antichain<MzOffset>, anyhow::Error> {
        let client = self
            .connection
            .connect(storage_configuration, InTask::No)
            .await?;
        let now = mz_spanner_util::inspect::strong_read_timestamp(&client).await?;
        Ok(Antichain::from_elem(MzOffset::from(now.step_forward())))
    }
}

impl<R: ConnectionResolver> IntoInlineConnection<SpannerSourceConnection, R>
    for SpannerSourceConnection<ReferencedConnection>
{
    fn into_inline_connection(self, r: R) -> SpannerSourceConnection {
        let SpannerSourceConnection {
            connection_id,
            connection,
            change_stream,
        } = self;
        SpannerSourceConnection {
            connection_id,
            connection: r.resolve_connection(connection).unwrap_spanner(),
            change_stream,
        }
    }
}

impl<C: ConnectionAccess> SourceConnection for SpannerSourceConnection<C> {
    fn name(&self) -> &'static str {
        "spanner"
    }

    fn external_reference(&self) -> Option<&str> {
        Some(&self.change_stream)
    }

    fn default_key_desc(&self) -> RelationDesc {
        RelationDesc::empty()
    }

    fn default_value_desc(&self) -> RelationDesc {
        RelationDesc::empty()
    }

    fn timestamp_desc(&self) -> RelationDesc {
        SPANNER_PROGRESS_DESC.clone()
    }

    fn connection_id(&self) -> Option<CatalogItemId> {
        Some(self.connection_id)
    }

    fn supports_read_only(&self) -> bool {
        false
    }

    fn prefers_single_replica(&self) -> bool {
        true
    }
}

impl<C: ConnectionAccess> AlterCompatible for SpannerSourceConnection<C> {
    fn alter_compatible(&self, id: GlobalId, other: &Self) -> Result<(), AlterError> {
        if self == other {
            return Ok(());
        }
        let SpannerSourceConnection {
            connection_id,
            connection,
            change_stream,
        } = self;

        let compatibility_checks = [
            (connection_id == &other.connection_id, "connection_id"),
            (
                connection.alter_compatible(id, &other.connection).is_ok(),
                "connection",
            ),
            (change_stream == &other.change_stream, "change_stream"),
        ];
        for (compatible, field) in compatibility_checks {
            if !compatible {
                tracing::warn!(
                    "SpannerSourceConnection incompatible at {field}:\nself:\n{:#?}\n\nother\n{:#?}",
                    self,
                    other
                );
                return Err(AlterError { id });
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SpannerSourceExportDetails {
    pub table: mz_spanner_util::desc::SpannerTableDesc,
    pub text_columns: Vec<String>,
    pub exclude_columns: Vec<String>,
    /// A commit timestamp at which `table` described the upstream table.
    pub initial_ts: MzOffset,
}

impl AlterCompatible for SpannerSourceExportDetails {
    fn alter_compatible(&self, _id: GlobalId, _other: &Self) -> Result<(), AlterError> {
        let Self {
            table: _,
            text_columns: _,
            exclude_columns: _,
            initial_ts: _,
        } = self;
        Ok(())
    }
}
