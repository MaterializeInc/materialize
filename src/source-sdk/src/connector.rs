// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The control plane: the connector entry point.

use std::sync::Arc;

use async_trait::async_trait;

use crate::catalog::{Discovery, TableDesc};
use crate::config::Config;
use crate::context::ConnectorContext;
use crate::error::ConnectorError;
use crate::offset::Offset;
use crate::reader::{SourceReader, TableId};
use crate::spec::{ConnectorInfo, OptionScope};

/// A source connector, the object Materialize looks up by name in its connector registry.
///
/// [`check_connection`](Self::check_connection) and [`discover`](Self::discover) run in
/// `environmentd` on behalf of a user's DDL statement, and their errors are reported to that user,
/// so [`ErrorKind`](crate::ErrorKind) and [`ErrorScope`](crate::ErrorScope) do not matter there.
/// [`upstream_frontier`](Self::upstream_frontier) runs there too.
/// [`open`](Self::open) runs in a cluster replica, where Materialize handles its errors as
/// [`SourceReader`] describes.
#[async_trait]
pub trait SourceConnector: Send + Sync + 'static {
    /// Describes the connector. Must return the same value for the life of the process.
    fn info(&self) -> &ConnectorInfo;

    /// Checks rules across options that [`OptionSpec`](crate::OptionSpec)s cannot express, such as
    /// "set exactly one of A and B".
    ///
    /// Runs while planning, so it must not do I/O. Materialize does not call it when re-planning
    /// stored statements at boot, so tightening it never breaks existing objects.
    fn validate_config(&self, scope: OptionScope, config: &Config) -> Result<(), ConnectorError> {
        let _ = (scope, config);
        Ok(())
    }

    /// Checks that the upstream is reachable and accepts the connection's credentials.
    async fn check_connection(
        &self,
        cx: &dyn ConnectorContext,
        connection: &Config,
    ) -> Result<(), ConnectorError>;

    /// Lists the upstream tables that a source with these options can ingest, and explains the
    /// ones it cannot (see [`Discovery`]).
    ///
    /// Runs when a source or table is created and on `ALTER SOURCE ... REFRESH REFERENCES`. This
    /// is where a connector rejects upstream configuration its reader cannot handle correctly,
    /// with a hint on how to fix it, because a failure here creates nothing. Materialize does not
    /// call [`check_connection`](Self::check_connection) first, so an unreachable upstream or a
    /// rejected credential must fail here with the same error.
    async fn discover(
        &self,
        cx: &dyn ConnectorContext,
        connection: &Config,
        source: &Config,
    ) -> Result<Discovery, ConnectorError>;

    /// Returns the upstream frontier, as
    /// [`SourceReader::upstream_frontier`] defines it,
    /// without opening a reader.
    ///
    /// Materialize records the result as the snapshot frontier of each table it creates, and
    /// uses it for real-time recency. When it creates tables, it calls this after
    /// [`discover`](Self::discover), so every change discovery saw is below the frontier.
    async fn upstream_frontier(
        &self,
        cx: &dyn ConnectorContext,
        connection: &Config,
        source: &Config,
    ) -> Result<Offset, ConnectorError>;

    /// Opens a reader for `request.tables`.
    ///
    /// A source without tables is opened with none. Materialize then only polls the reader's
    /// [`upstream_frontier`](SourceReader::upstream_frontier), and retries a definite error like
    /// a transient one, because there is no table to end.
    async fn open(&self, request: OpenRequest) -> Result<Box<dyn SourceReader>, ConnectorError>;
}

/// Everything a reader needs, rebuilt by Materialize from its catalog for every
/// [`SourceConnector::open`] call.
#[derive(Clone, Debug)]
pub struct OpenRequest {
    /// For the reader to keep and to connect with.
    pub context: Arc<dyn ConnectorContext>,
    pub connection: Config,
    pub source: Config,
    pub tables: Vec<ReaderTable>,
}

/// A table a reader serves.
#[derive(Clone, Debug)]
pub struct ReaderTable {
    /// Names the table in writer calls.
    pub id: TableId,
    /// The table as discovered when it was created. Its columns are the table's initial row
    /// schema, see [`ChangeWriter::schema`](crate::ChangeWriter::schema).
    pub desc: TableDesc,
    /// The names of the columns Materialize ingests, in the order of `desc.columns`: all of them
    /// except those the user excluded with `EXCLUDE COLUMNS`, which never include a key column.
    ///
    /// A reader may leave the other columns out of its rows, after declaring the narrower schema.
    /// Otherwise Materialize ignores their values.
    pub ingested: Vec<String>,
    pub options: Config,
}
