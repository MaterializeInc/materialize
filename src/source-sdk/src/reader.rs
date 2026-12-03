// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The data plane: snapshots and the change stream.

use async_trait::async_trait;

use crate::catalog::Column;
use crate::error::ConnectorError;
use crate::offset::Offset;
use crate::types::{Key, Row};

/// Names a table within one reader. Materialize assigns it, and it means nothing outside that
/// reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableId(pub u32);

/// Reads one source's upstream in a cluster replica.
///
/// Materialize calls [`snapshot`](Self::snapshot) and [`stream`](Self::stream) concurrently, and
/// polls [`upstream_frontier`](Self::upstream_frontier) and [`revalidate`](Self::revalidate) on
/// timers while they run. It cancels work by dropping the returned futures, and after any error it
/// drops the reader and opens a new one, so a reader must not start work that outlives its futures
/// or itself (see [`ConnectorContext::spawn`](crate::ConnectorContext::spawn)).
///
/// Materialize handles an error from any method except [`committed`](Self::committed) the same
/// way, by its [`ErrorKind`](crate::ErrorKind) and [`ErrorScope`](crate::ErrorScope). A definite
/// error takes effect at the frontier the stream has reached, and a new reader resumes the
/// remaining tables from there. The exception is a transient error from
/// [`upstream_frontier`](Self::upstream_frontier), which Materialize retries at the next probe,
/// up to a few times in a row.
///
/// Output must be a deterministic function of the upstream history. Reading the same history
/// again, after a restart or on another replica, must produce the same changes at the same
/// offsets.
#[async_trait]
pub trait SourceReader: Send + Sync {
    /// Returns a frontier `U` such that every upstream change with offset `< U` has committed
    /// upstream, and [`stream`](Self::stream) will eventually report progress to at least `U`.
    ///
    /// Materialize binds its timestamps to upstream offsets with this value, so a frontier the
    /// stream never reaches stalls the source. The value may go backwards between calls.
    /// Materialize uses the largest it has seen.
    async fn upstream_frontier(&self) -> Result<Offset, ConnectorError>;

    /// Checks that the upstream still matches what the reader's tables were created from, for
    /// example that no table was dropped or replaced.
    ///
    /// Materialize calls it once after [`open`](crate::SourceConnector::open), before
    /// [`snapshot`](Self::snapshot) and [`stream`](Self::stream), and then on a timer while the
    /// reader runs, so a connector needs no polling loop of its own. It reports a table dropped
    /// upstream as a definite error scoped to that table, so that only that table stops. A table
    /// dropped before the reader opened must fail the first call. One dropped later must fail a
    /// later call, unless the stream reports it first.
    async fn revalidate(&self) -> Result<(), ConnectorError> {
        Ok(())
    }

    /// Writes a snapshot of each table in `tables` to `out`.
    ///
    /// A snapshot at frontier `F` holds exactly the effect of every change with offset `< F`.
    /// Under [`SnapshotMode::ExactAt`](crate::SnapshotMode::ExactAt) each table's snapshot is at
    /// the requested frontier. Under [`SnapshotMode::AtCurrent`](crate::SnapshotMode::AtCurrent)
    /// it may be at any frontier at or past the requested one, and Materialize rewinds the
    /// difference using the changes that [`stream`](Self::stream) reports. Either way,
    /// [`SnapshotWriter::start`] reports the frontier actually used.
    async fn snapshot(
        &self,
        tables: &[SnapshotTable],
        out: &mut dyn SnapshotWriter,
    ) -> Result<(), ConnectorError>;

    /// Writes every change with offset `>= from` for all of the reader's tables to `out`, with
    /// progress statements, until the future is dropped or fails, or the upstream closes.
    ///
    /// A stream that is caught up waits for new changes. It returns only to report
    /// [`StreamEnd::UpstreamClosed`].
    async fn stream(
        &self,
        from: Offset,
        out: &mut dyn ChangeWriter,
    ) -> Result<StreamEnd, ConnectorError>;

    /// Informs the reader that Materialize has durably committed every change with offset
    /// `< frontier` for all of the reader's tables, so the upstream may release them.
    ///
    /// Frontiers never decrease, but calls may be skipped, and Materialize never calls this in
    /// read-only mode. Correctness must not depend on it: a new reader resumes from the frontier
    /// passed to `stream`, not from the last one acknowledged here. Materialize logs errors and
    /// retries with the next frontier, except that a contract violation or an internal error
    /// stalls the source.
    ///
    /// NOTE: The frontier covers only this reader's tables. A table being added to the source has
    /// a snapshot frontier pinned at `CREATE TABLE`, which can be below `frontier`, and the next
    /// reader streams that table from its pinned frontier. A connector that releases upstream
    /// history here can therefore release changes that reader needs. Until Materialize holds
    /// acknowledgements for pending tables, such a connector must keep history it can still be
    /// asked for (design doc, open question 11).
    async fn committed(&self, frontier: Offset) -> Result<(), ConnectorError> {
        let _ = frontier;
        Ok(())
    }
}

/// Why [`SourceReader::stream`] returned without an error.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamEnd {
    /// The upstream will never produce another change, which closes the source.
    UpstreamClosed,
}

/// A table to snapshot and the frontier Materialize requests for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotTable {
    pub table: TableId,
    pub frontier: Offset,
}

/// Receives the output of one [`SourceReader::snapshot`] call.
///
/// For each requested table the connector calls [`start`](Self::start) once, then
/// [`schema`](Self::schema) and [`rows`](Self::rows) any number of times, then
/// [`finish`](Self::finish) once. Tables may interleave. Within one snapshot the rows of an
/// `Upsert` table have distinct keys.
///
/// Materialize checks each call against this protocol and the rest of the contract where it can,
/// and fails the call with [`ErrorKind::ContractViolation`](crate::ErrorKind::ContractViolation).
/// The connector must then stop and return that error.
#[async_trait]
pub trait SnapshotWriter: Send {
    /// Begins `table`'s snapshot, taken at `frontier`.
    async fn start(&mut self, table: TableId, frontier: Offset) -> Result<(), ConnectorError>;

    /// Declares the columns of `table`'s following rows, as [`ChangeWriter::schema`] does.
    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError>;

    /// Writes rows of `table`.
    async fn rows(&mut self, table: TableId, rows: Vec<Row>) -> Result<(), ConnectorError>;

    /// Ends `table`'s snapshot. Materialize treats it as complete only after this call.
    async fn finish(&mut self, table: TableId) -> Result<(), ConnectorError>;
}

/// Receives the output of [`SourceReader::stream`].
///
/// All changes that share an offset form one atomic unit, which Materialize makes visible
/// together. They may span several [`changes`](Self::changes) calls. An offset is complete once a
/// call carries a larger offset or [`progress`](Self::progress) passes it. Offsets passed to
/// `changes` are valid change offsets (see [`Offset`]), never decrease, and are never below the
/// last progress frontier.
///
/// The order of changes within an offset is the connector's choice, but it must be deterministic
/// and must not depend on the order of [`OpenRequest::tables`](crate::OpenRequest::tables). It
/// matters when several changes to the same key of an `Upsert` table share an offset, because the
/// one sent last wins. Sorting by upstream transaction id is one deterministic order.
///
/// Materialize holds the changes of an offset in memory until the offset is complete. An offset
/// larger than the `storage_source_sdk_max_offset_bytes` system parameter stalls the source until
/// the parameter is raised.
///
/// Materialize checks each call against this contract and fails it with
/// [`ErrorKind::ContractViolation`](crate::ErrorKind::ContractViolation). The connector must then
/// stop and return that error.
#[async_trait]
pub trait ChangeWriter: Send {
    /// Declares the columns of `table`'s following rows.
    ///
    /// A table's rows start out in the order of [`ReaderTable::columns`](crate::ReaderTable).
    /// When the upstream schema changes, the connector declares the new columns before sending
    /// rows in the new shape. Materialize matches declared columns to the columns it ingests by
    /// name: extra columns are ignored, and a missing ingested column or a changed type becomes a
    /// definite error for the table.
    ///
    /// Nullability is not part of the match. A null in a column the connector declared
    /// non-nullable is a contract violation. A null in a column the connector declared nullable,
    /// but that Materialize ingests as `NOT NULL`, is an error for that row only.
    async fn schema(&mut self, table: TableId, columns: Vec<Column>) -> Result<(), ConnectorError>;

    /// Writes changes at `offset`.
    async fn changes(&mut self, offset: Offset, changes: Vec<Change>)
    -> Result<(), ConnectorError>;

    /// States that no later change will have an offset `< frontier`. Frontiers never decrease,
    /// and never fall below the `from` that [`SourceReader::stream`] was called with.
    async fn progress(&mut self, frontier: Offset) -> Result<(), ConnectorError>;
}

/// A change to one row of one table.
#[derive(Clone, Debug, PartialEq)]
pub struct Change {
    pub table: TableId,
    pub kind: ChangeKind,
}

/// The kinds of change. Which ones a table accepts depends on its
/// [`ChangeShape`](crate::catalog::ChangeShape).
#[derive(Clone, Debug, PartialEq)]
pub enum ChangeKind {
    /// For `Upsert` tables: the full new row, replacing any row with the same key.
    Upsert(Row),
    /// For `Upsert` tables: removes the row with this key, if there is one.
    Delete(Key),
    /// For `Differential` tables: adds this row.
    Insert(Row),
    /// For `Differential` tables: removes this exact row.
    Retract(Row),
}
