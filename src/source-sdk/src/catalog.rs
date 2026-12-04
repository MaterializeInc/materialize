// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Upstream tables as a connector discovers them.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::types::DataType;

/// The result of [`SourceConnector::discover`](crate::SourceConnector::discover).
///
/// Besides the tables a source can ingest, it lists what the connector leaves out and why, so
/// that Materialize can explain the absence to a user who names a missing table or column.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Discovery {
    /// Every upstream table the source can ingest.
    pub tables: Vec<TableDesc>,
    /// Upstream columns of `tables` that their descriptions leave out.
    #[serde(default)]
    pub excluded_columns: Vec<ExcludedColumn>,
    /// Upstream tables the source cannot ingest.
    #[serde(default)]
    pub unavailable: Vec<UnavailableTable>,
}

/// An upstream column that a [`TableDesc`] leaves out, for example because its type cannot be
/// read even as text.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExcludedColumn {
    /// The table, which must be in [`Discovery::tables`].
    pub table: TableRef,
    pub column: String,
    /// Why the column is left out, shown to users.
    pub reason: String,
}

/// An upstream table the source cannot ingest, for example one the connector's change feed does
/// not cover.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnavailableTable {
    /// Distinct from every reference in [`Discovery::tables`].
    pub reference: TableRef,
    /// Why the table cannot be ingested, shown to users.
    pub reason: String,
    /// How to make the table available, if the user can.
    pub hint: Option<String>,
}

/// One upstream table.
///
/// When a user creates a Materialize table from it, Materialize records this description in the
/// catalog. It never changes afterwards, and the reader receives it back in
/// [`ReaderTable::desc`](crate::ReaderTable::desc).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableDesc {
    pub reference: TableRef,
    pub columns: Vec<Column>,
    pub shape: ChangeShape,
    pub details: Details,
}

/// The path of an upstream table, outermost part first, for example `["schema", "table"]`.
///
/// Has one to three parts and is unique within a [`Discovery`]. Users name the table by this path,
/// and may omit leading parts where that is unambiguous.
#[derive(
    Clone,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub struct TableRef(pub Vec<String>);

impl fmt::Display for TableRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, part) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(".")?;
            }
            f.write_str(part)?;
        }
        Ok(())
    }
}

/// An upstream column.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Column {
    /// Unique within its table. Materialize matches columns across schema changes by name.
    pub name: String,
    pub ty: DataType,
    pub nullable: bool,
}

/// How a connector reports changes to a table, which decides who derives retractions.
///
/// Keys are indices into [`TableDesc::columns`].
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ChangeShape {
    /// The connector sends the full new row on insert and update, and only the key on delete.
    ///
    /// Materialize keeps the latest row per key and derives retractions from that state, so an
    /// update or delete of a key it has not seen is harmless. Prefer this shape whenever the
    /// upstream has a key.
    Upsert { key: Vec<usize> },
    /// The connector sends full-row inserts and full-row retractions.
    ///
    /// Every retraction must exactly match an earlier insert, or the table's contents go
    /// negative. `key`, if present, is a unique key Materialize may use when planning queries,
    /// without checking it.
    Differential { key: Option<Vec<usize>> },
}

/// Connector-private data about a table, recorded at creation and returned to the reader.
///
/// Materialize stores it verbatim in the catalog and never interprets it. Stored statements are
/// re-planned at every boot, so a connector must keep decoding every `version` it ever wrote.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Details {
    pub version: u32,
    pub bytes: Vec<u8>,
}
