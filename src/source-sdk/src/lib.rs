// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The contract between Materialize and source connectors.
//!
//! A connector teaches Materialize to ingest one kind of upstream system. It implements
//! [`SourceConnector`] for the control plane (option specs, connection checks, table discovery),
//! which runs in `environmentd`, and [`SourceReader`] for the data plane (snapshots and the change
//! stream), which runs in a cluster replica.
//!
//! Materialize owns all durable state. It decides where each table resumes, commits upstream
//! offsets atomically with the data, and maps [`Offset`]s to its own timestamps. A connector never
//! sees those timestamps. It reads from the frontier it is given and reports changes tagged with
//! upstream offsets, plus progress statements.
//!
//! Connector crates depend on this crate and on external crates only. Everything they exchange
//! with Materialize is defined here: [`types`] for values, [`catalog`] for discovered tables,
//! [`config`] for resolved options, [`context`] for the network and background tasks, and
//! [`error`] for failures. The design, including how
//! Materialize enforces the contract, is in `doc/developer/design/20261203_source_sdk.md`.

pub mod catalog;
pub mod config;
pub mod connector;
pub mod context;
pub mod error;
pub mod offset;
pub mod order;
pub mod reader;
pub mod spec;
#[cfg(feature = "testkit")]
pub mod testkit;
pub mod types;
pub mod validate;

#[cfg(test)]
mod tests;

pub use crate::connector::{OpenRequest, ReaderTable, SourceConnector};
pub use crate::context::{ConnectorContext, TaskHandle};
pub use crate::error::{ConnectorError, ErrorKind, ErrorScope};
pub use crate::offset::Offset;
pub use crate::reader::{
    Change, ChangeKind, ChangeWriter, SnapshotTable, SnapshotWriter, SourceReader, StreamEnd,
    TableId,
};
pub use crate::spec::{Capabilities, ConnectorInfo, OptionScope, OptionSpec, SnapshotMode};
