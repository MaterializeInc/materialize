// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Every use of the Spanner client library goes through this crate.
//!
//! [`SpannerError::is_definite`] tells the errors that repeating the request
//! cannot fix from the ones that may be an outage. Spanner uses `OUT_OF_RANGE`
//! for a timestamp that fell out of retention and `NOT_FOUND` for a dropped
//! database. A dropped change stream fails a query in progress with
//! `NOT_FOUND` and a new one with `INVALID_ARGUMENT`. Spanner also answers
//! `NOT_FOUND` for a session it has expired, which a new session recovers
//! from, so that answer is not definite. Any other answer may be an outage.

pub mod admin;
pub mod cdc;
pub mod config;
pub mod decode;
pub mod desc;
pub mod inspect;
pub mod record;
pub mod snapshot;
#[cfg(test)]
mod tests;
pub mod timestamp;
pub mod tracker;
pub mod types;

pub use desc::{ProtoSpannerColumnDesc, ProtoSpannerTableDesc};
pub use google_cloud_spanner as client;

/// Quotes a GoogleSQL identifier.
pub fn quote_identifier(identifier: &str) -> String {
    format!("`{}`", identifier.replace('\\', "\\\\").replace('`', "\\`"))
}

#[derive(Debug, thiserror::Error)]
pub enum SpannerError {
    #[error(transparent)]
    Client(#[from] google_cloud_spanner::Error),
    #[error(transparent)]
    Decode(#[from] SpannerDecodeError),
    #[error("failed to build the Spanner client: {0}")]
    Builder(#[from] google_cloud_gax::client_builder::Error),
    #[error("timed out connecting to Spanner after {0:?}")]
    ConnectTimeout(std::time::Duration),
    #[error("Spanner sent nothing for {after:?} while {what}")]
    Stalled {
        what: &'static str,
        after: std::time::Duration,
    },
    #[error("change stream: {0}")]
    ChangeStream(String),
    #[error("programming error: {0}")]
    ProgrammingError(String),
    #[error(transparent)]
    Generic(#[from] anyhow::Error),
}

/// A value from Spanner that does not fit the column it belongs to.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SpannerDecodeError {
    #[error("column {column}: expected {expected}, found {found}")]
    InvalidValue {
        column: String,
        expected: &'static str,
        found: String,
    },
    #[error("column {0} is missing")]
    MissingColumn(String),
    #[error("column {0} is NOT NULL but the value is NULL")]
    UnexpectedNull(String),
    #[error("malformed change record values: {0}")]
    MalformedMod(String),
    #[error("expected {expected} columns, found {found}")]
    ColumnCount { expected: usize, found: usize },
}

impl SpannerError {
    pub fn code(&self) -> Option<google_cloud_gax::error::rpc::Code> {
        match self {
            SpannerError::Client(e) => e.status().map(|s| s.code),
            _ => None,
        }
    }

    pub fn is_out_of_range(&self) -> bool {
        self.code() == Some(google_cloud_gax::error::rpc::Code::OutOfRange)
    }

    /// Whether repeating the request cannot succeed.
    pub fn is_definite(&self) -> bool {
        use google_cloud_gax::error::rpc::Code;
        match self {
            SpannerError::Client(e) => match self.code() {
                Some(Code::OutOfRange | Code::InvalidArgument) => true,
                // NOTE: An expired session is not definite, see the crate docs.
                Some(Code::NotFound) => !e
                    .status()
                    .is_some_and(|status| status.message.contains("Session")),
                _ => false,
            },
            SpannerError::Decode(_) => true,
            SpannerError::Builder(_)
            | SpannerError::ConnectTimeout(_)
            | SpannerError::Stalled { .. }
            | SpannerError::ChangeStream(_)
            | SpannerError::ProgrammingError(_)
            | SpannerError::Generic(_) => false,
        }
    }
}
