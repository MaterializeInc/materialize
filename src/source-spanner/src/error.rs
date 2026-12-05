// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Errors, classified as transient or definite.

use google_cloud_gax::error::rpc::Code;
use mz_source_sdk::Offset;

use crate::types::CommitTs;

/// An engine error.
///
/// [`Error::is_transient`] separates errors worth retrying (from the last
/// emitted progress offset) from definite ones that retrying cannot fix.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    /// A Spanner RPC failed.
    #[error("{context}: {source}")]
    Spanner {
        context: String,
        transient: bool,
        #[source]
        source: google_cloud_spanner::Error,
    },
    /// The requested start offset is older than the change stream retains.
    /// Recovering needs a new snapshot.
    #[error(
        "cannot read change stream {stream} from {}: it is outside the stream's retention \
         period or before the stream was created ({message})",
        CommitTs(*.start)
    )]
    StartOutsideRetention {
        stream: String,
        start: Offset,
        message: String,
    },
    /// The change stream does not exist (or was dropped).
    #[error("change stream {0} does not exist")]
    ChangeStreamNotFound(String),
    /// The change stream exists but is configured in a way that cannot be
    /// ingested correctly. Each problem names the stream, and `fixes` holds
    /// the statements that fix them.
    #[error("{}", problems.join("\n"))]
    InvalidChangeStream {
        stream: String,
        problems: Vec<String>,
        fixes: Vec<String>,
    },
    /// An ingested table was dropped, or the change stream stopped tracking
    /// it. `table` indexes the reader's tables, and `hint` says what to do.
    #[error("table {name} {detail}")]
    TableUnavailable {
        table: usize,
        name: String,
        detail: String,
        hint: String,
    },
    /// A value could not be decoded into its column type.
    #[error("cannot decode {table}.{column}: {detail}")]
    Decode {
        table: String,
        column: String,
        detail: String,
    },
    /// Spanner returned something the change stream protocol rules out.
    #[error("change stream protocol violation: {0}")]
    Protocol(String),
    /// The connection configuration is invalid.
    #[error("invalid configuration: {0}")]
    Config(String),
}

impl Error {
    /// Whether retrying (from the last emitted progress offset) can succeed.
    pub(crate) fn is_transient(&self) -> bool {
        matches!(
            self,
            Error::Spanner {
                transient: true,
                ..
            }
        )
    }

    pub(crate) fn spanner(
        context: impl Into<String>,
        source: google_cloud_spanner::Error,
    ) -> Error {
        Error::Spanner {
            context: context.into(),
            transient: is_transient(&source),
            source,
        }
    }

    /// Classifies an error from a change stream query, recognizing the
    /// definite errors that only these queries return.
    pub(crate) fn change_stream(
        stream: &str,
        start: Offset,
        source: google_cloud_spanner::Error,
    ) -> Error {
        // NOTE: Spanner distinguishes these only by message text. Retention
        // and stream-creation violations are OUT_OF_RANGE on the emulator.
        if let Some(status) = source.status() {
            let message = &status.message;
            if message.contains("too far in the past") {
                return Error::StartOutsideRetention {
                    stream: stream.to_string(),
                    start,
                    message: message.clone(),
                };
            }
            if status.code == Code::NotFound && message.contains("Change Stream not found") {
                return Error::ChangeStreamNotFound(stream.to_string());
            }
        }
        Error::spanner(format!("reading change stream {stream}"), source)
    }
}

fn is_transient(err: &google_cloud_spanner::Error) -> bool {
    match err.status() {
        // Credential and permission failures are retried as a stalled source:
        // an operator can fix them without recreating anything.
        Some(status) => matches!(
            status.code,
            Code::Unavailable
                | Code::Aborted
                | Code::DeadlineExceeded
                | Code::ResourceExhausted
                | Code::Internal
                | Code::Unknown
                | Code::Cancelled
                | Code::Unauthenticated
                | Code::PermissionDenied
        ),
        None => !(err.is_serialization() || err.is_deserialization() || err.is_binding()),
    }
}
