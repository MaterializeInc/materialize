// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Errors that cross the connector boundary.

use std::error::Error;
use std::fmt;
use std::sync::Arc;

use crate::reader::TableId;

/// How Materialize reacts to a [`ConnectorError`] from the data plane.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// Retrying may succeed, for example after a network failure or an expired credential.
    ///
    /// Materialize reports the source as stalled, drops the reader, backs off, opens a new reader
    /// and resumes streaming from the last frontier it observed. A snapshot in progress restarts
    /// from the beginning, so a connector should retry cheap transient failures itself when it can
    /// do so without changing its output.
    Transient,
    /// A fact about the upstream that retrying cannot change, such as a dropped table or a resume
    /// point past the upstream's retention.
    ///
    /// Materialize records it permanently in the error collection of the affected tables at the
    /// reader's current frontier and stops ingesting them. It must therefore be deterministic: the
    /// same upstream history must produce the same definite errors.
    Definite,
    /// A bug in the connector, such as an option its spec does not declare, a state its code
    /// assumed impossible, or a writer call that breaks this crate's contract.
    ///
    /// Materialize stalls the source and keeps retrying. A [`Definite`](Self::Definite) error
    /// would make the bug a permanent part of the data, while a fixed release resumes a stalled
    /// source with its data intact. Materialize also reports a panic in connector code this way.
    Internal,
}

/// Which tables a definite error applies to. Errors of every other kind affect the whole reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorScope {
    /// Every table the reader has streamed to. A table that only starts at a later offset, such
    /// as one whose snapshot is pending, is retried by a reader that starts there.
    Source,
    /// One table of the reader.
    Table(TableId),
}

/// An error reported by a connector, or by Materialize to a connector.
#[derive(Clone, Debug)]
pub struct ConnectorError {
    kind: ErrorKind,
    scope: ErrorScope,
    message: String,
    detail: Option<String>,
    hint: Option<String>,
    cause: Option<Arc<dyn Error + Send + Sync>>,
}

impl ConnectorError {
    fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        ConnectorError {
            kind,
            scope: ErrorScope::Source,
            message: message.into(),
            detail: None,
            hint: None,
            cause: None,
        }
    }

    /// A transient error. See [`ErrorKind::Transient`].
    pub fn transient(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Transient, message)
    }

    /// A definite error scoped to the whole source. See [`ErrorKind::Definite`].
    pub fn definite(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Definite, message)
    }

    /// An internal error. See [`ErrorKind::Internal`].
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Internal, message)
    }

    /// Scopes the error to one table.
    pub fn for_table(mut self, table: TableId) -> Self {
        self.scope = ErrorScope::Table(table);
        self
    }

    /// Adds detail shown to users below the message.
    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// Adds a hint telling users how to resolve the error.
    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    /// Records the underlying error, available through [`Error::source`] and shown to users
    /// with the detail (see [`explanation`](Self::explanation)).
    pub fn with_cause(mut self, cause: impl Error + Send + Sync + 'static) -> Self {
        self.cause = Some(Arc::new(cause));
        self
    }

    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    pub fn scope(&self) -> ErrorScope {
        self.scope
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    pub fn detail(&self) -> Option<&str> {
        self.detail.as_deref()
    }

    pub fn hint(&self) -> Option<&str> {
        self.hint.as_deref()
    }

    /// The detail and the chain of causes, joined by `: `, for a surface that shows the message
    /// and the hint in fields of their own.
    ///
    /// A cause whose text the message, the detail or an earlier cause already contains is left
    /// out, because connectors often build the message from the cause.
    pub fn explanation(&self) -> Option<String> {
        let mut parts: Vec<String> = self.detail.iter().cloned().collect();
        let mut cause = self.source();
        while let Some(error) = cause {
            let text = error.to_string();
            if !self.message.contains(&text) && !parts.iter().any(|part| part.contains(&text)) {
                parts.push(text);
            }
            cause = error.source();
        }
        (!parts.is_empty()).then(|| parts.join(": "))
    }
}

/// Prints the message. The alternate form (`{:#}`) adds the
/// [`explanation`](ConnectorError::explanation) and the hint, for logs and test output.
impl fmt::Display for ConnectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)?;
        if !f.alternate() {
            return Ok(());
        }
        if let Some(explanation) = self.explanation() {
            write!(f, ": {explanation}")?;
        }
        if let Some(hint) = &self.hint {
            write!(f, " (hint: {hint})")?;
        }
        Ok(())
    }
}

impl Error for ConnectorError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        let cause: &(dyn Error + 'static) = self.cause.as_deref()?;
        Some(cause)
    }
}
