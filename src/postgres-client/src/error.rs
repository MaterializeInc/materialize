// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! [PostgresClient](crate::PostgresClient)-related errors.

use std::fmt;

use deadpool_postgres::tokio_postgres;
use google_cloud_auth::errors::CredentialsError;

/// An error opening or recycling a pooled connection.
#[derive(Debug)]
pub enum ConnectionError {
    /// An error from Postgres.
    Postgres(tokio_postgres::Error),
    /// An error fetching the access token that IAM authentication uses as the
    /// password.
    Token(CredentialsError),
}

impl fmt::Display for ConnectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnectionError::Postgres(e) => fmt::Display::fmt(e, f),
            ConnectionError::Token(e) => write!(f, "fetching IAM access token: {e}"),
        }
    }
}

impl std::error::Error for ConnectionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ConnectionError::Postgres(e) => e.source(),
            ConnectionError::Token(e) => e.source(),
        }
    }
}

impl From<tokio_postgres::Error> for ConnectionError {
    fn from(e: tokio_postgres::Error) -> Self {
        ConnectionError::Postgres(e)
    }
}

/// An error getting a connection from the pool.
pub type PoolError = deadpool::managed::PoolError<ConnectionError>;

/// An error coming from Postgres.
#[derive(Debug)]
pub enum PostgresError {
    /// A determinate error from Postgres.
    Determinate(anyhow::Error),
    /// An indeterminate error from Postgres.
    Indeterminate(anyhow::Error),
}

impl std::fmt::Display for PostgresError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PostgresError::Determinate(x) => std::fmt::Display::fmt(x, f),
            PostgresError::Indeterminate(x) => std::fmt::Display::fmt(x, f),
        }
    }
}

impl std::error::Error for PostgresError {}

/// An impl of PartialEq purely for convenience in tests and debug assertions.
#[cfg(any(test, debug_assertions))]
impl PartialEq for PostgresError {
    fn eq(&self, other: &Self) -> bool {
        self.to_string() == other.to_string()
    }
}

impl From<anyhow::Error> for PostgresError {
    fn from(inner: anyhow::Error) -> Self {
        PostgresError::Indeterminate(inner)
    }
}

impl From<std::io::Error> for PostgresError {
    fn from(x: std::io::Error) -> Self {
        PostgresError::Indeterminate(anyhow::Error::new(x))
    }
}

impl From<deadpool_postgres::tokio_postgres::Error> for PostgresError {
    fn from(e: deadpool_postgres::tokio_postgres::Error) -> Self {
        let code = match e.as_db_error().map(|x| x.code()) {
            Some(x) => x,
            None => return PostgresError::Indeterminate(anyhow::Error::new(e)),
        };
        match code {
            // Feel free to add more things to this allowlist as we encounter
            // them as long as you're certain they're determinate.
            &deadpool_postgres::tokio_postgres::error::SqlState::T_R_SERIALIZATION_FAILURE => {
                PostgresError::Determinate(anyhow::Error::new(e))
            }
            _ => PostgresError::Indeterminate(anyhow::Error::new(e)),
        }
    }
}

impl From<ConnectionError> for PostgresError {
    fn from(e: ConnectionError) -> Self {
        match e {
            ConnectionError::Postgres(e) => PostgresError::from(e),
            ConnectionError::Token(e) => PostgresError::Indeterminate(anyhow::Error::new(e)),
        }
    }
}

impl From<PoolError> for PostgresError {
    fn from(x: PoolError) -> Self {
        match x {
            // We have logic for turning a connection error into a
            // PostgresError, so use it.
            PoolError::Backend(x) => PostgresError::from(x),
            x => PostgresError::Indeterminate(anyhow::Error::new(x)),
        }
    }
}

impl From<tokio::task::JoinError> for PostgresError {
    fn from(x: tokio::task::JoinError) -> Self {
        PostgresError::Indeterminate(anyhow::Error::new(x))
    }
}
