// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Services Materialize provides to a connector.

use std::fmt;
use std::net::SocketAddr;

use async_trait::async_trait;

use crate::error::ConnectorError;

/// Services Materialize provides to a connector, passed to every control-plane call and carried
/// in [`OpenRequest`](crate::OpenRequest).
///
/// A connector opens network connections only through this context, so that Materialize can apply
/// its network policy.
#[async_trait]
pub trait ConnectorContext: fmt::Debug + Send + Sync {
    /// Resolves `host` and returns the addresses the connector may connect to on `port`.
    ///
    /// Fails if Materialize's network policy rejects any resolved address, for example a private
    /// address in a cloud environment. Errors are transient, since DNS and the policy can change.
    /// The connector must connect to the returned addresses instead of resolving `host` again,
    /// because a DNS change between the check and the connection would bypass the policy. TLS
    /// still verifies the certificate against `host`.
    async fn check_address(&self, host: &str, port: u16)
    -> Result<Vec<SocketAddr>, ConnectorError>;
}
