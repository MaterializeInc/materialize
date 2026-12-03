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
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};

use async_trait::async_trait;

use crate::error::ConnectorError;

/// Services Materialize provides to a connector, passed to every control-plane call and carried
/// in [`OpenRequest`](crate::OpenRequest).
///
/// A connector opens network connections and starts background work only through this context,
/// so that Materialize can apply its network policy and cancel the work with the reader.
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

    /// Runs `task` in the background until it completes or the returned handle is dropped.
    ///
    /// `name` appears in Materialize's task listings. A reader keeps the handle in its own state,
    /// so dropping the reader cancels the task. A panic in the task stops only the task.
    fn spawn(&self, name: &str, task: Pin<Box<dyn Future<Output = ()> + Send>>) -> TaskHandle;
}

/// A task started by [`ConnectorContext::spawn`].
///
/// Dropping the handle aborts the task. Awaiting it waits for the task to complete, or to panic.
#[must_use = "dropping a TaskHandle aborts the task"]
pub struct TaskHandle(Pin<Box<dyn Future<Output = ()> + Send>>);

impl TaskHandle {
    /// Wraps `handle`, which must complete when the task does and abort the task when dropped.
    /// For [`ConnectorContext`] implementations.
    pub fn new(handle: impl Future<Output = ()> + Send + 'static) -> Self {
        TaskHandle(Box::pin(handle))
    }
}

impl Future for TaskHandle {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.0.as_mut().poll(cx)
    }
}

impl fmt::Debug for TaskHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TaskHandle")
    }
}
