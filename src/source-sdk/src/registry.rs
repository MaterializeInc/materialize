// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The process-wide registry of the connectors a Materialize process links.
//!
//! The crates that plan and describe sources look connectors up here instead of depending on
//! the connector crates, so that editing a connector rebuilds only the binaries that install it.

use std::sync::OnceLock;

use crate::SourceConnector;

static REGISTRY: OnceLock<&'static [&'static dyn SourceConnector]> = OnceLock::new();

/// Installs the connectors of this process. Each binary that plans or runs sources calls it at
/// startup, before any lookup. Installing the same slice again does nothing.
///
/// # Panics
///
/// If a different slice is already installed.
pub fn install(connectors: &'static [&'static dyn SourceConnector]) {
    let installed = *REGISTRY.get_or_init(|| connectors);
    assert!(
        std::ptr::eq(installed, connectors),
        "a different source connector registry is already installed"
    );
}

/// Every installed connector.
///
/// # Panics
///
/// If [`install`] has not run. An empty registry would instead report every stored connection
/// and source as using an unknown connector.
pub fn connectors() -> &'static [&'static dyn SourceConnector] {
    REGISTRY
        .get()
        .expect("source connector registry used before it was installed at process startup")
}

/// The installed connector named `name`, if any.
///
/// # Panics
///
/// If [`install`] has not run.
pub fn connector(name: &str) -> Option<&'static dyn SourceConnector> {
    connectors()
        .iter()
        .copied()
        .find(|connector| connector.info().name == name)
}
