// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! A source connector that calls an out-of-process connector over gRPC.
//!
//! The protocol, `proto/materialize/source/v1/source.proto`, maps the `mz-source-sdk` contract one
//! to one, so [`CONNECTOR`] is a plain [`SourceConnector`](mz_source_sdk::SourceConnector) and
//! Materialize drives and validates it like any in-process connector. The remote end can be
//! written in any language. `misc/source-sdk-python` is a Python SDK for it.

mod connector;
pub mod proto;

pub use crate::connector::{CONNECTOR, GrpcConnector};
