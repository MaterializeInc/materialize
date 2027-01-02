// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Experimental whole-dataflow DDIR renderer.
//!
//! Preparation is pure: no operators, trace handles, capabilities or source tokens
//! are acquired before the entire dataflow has been validated. On refusal, the
//! caller renders the untouched LIR with the ordinary renderer. An accepted plan
//! cannot fall back at runtime: it already owns incremental state.

mod execute;
mod prepare;
mod scalar;

pub(super) use prepare::prepare_dataflow;
#[cfg(test)]
pub(super) use prepare::prepare_plan;

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(super) struct Refusal(String);

impl From<String> for Refusal {
    fn from(reason: String) -> Self {
        Self(reason)
    }
}

impl From<&str> for Refusal {
    fn from(reason: &str) -> Self {
        Self(reason.to_owned())
    }
}
