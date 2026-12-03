// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

fn main() {
    let mut config = prost_build::Config::new();
    config
        .protoc_executable(mz_build_tools::protoc())
        .btree_map(["."]);
    tonic_prost_build::configure()
        .compile_with_config(
            config,
            &["proto/materialize/source/v1/source.proto"],
            &["proto"],
        )
        .unwrap_or_else(|e| panic!("{e}"));
}
