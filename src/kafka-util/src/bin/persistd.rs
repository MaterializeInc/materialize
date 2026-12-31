// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::net::TcpListener;

use anyhow::{Context, Result, ensure};

#[tokio::main]
async fn main() -> Result<()> {
    let bind = std::env::var("MZ_KAFKA_IO_BIND").unwrap_or_else(|_| "127.0.0.1:19747".into());
    let brokers =
        std::env::var("MZ_KAFKA_IO_BROKERS").context("set the permitted bootstrap broker list")?;
    ensure!(
        !brokers.is_empty() && !brokers.contains('\0'),
        "invalid broker list"
    );
    let listener = TcpListener::bind(&bind)?;
    eprintln!(
        "experimental Kafka I/O service listening on {}",
        listener.local_addr()?
    );
    mz_kafka_util::remote::serve(listener, brokers).await
}
