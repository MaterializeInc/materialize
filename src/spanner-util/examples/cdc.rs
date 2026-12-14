// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Prints the records and the progress of a change stream.
//!
//! ```text
//! cargo run -p mz-spanner-util --example cdc -- PROJECT INSTANCE DATABASE STREAM [ENDPOINT]
//! ```
//!
//! With an endpoint, for example `http://localhost:15000`, no credentials are
//! sent. Without one, the application default credentials are used.

use std::time::Duration;

use google_cloud_auth::credentials::Builder as CredentialsBuilder;
use mz_spanner_util::cdc::{ChangeStreamEvent, ChangeStreamReader};
use mz_spanner_util::config::{Client, Config};
use mz_spanner_util::inspect;

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [project, instance, database, stream, endpoint @ ..] = args.as_slice() else {
        anyhow::bail!("usage: cdc PROJECT INSTANCE DATABASE STREAM [ENDPOINT]");
    };
    let mut config = Config::new(project, instance, database);
    match endpoint.first() {
        Some(endpoint) => config.endpoint = Some(endpoint.clone()),
        None => config.credentials = Some(CredentialsBuilder::default().build()?),
    }
    let client = Client::connect(config).await?;

    match inspect::change_stream(&client, stream).await? {
        None => anyhow::bail!("change stream {stream} does not exist"),
        Some(desc) => {
            if let Some(reason) = desc.unusable_reason() {
                println!("warning: {reason}");
            }
        }
    }

    let start = inspect::strong_read_timestamp(&client).await?;
    println!("reading {stream} from {start}");
    let mut reader = ChangeStreamReader::new(client, stream, start, Duration::from_secs(1))?;
    loop {
        match reader.next().await? {
            ChangeStreamEvent::Data(record) => {
                println!(
                    "{} {:?} {} tx={} seq={} partitions={}",
                    record.commit_timestamp,
                    record.mod_type,
                    record.table_name,
                    record.server_transaction_id,
                    record.record_sequence,
                    record.number_of_partitions_in_transaction,
                );
                for m in &record.mods {
                    println!(
                        "  keys={} new={} old={}",
                        m.keys, m.new_values, m.old_values
                    );
                }
            }
            ChangeStreamEvent::Progress(frontier) => {
                println!(
                    "progress {frontier} ({} partitions)",
                    reader.open_partitions()
                );
            }
        }
    }
}
