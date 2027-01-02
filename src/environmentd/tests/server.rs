// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Integration tests for Materialize server.

#![recursion_limit = "256"]

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write;
use std::io::{Read as _, Write as _};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use std::{iter, thread};

use anyhow::bail;
use chrono::{DateTime, Utc};
use flate2::Compression;
use flate2::write::GzEncoder;
use futures::FutureExt;
use http::Request;
use itertools::Itertools;
use jsonwebtoken::{DecodingKey, EncodingKey};
use mz_adapter::session::SessionConfig;
use mz_auth::password::Password;
use mz_auth::{Authenticated, AuthenticatorKind};
use mz_compute_types::plan::pinned::{self, PinnedDataflow};
use mz_environmentd::test_util::{self, Ca, KAFKA_ADDRS, PostgresErrorExt, make_pg_tls};
use mz_environmentd::{WebSocketAuth, WebSocketResponse};
use mz_frontegg_auth::{
    Authenticator as FronteggAuthentication, AuthenticatorConfig as FronteggConfig,
    DEFAULT_REFRESH_DROP_FACTOR, DEFAULT_REFRESH_DROP_LRU_CACHE_SIZE,
};
use mz_frontegg_mock::{FronteggMockServer, models::ApiToken, models::UserConfig};
use mz_ore::cast::CastFrom;
use mz_ore::error::ErrorExt;
use mz_ore::metrics::MetricsRegistry;
use mz_ore::now::{NowFn, SYSTEM_TIME};
use mz_ore::retry::Retry;
use mz_ore::{assert_contains, task::RuntimeExt};
use mz_ore::{assert_err, assert_ok, task};
use mz_pgrepr::UInt8;
use mz_repr::UNKNOWN_COLUMN_NAME;
use mz_sql::session::user::{ANALYTICS_USER, HTTP_DEFAULT_USER, SYSTEM_USER};
use openssl::ssl::{SslConnector, SslConnectorBuilder, SslMethod, SslVerifyMode};
use openssl::x509::X509;
use postgres::config::SslMode;
use postgres_array::Array;
use rand::Rng;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka_sys::RDKafkaErrorCode;
use regex::Regex;
use reqwest::blocking::Client;
use reqwest::header::{CONTENT_ENCODING, CONTENT_TYPE, COOKIE, LOCATION, ORIGIN, SET_COOKIE};
use reqwest::{StatusCode, Url};
use serde::{Deserialize, Serialize};
use tempfile::TempDir;
use tokio::sync::oneshot;
use tokio_postgres::error::SqlState;
use tracing::info;
use tungstenite::error::ProtocolError;
use tungstenite::{Error, Message, Utf8Bytes};
use uuid::Uuid;

// Allow the use of banned rdkafka methods, because we are just in tests.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_persistence() {
    let data_dir = tempfile::tempdir().unwrap();
    let harness = test_util::TestHarness::default()
        .data_directory(data_dir.path())
        .unsafe_mode();

    {
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();

        server.runtime().block_on(async {
            let admin: AdminClient<_> = ClientConfig::new()
                .set("bootstrap.servers", &*KAFKA_ADDRS)
                .create()
                .expect("Admin client creation failed");
            let new_topic = NewTopic::new("foo", 1, TopicReplication::Fixed(1));
            let topic_results = admin
                .create_topics([&new_topic], &AdminOptions::new())
                .await
                .expect("topic creation failed");
            match topic_results[0] {
                Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                Err((ref err, _)) => panic!("failed to ensure topic: {err}"),
            }
        });

        client
            .batch_execute(&format!(
                "CREATE CONNECTION kafka_conn TO KAFKA (BROKER '{}', SECURITY PROTOCOL PLAINTEXT)",
                *KAFKA_ADDRS,
            ))
            .unwrap();
        client
            .batch_execute(
                "CREATE SOURCE src FROM KAFKA CONNECTION kafka_conn (TOPIC 'foo') FORMAT BYTES",
            )
            .unwrap();
        client
            .batch_execute("CREATE VIEW constant AS SELECT 1")
            .unwrap();
        client.batch_execute(
            "CREATE VIEW mat (a, a_data, c, c_data) AS SELECT 'a', data, 'c' AS c, data FROM src",
        ).unwrap();
        client.batch_execute("CREATE DEFAULT INDEX ON mat").unwrap();
        client.batch_execute("CREATE DATABASE d").unwrap();
        client.batch_execute("CREATE SCHEMA d.s").unwrap();
        client
            .batch_execute("CREATE VIEW d.s.v AS SELECT 1")
            .unwrap();
    }

    let server = harness.start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    assert_eq!(
        client
            .query("SHOW VIEWS", &[])
            .unwrap()
            .into_iter()
            .map(|row| row.get(0))
            .collect::<Vec<String>>(),
        &["constant", "mat"]
    );
    assert_eq!(
        client
            .query_one("SHOW INDEXES ON mat", &[])
            .unwrap()
            .get::<_, Vec<String>>("key"),
        &["a", "a_data", "c", "c_data"],
    );
    assert_eq!(
        client
            .query("SHOW VIEWS FROM d.s", &[])
            .unwrap()
            .into_iter()
            .map(|row| row.get(0))
            .collect::<Vec<String>>(),
        &["v"]
    );

    // Test that catalog recovery correctly populates `mz_objects`.
    assert_eq!(
        client
            .query(
                "SELECT id FROM mz_objects WHERE id LIKE 'u%' ORDER BY 1",
                &[]
            )
            .unwrap()
            .into_iter()
            .map(|row| row.get(0))
            .collect::<Vec<String>>(),
        vec!["u1", "u2", "u3", "u4", "u5", "u6", "u7"]
    );
}

// Test the POST and WS server endpoints.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_http_sql() {
    // Datadriven directives for WebSocket are "ws-text" and "ws-binary" to send
    // text or binary websocket messages that are the input. Output is
    // everything until and including the next ReadyForQuery message. An
    // optional "rows=N" argument can be given in the directive to produce
    // datadriven output after N rows. Any directive with rows=N should be the
    // final directive in a file, since it leaves the websocket in a
    // mid-statement state.
    //
    // Datadriven directive for HTTP POST is "http". Input and output are the
    // documented JSON formats.
    //
    // Both accept "fixtimestamp=true", "fixid=true" and "fixtiming=true" to replace
    // timestamps, IDs and execution times with "<TIMESTAMP>", "<ID>" and "<DURATION>".

    let fixtimestamp_replacements = [(Regex::new(r#"\d{13}(\.0)?"#).unwrap(), "<TIMESTAMP>")];
    let fixid_replacements = [
        (
            Regex::new(r#"\\"(User|System|Transient)\\": \d+"#).unwrap(),
            "<ID>",
        ),
        (Regex::new(r#"\b[ust]\d+\b"#).unwrap(), "<ID>"),
        (Regex::new(r#"\\n[ust]\d+\b"#).unwrap(), "\\n<ID>"),
    ];
    let fixtiming_replacements = [
        (
            Regex::new(r#"execution time: \d+\.\d+ ms"#).unwrap(),
            "execution time: <DURATION> ms",
        ),
        (
            Regex::new(r#"\\"duration_us\\":\d+"#).unwrap(),
            "\\\"duration_us\\\":<DURATION>",
        ),
    ];

    datadriven::walk("tests/testdata/http", |f| {
        let server = test_util::TestHarness::default().start_blocking();

        // Grant all privileges to default http user.
        // TODO(jkosh44) The HTTP endpoint has a special default user while the WS endpoint just
        //  uses the "materialize" role. This is probably wrong. They should either both user
        //  materialize, both use the same special default user, each have their own special
        //  default user.
        {
            let mut super_user = server
                .pg_config_internal()
                .user(&SYSTEM_USER.name)
                .connect(postgres::NoTls)
                .unwrap();
            super_user
                .batch_execute(&format!("CREATE ROLE {}", HTTP_DEFAULT_USER.name))
                .unwrap();
            super_user
                .batch_execute(&format!(
                    "GRANT ALL PRIVILEGES ON SYSTEM TO {}",
                    HTTP_DEFAULT_USER.name
                ))
                .unwrap();
            super_user
                .batch_execute(&format!(
                    "GRANT ALL PRIVILEGES ON CLUSTER quickstart TO {}",
                    HTTP_DEFAULT_USER.name
                ))
                .unwrap();
            super_user
                .batch_execute(&format!(
                    "GRANT ALL PRIVILEGES ON DATABASE materialize TO {}",
                    HTTP_DEFAULT_USER.name
                ))
                .unwrap();
            super_user
                .batch_execute(&format!(
                    "GRANT ALL PRIVILEGES ON SCHEMA materialize.public TO {}",
                    HTTP_DEFAULT_USER.name
                ))
                .unwrap();
        }

        let ws_url = server.ws_addr();
        let http_url = Url::parse(&format!("http://{}/api/sql", server.http_local_addr())).unwrap();
        let (mut ws, _resp) = tungstenite::connect(ws_url).unwrap();
        let ws_init = test_util::auth_with_ws(&mut ws, BTreeMap::default()).unwrap();

        // Verify ws_init contains roughly what we expect. This varies (rng secret and version
        // numbers), so easier to test here instead of in the ws file.
        assert!(
            ws_init
                .iter()
                .filter(|m| matches!(m, WebSocketResponse::ParameterStatus(_)))
                .count()
                > 1
        );
        assert!(matches!(
            ws_init.last(),
            Some(WebSocketResponse::BackendKeyData(_))
        ));

        f.run(|tc| {
            let mut replacements = Vec::new();
            if tc.args.contains_key("fixtimestamp") {
                replacements.extend_from_slice(&fixtimestamp_replacements);
            }
            if tc.args.contains_key("fixid") {
                replacements.extend_from_slice(&fixid_replacements);
            }
            if tc.args.contains_key("fixtiming") {
                replacements.extend_from_slice(&fixtiming_replacements);
            }

            let msg = match tc.directive.as_str() {
                "ws-text" => Message::Text(tc.input.clone().into()),
                "ws-binary" => Message::Binary(tc.input.as_bytes().to_vec().into()),
                "http" => {
                    let json: serde_json::Value = serde_json::from_str(&tc.input).unwrap();
                    let res = Client::new()
                        .post(http_url.clone())
                        .json(&json)
                        .send()
                        .unwrap();
                    let status = res.status();
                    let mut text = res.text().unwrap();
                    for (re, replace) in &replacements {
                        text = re.replace_all(&text, *replace).into_owned();
                    }
                    return format!("{}\n{}\n", status, text);
                }
                _ => panic!("unknown directive {}", tc.directive),
            };
            let mut rows = tc
                .args
                .get("rows")
                .map(|rows| rows.get(0).map(|row| row.parse::<usize>().unwrap()))
                .flatten();

            ws.send(msg).unwrap();
            let mut responses = String::new();
            loop {
                let resp = ws.read().unwrap();
                match resp {
                    Message::Text(mut msg) => {
                        for (re, replace) in &replacements {
                            msg = Utf8Bytes::from(re.replace_all(&msg, *replace).into_owned());
                        }
                        let msg: WebSocketResponse = serde_json::from_str(&msg).unwrap();
                        write!(&mut responses, "{}\n", serde_json::to_string(&msg).unwrap())
                            .unwrap();
                        match msg {
                            WebSocketResponse::ReadyForQuery(_) => return responses,
                            WebSocketResponse::Row(_) => {
                                if let Some(rows) = rows.as_mut() {
                                    *rows -= 1;
                                    if *rows == 0 {
                                        return responses;
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    Message::Ping(_) => continue,
                    _ => panic!("unexpected response: {:?}", resp),
                }
            }
        });
    });
}

// Test that the server properly handles cancellation requests.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_cancel_long_running_query() {
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    let mut client = server.connect(postgres::NoTls).unwrap();
    let cancel_token = client.cancel_token();

    client.batch_execute("CREATE TABLE t (i INT)").unwrap();
    let (shutdown_tx, shutdown_rx) = std::sync::mpsc::channel();

    let handle = thread::spawn(move || {
        // Repeatedly attempt to abort the query because we're not sure exactly
        // when the SELECT will arrive.
        loop {
            thread::sleep(Duration::from_secs(1));
            match shutdown_rx.try_recv() {
                Ok(()) => return,
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    let _ = cancel_token.cancel_query(postgres::NoTls);
                }
                _ => panic!("unexpected"),
            }
        }
    });

    match client.simple_query("SELECT * FROM t AS OF 18446744073709551615") {
        Err(e) if e.code() == Some(&postgres::error::SqlState::QUERY_CANCELED) => {}
        Err(e) => panic!("expected error SqlState::QUERY_CANCELED, but got {:?}", e),
        Ok(_) => panic!("expected error SqlState::QUERY_CANCELED, but query succeeded"),
    }

    // Wait for the cancellation thread to stop.
    shutdown_tx.send(()).unwrap();
    handle.join().unwrap();

    client
        .simple_query("SELECT 1")
        .expect("simple query succeeds after cancellation");
}

#[allow(clippy::disallowed_methods)]
fn test_cancellation_cancels_dataflows(query: &str) {
    // Query that returns how many dataflows are currently installed.
    // Ignores the background dataflows every replica carries: introspection
    // subscribes and curated metric sinks. Filtering rather than turning the
    // features off keeps the shipping configuration under test, and it also
    // sidesteps the async install: a sink landing mid-test cannot be mistaken
    // for the query's dataflow, nor for one that failed to clean up.
    const DATAFLOW_QUERY: &str = " \
        SELECT count(*) \
        FROM mz_introspection.mz_dataflows \
        WHERE name NOT LIKE '%introspection-subscribe%' \
        AND name NOT LIKE '%metric-sink-%'";

    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    let mut client1 = server.connect(postgres::NoTls).unwrap();
    let mut client2 = server.connect(postgres::NoTls).unwrap();
    let cancel_token = client1.cancel_token();

    client1.batch_execute("CREATE TABLE t (i INT)").unwrap();
    // No dataflows expected at startup.
    assert_eq!(
        client1
            .query_one(DATAFLOW_QUERY, &[])
            .unwrap()
            .get::<_, i64>(0),
        0
    );

    thread::spawn(move || {
        // Wait until we see the expected dataflow.
        Retry::default()
            .retry(|_state| {
                let count: i64 = client2
                    .query_one(DATAFLOW_QUERY, &[])
                    .map_err(|_| ())
                    .unwrap()
                    .get(0);
                if count == 0 { Err(()) } else { Ok(()) }
            })
            .unwrap();
        cancel_token.cancel_query(postgres::NoTls).unwrap();
    });

    match client1.simple_query(query) {
        Err(e) if e.code() == Some(&postgres::error::SqlState::QUERY_CANCELED) => {}
        Err(e) => panic!("expected error SqlState::QUERY_CANCELED, but got {:?}", e),
        Ok(_) => panic!("expected error SqlState::QUERY_CANCELED, but query succeeded"),
    }
    // Expect the dataflows to shut down.
    Retry::default()
        .retry(|_state| {
            let count: i64 = client1
                .query_one(DATAFLOW_QUERY, &[])
                .map_err(|_| ())
                .unwrap()
                .get(0);
            if count == 0 { Ok(()) } else { Err(()) }
        })
        .unwrap();
}

// Test that dataflow uninstalls cancelled peeks.
#[mz_ore::test]
fn test_cancel_dataflow_removal() {
    test_cancellation_cancels_dataflows("SELECT * FROM t AS OF 9223372036854775807");
}

#[mz_ore::test]
fn test_cancel_long_select() {
    test_cancellation_cancels_dataflows(
        "WITH MUTUALLY RECURSIVE flip(x INTEGER) AS (VALUES(1) EXCEPT ALL SELECT * FROM flip) SELECT * FROM flip;",
    );
}

#[mz_ore::test]
fn test_cancel_insert_select() {
    test_cancellation_cancels_dataflows(
        "INSERT INTO t WITH MUTUALLY RECURSIVE flip(x INTEGER) AS (VALUES(1) EXCEPT ALL SELECT * FROM flip) SELECT * FROM flip;",
    );
}

#[allow(clippy::disallowed_methods)]
fn test_closing_connection_cancels_dataflows(query: String) {
    // Query that returns how many dataflows are currently installed.
    // Ignores the background dataflows every replica carries: introspection
    // subscribes and curated metric sinks. Filtering rather than turning the
    // features off keeps the shipping configuration under test, and it also
    // sidesteps the async install: a sink landing mid-test cannot be mistaken
    // for the query's dataflow, nor for one that failed to clean up.
    const DATAFLOW_QUERY: &str = " \
        SELECT count(*) \
        FROM mz_introspection.mz_dataflows \
        WHERE name NOT LIKE '%introspection-subscribe%' \
        AND name NOT LIKE '%metric-sink-%'";

    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    let mut cmd = Command::new("psql");
    let cmd = cmd
        .args([
            // Ignore .psqlrc so that local execution of testdrive isn't
            // affected by it.
            "--no-psqlrc",
            &format!(
                "postgres://{}:{}/materialize",
                Ipv4Addr::LOCALHOST,
                server.sql_local_addr().port()
            ),
        ])
        .stdin(Stdio::piped());
    tracing::info!("spawning: {cmd:#?}");
    let mut child = cmd.spawn().expect("failed to spawn psql");
    let mut stdin = child.stdin.take().expect("failed to open stdin");
    thread::spawn(move || {
        use std::io::Write;
        stdin
            .write_all("SET STATEMENT_TIMEOUT = \"120s\";".as_bytes())
            .unwrap();
        stdin.write_all(query.as_bytes()).unwrap();
    });

    let spawned_psql = Instant::now();

    let mut client = server.connect(postgres::NoTls).unwrap();

    // Wait until we see the expected dataflow.
    Retry::default()
        .retry(|_state| {
            if spawned_psql.elapsed() > Duration::from_secs(30) {
                panic!("waited too long for psql to send the query");
            }
            let count: i64 = client
                .query_one(DATAFLOW_QUERY, &[])
                .map_err(|_| ())
                .unwrap()
                .get(0);
            if count == 0 { Err(()) } else { Ok(()) }
        })
        .unwrap();

    let started = Instant::now();
    if let Some(wait_status) = child.try_wait().expect("wait shouldn't error") {
        panic!("child should still be running, it exitted with {wait_status}");
    }
    child.kill().expect("killing psql child");

    // Expect the dataflows to shut down.
    Retry::default()
        .retry(|_state| {
            if started.elapsed() > Duration::from_secs(30) {
                // this has to be less than statement timeout
                panic!("waited too long for dataflow cancellation");
            }
            let count: i64 = client
                .query_one(DATAFLOW_QUERY, &[])
                .map_err(|_| ())
                .unwrap()
                .get(0);
            if count == 0 { Ok(()) } else { Err(()) }
        })
        .unwrap();
    info!(
        "Took {:#?} until dataflows were cancelled",
        started.elapsed()
    );
}

#[mz_ore::test]
fn test_closing_connection_for_long_select() {
    test_closing_connection_cancels_dataflows("WITH MUTUALLY RECURSIVE flip(x INTEGER) AS (VALUES(1) EXCEPT ALL SELECT * FROM flip) SELECT * FROM flip;".to_string())
}

#[mz_ore::test]
fn test_closing_connection_for_insert_select() {
    test_closing_connection_cancels_dataflows("CREATE TABLE t1 (a int); INSERT INTO t1 WITH MUTUALLY RECURSIVE flip(x INTEGER) AS (VALUES(1) EXCEPT ALL SELECT * FROM flip) SELECT * FROM flip;".to_string())
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_storage_usage_collection_interval() {
    /// Waits for the next storage collection to occur, then returns the
    /// timestamp at which the collection occurred. The timestamp of the last
    /// collection must be provided
    fn wait_for_next_collection(
        client: &mut postgres::Client,
        last_timestamp: DateTime<Utc>,
    ) -> DateTime<Utc> {
        info!("waiting for next storage usage collection");
        let ts = Retry::default()
            .max_duration(Duration::from_secs(10))
            .retry(|_| {
                let row = client.query_one(
                    "SELECT max(collection_timestamp)
                    FROM mz_internal.mz_storage_usage_by_shard",
                    &[],
                )?;
                // mz_storage_usage_by_shard may not be populated yet, which would result in a NULL
                // ts.
                let ts = row.try_get::<_, DateTime<Utc>>("max")?;
                if ts <= last_timestamp {
                    bail!("next collection has not yet occurred")
                }
                Ok(ts)
            })
            .unwrap();
        info!(%ts, "detected storage usage collection");
        ts
    }

    fn get_shard_id(client: &mut postgres::Client, name: &str) -> String {
        let row = Retry::default()
            .max_duration(Duration::from_secs(10))
            .retry(|_| {
                client.query_one(
                    "SELECT shard_id
                     FROM mz_internal.mz_storage_shards s
                     JOIN mz_objects o ON o.id = s.object_id
                     WHERE o.name = $1",
                    &[&name],
                )
            })
            .unwrap();
        row.get("shard_id")
    }

    fn get_storage_usage(
        client: &mut postgres::Client,
        shard_id: &str,
        collection_timestamp: DateTime<Utc>,
    ) -> u64 {
        let row = Retry::default()
            .max_duration(Duration::from_secs(10))
            .retry(|_| {
                client.query_one(
                    "SELECT coalesce(sum(size_bytes), 0)::uint8 AS size
                     FROM mz_internal.mz_storage_usage_by_shard
                     WHERE shard_id = $1 AND collection_timestamp = $2",
                    &[&shard_id, &collection_timestamp],
                )
            })
            .unwrap();
        row.get::<_, UInt8>("size").0
    }

    let server = test_util::TestHarness::default()
        .with_storage_usage_collection_interval(Duration::from_secs(1))
        .start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    // Wait for the initial storage usage collection to occur.
    let mut timestamp = wait_for_next_collection(&mut client, DateTime::<Utc>::MIN_UTC);

    // Create a table with no data.
    client
        .batch_execute("CREATE TABLE usage_test (a int)")
        .unwrap();
    let shard_id = get_shard_id(&mut client, "usage_test");
    info!(%shard_id, "created table");

    // Test that the storage usage for the table was zero before it was
    // created.
    let pre_create_storage_usage = get_storage_usage(&mut client, &shard_id, timestamp);
    info!(%pre_create_storage_usage);
    assert_eq!(pre_create_storage_usage, 0);

    // Test that the storage usage for the table is nonzero after it is created
    // (there is some overhead even for empty tables). We wait multiple storage
    // collection intervals (here and below) because the next storage collection
    // may have been concurrent with the previous operation.
    let post_create_storage_usage = Retry::default().max_tries(10).retry(|_| {
        timestamp = wait_for_next_collection(&mut client, timestamp);
        let post_create_storage_usage = get_storage_usage(&mut client, &shard_id, timestamp);
        info!(%post_create_storage_usage);
        if post_create_storage_usage > 0 {
            Ok(post_create_storage_usage)
        } else {
            Err(format!("expected non-zero post create storage usage, found: {post_create_storage_usage}"))
        }
    }).unwrap();

    // Insert some data into the table.
    for _ in 0..3 {
        client
            .batch_execute("INSERT INTO usage_test VALUES (1)")
            .unwrap();
    }

    // Test that the storage usage for the table is larger than it was before.
    Retry::default().max_tries(10).retry(|_| {
        timestamp = wait_for_next_collection(&mut client, timestamp);
        let after_insert_storage_usage = get_storage_usage(&mut client, &shard_id, timestamp);
        info!(%after_insert_storage_usage);
        if after_insert_storage_usage > post_create_storage_usage {
            Ok(())
        } else {
            Err(format!("expected insert storage usage, {after_insert_storage_usage}, to be higher than pre insert storage usage of {post_create_storage_usage}"))
        }
    }).unwrap();

    // Drop the table.
    client.batch_execute("DROP TABLE usage_test").unwrap();

    // Test that the storage usage is reported as zero.
    Retry::default()
        .max_tries(10)
        .retry(|_| {
            timestamp = wait_for_next_collection(&mut client, timestamp);
            let after_drop_storage_usage = get_storage_usage(&mut client, &shard_id, timestamp);
            info!(%after_drop_storage_usage);
            if after_drop_storage_usage == 0 {
                Ok(())
            } else {
                Err(format!(
                    "expected zero storage usage after drop, found {after_drop_storage_usage}"
                ))
            }
        })
        .unwrap();
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_storage_usage_updates_between_restarts() {
    let data_dir = tempfile::tempdir().unwrap();
    let storage_usage_collection_interval = Duration::from_secs(3);
    let harness = test_util::TestHarness::default()
        .with_storage_usage_collection_interval(storage_usage_collection_interval)
        .data_directory(data_dir.path());

    // Wait for initial storage usage collection.
    let initial_timestamp: f64 = {
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        // Retry because it may take some time for the initial snapshot to be taken.
        Retry::default().max_duration(Duration::from_secs(60)).retry(|_| {
            client
                    .query_one(
                        "SELECT EXTRACT(EPOCH FROM MAX(collection_timestamp))::float8 FROM mz_catalog.mz_storage_usage;",
                        &[],
                    )
                    .map_err(|e| e.to_string()).unwrap()
                    .try_get::<_, f64>(0)
                    .map_err(|e| e.to_string())
        }).unwrap()
    };

    std::thread::sleep(storage_usage_collection_interval);

    // Another storage usage collection should be scheduled immediately.
    {
        let server = harness.start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();

        // Retry until storage usage is updated.
        Retry::default().max_duration(Duration::from_secs(60)).retry(|_| {
            let updated_timestamp = client
                .query_one("SELECT EXTRACT(EPOCH FROM MAX(collection_timestamp))::float8 FROM mz_catalog.mz_storage_usage;", &[])
                .map_err(|e| e.to_string()).unwrap()
                .try_get::<_, f64>(0)
                .map_err(|e| e.to_string()).unwrap();

            if updated_timestamp > initial_timestamp {
                Ok(())
            } else {
                Err(format!("updated storage collection timestamp {updated_timestamp} is not greater than initial timestamp {initial_timestamp}"))
            }
        }).unwrap();
    }
}

// Test that all rows for a single collection use the same timestamp.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_storage_usage_collection_interval_timestamps() {
    let storage_interval_s = 2;
    let server = test_util::TestHarness::default()
        .with_storage_usage_collection_interval(Duration::from_secs(storage_interval_s))
        .start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    // Retry because it may take some time for the initial snapshot to be taken.
    let rows = Retry::default()
        .max_duration(Duration::from_secs(10))
        .retry(|_| {
            let rows = client
                .query(
                    "SELECT EXTRACT(EPOCH FROM collection_timestamp), ARRAY_AGG(object_id) \
                FROM mz_catalog.mz_storage_usage \
                GROUP BY collection_timestamp \
                ORDER BY collection_timestamp ASC;",
                    &[],
                )
                .map_err(|e| e.to_string())
                .unwrap();

            if rows.is_empty() {
                Err("expected some timestamp, instead found None".to_string())
            } else {
                Ok(rows)
            }
        })
        .unwrap();

    // The timestamp is selected after the storage usage is collected, so depending on how long
    // each collection takes, the timestamps can be arbitrarily close together or far apart. If
    // there are multiple timestamps, we ensure that they each contain the full set of object
    // IDs.
    let object_ids_by_timestamp: Vec<BTreeSet<_>> = rows
        .into_iter()
        .map(|row| row.get::<_, Array<String>>(1))
        .map(|array| array.into_iter().collect())
        .collect();
    let mut prev = None;
    for object_ids in object_ids_by_timestamp {
        match prev {
            None => {
                prev = Some(object_ids);
            }
            Some(ref prev_object_ids) => {
                assert_eq!(
                    prev_object_ids, &object_ids,
                    "found different storage collection timestamps, that contained non-matching \
                        object IDs. {prev_object_ids:?} and {object_ids:?}"
                );
            }
        }
    }
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_old_storage_usage_records_are_reaped_on_restart() {
    let now = Arc::new(Mutex::new(0));
    let now_fn = {
        let timestamp = Arc::clone(&now);
        NowFn::from(move || *timestamp.lock().expect("lock poisoned"))
    };
    let data_dir = tempfile::tempdir().unwrap();
    let collection_interval = Duration::from_millis(100);
    let retention_period = Duration::from_millis(200);
    let harness = test_util::TestHarness::default()
        .with_now(now_fn)
        .with_storage_usage_collection_interval(collection_interval)
        .with_storage_usage_retention_period(retention_period)
        .data_directory(data_dir.path());

    let initial_timestamp = {
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();

        // Create a table with no data, which should have some overhead and therefore some storage
        // usage
        client
            .batch_execute("CREATE TABLE usage_test (a int)")
            .unwrap();

        *now.lock().expect("lock poisoned") +=
            u64::try_from(collection_interval.as_millis()).expect("known to fit") + 1;

        // Wait for initial storage usage collection, to be sure records are present.
        let initial_timestamp = Retry::default().max_duration(Duration::from_secs(5)).retry(|_| {
                client
                    .query_one(
                        "SELECT (EXTRACT(EPOCH FROM MAX(collection_timestamp)) * 1000)::integer FROM mz_internal.mz_storage_usage_by_shard;",
                        &[],
                    )
                    .map_err(|e| e.to_string())?
                    .try_get::<_, i32>(0)
                    .map_err(|e| e.to_string())
            }).expect("Could not fetch initial timestamp");

        let initial_storage_usage_records = client
            .query_one(
                "SELECT COUNT(*)::integer AS number
                     FROM mz_internal.mz_storage_usage_by_shard",
                &[],
            )
            .unwrap()
            .try_get::<_, i32>(0)
            .expect("Could not get initial count of records");

        info!(%initial_timestamp, %initial_storage_usage_records);
        assert!(
            initial_storage_usage_records >= 1,
            "No initial server usage records!"
        );

        initial_timestamp
    };

    // Push time forward, start a new server, and assert that the previous storage records have been
    // reaped
    *now.lock().expect("lock poisoned") = u64::try_from(initial_timestamp)
        .expect("negative timestamps are impossible")
        + u64::try_from(retention_period.as_millis()).expect("known to fit")
        // Add a second to account for any rounding errors.
        + 1000;

    {
        let server = harness.start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();

        *now.lock().expect("lock poisoned") +=
            u64::try_from(collection_interval.as_millis()).expect("known to fit") + 1000;

        let subsequent_initial_timestamp = Retry::default()
            .max_duration(Duration::from_secs(30))
            .retry(|_| {
                let query = format!(
                    "SELECT ts FROM (\
                     SELECT (EXTRACT(EPOCH FROM \
                     MIN(collection_timestamp)) * 1000)\
                     ::integer as ts FROM \
                     mz_internal.mz_storage_usage_by_shard\
                     ) WHERE ts > {initial_timestamp};"
                );
                client
                    .query_one(&query, &[])
                    .map_err(|e| e.to_string())?
                    .try_get::<_, i32>(0)
                    .map_err(|e| e.to_string())
            })
            .expect("Could not fetch initial timestamp");

        info!(%subsequent_initial_timestamp);
        assert!(
            subsequent_initial_timestamp > initial_timestamp,
            "Records were not reaped!"
        );
    };
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_storage_usage_records_are_not_cleared_on_restart() {
    let data_dir = tempfile::tempdir().unwrap();
    let collection_interval = Duration::from_secs(1);
    // Intentionally set retention period extremely high so that records aren't reaped.
    let retention_period = Duration::from_secs(u64::MAX);
    let harness = test_util::TestHarness::default()
        .with_storage_usage_collection_interval(collection_interval)
        .with_storage_usage_retention_period(retention_period)
        .data_directory(data_dir.path());

    let (initial_timestamp, initial_storage_usage_records) = {
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        // Create a table with no data, which should have some overhead and therefore some storage
        // usage.
        client
            .batch_execute("CREATE TABLE usage_test (a int)")
            .unwrap();

        // Wait for initial storage usage collection, to be sure records are present.
        let initial_timestamp = Retry::default().max_duration(Duration::from_secs(5)).retry(|_| {
            client
                .query_one(
                    "SELECT (EXTRACT(EPOCH FROM MIN(collection_timestamp)) * 1000)::int8 FROM mz_internal.mz_storage_usage_by_shard;",
                    &[],
                )
                .map_err(|e| e.to_string()).unwrap()
                .try_get::<_, i64>(0)
                .map_err(|e| e.to_string())
        }).expect("Could not fetch initial timestamp");

        let initial_storage_usage_records = client
            .query_one(
                "SELECT COUNT(*)::integer AS number
                     FROM mz_internal.mz_storage_usage_by_shard",
                &[],
            )
            .unwrap()
            .try_get::<_, i32>(0)
            .expect("Could not get initial count of records");

        info!(%initial_timestamp, %initial_storage_usage_records);
        assert!(
            initial_storage_usage_records >= 1,
            "No initial server usage records!"
        );

        (initial_timestamp, initial_storage_usage_records)
    };

    {
        let server = harness.start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();

        let subsequent_initial_timestamp =client
            .query_one(
                "SELECT (EXTRACT(EPOCH FROM MIN(collection_timestamp)) * 1000)::int8 FROM mz_internal.mz_storage_usage_by_shard;",
                &[],
            )
            .map_err(|e| e.to_string()).unwrap()
            .try_get::<_, i64>(0)
            .expect("Could not fetch subsequent initial timestamp");

        let subsequent_storage_usage_records = client
            .query_one(
                "SELECT COUNT(*)::integer AS number
                     FROM mz_internal.mz_storage_usage_by_shard",
                &[],
            )
            .unwrap()
            .try_get::<_, i32>(0)
            .expect("Could not get initial count of records");

        info!(%subsequent_initial_timestamp, %subsequent_storage_usage_records);
        assert_eq!(
            subsequent_initial_timestamp, initial_timestamp,
            "storage usage records were cleared"
        );
        assert!(
            subsequent_storage_usage_records >= initial_storage_usage_records,
            "storage usage was cleared!"
        );
    };
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_default_cluster_sizes() {
    let server = test_util::TestHarness::default()
        .with_builtin_system_cluster_replica_size("scale=1,workers=1".to_string())
        .with_builtin_catalog_server_cluster_replica_size("scale=1,workers=1".to_string())
        .with_default_cluster_replica_size("scale=1,workers=2".to_string())
        .start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    let builtin_size: String = client
        .query(
            "SELECT size FROM (SHOW CLUSTER REPLICAS WHERE cluster LIKE 'mz_%')",
            &[],
        )
        .unwrap()
        .get(0)
        .unwrap()
        .get(0);
    assert_eq!(builtin_size, "scale=1,workers=1");

    let builtin_size: String = client
        .query(
            "SELECT size FROM (SHOW CLUSTER REPLICAS WHERE cluster = 'quickstart')",
            &[],
        )
        .unwrap()
        .get(0)
        .unwrap()
        .get(0);
    assert_eq!(builtin_size, "scale=1,workers=2");
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_max_request_size() {
    let statement = "SELECT $1::text";
    let statement_size = statement.bytes().count();
    let server = test_util::TestHarness::default().start_blocking();

    // pgwire. A request past the size that used to be rejected at the frame
    // layer must keep the connection usable. Oversized SQL text still errors,
    // but from the parser's statement batch limit, and an oversized parameter
    // is simply accepted, as PostgreSQL accepts it.
    {
        let big = std::iter::repeat("1")
            .take(mz_pgwire_common::MAX_REQUEST_SIZE + 1024)
            .join("");
        let mut client = server.connect(postgres::NoTls).unwrap();

        let returned: String = client.query_one(statement, &[&big]).unwrap().get(0);
        assert_eq!(returned.len(), big.len());

        let err = client
            .batch_execute(&format!("SELECT '{big}'"))
            .unwrap_db_error();
        assert_eq!(&SqlState::PROGRAM_LIMIT_EXCEEDED, err.code());
        assert_contains!(err.message(), "statement batch size cannot exceed");

        // Neither request may take the connection down with it.
        client.is_valid(Duration::from_secs(2)).unwrap();
        let one: i32 = client.query_one("SELECT 1", &[]).unwrap().get(0);
        assert_eq!(one, 1);
    }

    // http
    {
        let param_size = mz_environmentd::http::MAX_REQUEST_SIZE - statement_size + 1;
        let param = std::iter::repeat("1").take(param_size).join("");
        let http_url = Url::parse(&format!("http://{}/api/sql", server.http_local_addr())).unwrap();
        let json = format!("{{\"queries\":[{{\"query\":\"{statement}\",\"params\":[{param}]}}]}}");
        let json: serde_json::Value = serde_json::from_str(&json).unwrap();
        let res = Client::new().post(http_url).json(&json).send().unwrap();
        assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    // ws
    {
        let param_size = mz_environmentd::http::MAX_REQUEST_SIZE - statement_size + 1;
        let param = std::iter::repeat("1").take(param_size).join("");
        let ws_url = server.ws_addr();
        let (mut ws, _resp) = tungstenite::connect(ws_url).unwrap();
        test_util::auth_with_ws(&mut ws, BTreeMap::default()).unwrap();
        let json =
            format!("{{\"queries\":[{{\"query\":\"{statement}\",\"params\":[\"{param}\"]}}]}}");
        let json: serde_json::Value = serde_json::from_str(&json).unwrap();
        ws.send(Message::Text(json.to_string().into())).unwrap();

        // The specific error isn't forwarded to the client, the connection is just closed.
        let err = ws.read().unwrap_err();
        assert!(matches!(
            err,
            Error::Protocol(ProtocolError::ResetWithoutClosingHandshake)
        ));
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_max_statement_batch_size() {
    let statement = "SELECT 1;";
    let statement_size = statement.bytes().count();
    let max_statement_size = mz_sql_parser::parser::MAX_STATEMENT_BATCH_SIZE;
    let max_statement_count = max_statement_size / statement_size + 1;
    let statements = iter::repeat(statement).take(max_statement_count).join("");
    let server = test_util::TestHarness::default().start_blocking();

    // pgwire
    {
        let mut client = server.connect(postgres::NoTls).unwrap();

        let err = client
            .batch_execute(&statements)
            .expect_err("statement should be too large")
            .unwrap_db_error();
        assert_eq!(&SqlState::PROGRAM_LIMIT_EXCEEDED, err.code());
        assert!(
            err.message().contains("statement batch size cannot exceed"),
            "error should indicate that the statement was too large: {}",
            err.message()
        );
    }

    // http
    {
        let http_url = Url::parse(&format!("http://{}/api/sql", server.http_local_addr())).unwrap();
        let json = format!("{{\"query\":\"{statements}\"}}");
        let json: serde_json::Value = serde_json::from_str(&json).unwrap();

        let res = Client::new().post(http_url).json(&json).send().unwrap();
        let body: serde_json::Value = res.json().unwrap();
        let is_error = body
            .get("results")
            .unwrap()
            .get(0)
            .unwrap()
            .get("error")
            .is_some();
        assert!(is_error, "statement should result in an error: {body}");
        assert!(
            body.get("results")
                .unwrap()
                .get(0)
                .unwrap()
                .get("error")
                .unwrap()
                .get("message")
                .unwrap()
                .as_str()
                .unwrap()
                .contains("statement batch size cannot exceed"),
            "error should indicate that the statement was too large: {}",
            body
        );
    }

    // ws
    {
        let ws_url = server.ws_addr();
        let (mut ws, _resp) = tungstenite::connect(ws_url).unwrap();
        test_util::auth_with_ws(&mut ws, BTreeMap::default()).unwrap();
        let json = format!("{{\"query\":\"{statements}\"}}");
        let json: serde_json::Value = serde_json::from_str(&json).unwrap();
        ws.send(Message::Text(json.to_string().into())).unwrap();

        // Discard the CommandStarting message
        let _ = ws.read().unwrap();

        let msg = ws.read().unwrap();
        let msg = msg.into_text().expect("response should be text");
        let msg: WebSocketResponse = serde_json::from_str(&msg).unwrap();
        match msg {
            WebSocketResponse::Error(err) => assert!(
                err.message.contains("statement batch size cannot exceed"),
                "error should indicate that the statement was too large: {}",
                err.message,
            ),
            msg => {
                panic!("response should be error: {msg:?}")
            }
        }
    }
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_console_config_endpoint() {
    let server = test_util::TestHarness::default().start_blocking();
    let http_url = Url::parse(&format!(
        "http://{}/api/console/config",
        server.http_local_addr()
    ))
    .unwrap();

    let res = Client::new().get(http_url.clone()).send().unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // Response should be the default values.
    let body: serde_json::Value = res.json().unwrap();
    assert_eq!(body["oidc_issuer"], "");
    assert_eq!(body["console_oidc_client_id"], "");
    assert_eq!(body["console_oidc_scopes"], "");

    // Setting the dyncfg via the internal SQL port should be reflected.
    let mut internal_client = server.connect_internal(postgres::NoTls).unwrap();
    internal_client
        .batch_execute("ALTER SYSTEM SET oidc_issuer = 'https://my-issuer.com'")
        .unwrap();
    internal_client
        .batch_execute("ALTER SYSTEM SET console_oidc_client_id = 'my-client-id'")
        .unwrap();
    internal_client
        .batch_execute("ALTER SYSTEM SET console_oidc_scopes = 'openid email'")
        .unwrap();

    let res = Client::new().get(http_url).send().unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let body: serde_json::Value = res.json().unwrap();
    assert_eq!(body["oidc_issuer"], "https://my-issuer.com");
    assert_eq!(body["console_oidc_client_id"], "my-client-id");
    assert_eq!(body["console_oidc_scopes"], "openid email");
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_mz_system_user_admin() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();
    assert_eq!(
        "on".to_string(),
        client
            .query_one("SHOW is_superuser;", &[])
            .unwrap()
            .get::<_, String>(0)
    );
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn test_ws_passes_options() {
    let server = test_util::TestHarness::default().start_blocking();

    // Create our WebSocket.
    let ws_url = server.ws_addr();
    let (mut ws, _resp) = tungstenite::connect(ws_url).unwrap();
    let options = BTreeMap::from([(
        "application_name".to_string(),
        "billion_dollar_idea".to_string(),
    )]);
    test_util::auth_with_ws(&mut ws, options).unwrap();

    // Query to make sure we get back the correct session var, which should be
    // set from the options map we passed with the auth.
    let json = "{\"query\":\"SHOW application_name;\"}";
    let json: serde_json::Value = serde_json::from_str(json).unwrap();
    ws.send(Message::Text(json.to_string().into())).unwrap();

    let mut read_msg = || -> WebSocketResponse {
        let msg = ws.read().unwrap();
        let msg = msg.into_text().expect("response should be text");
        serde_json::from_str(&msg).unwrap()
    };
    let starting = read_msg();
    let columns = read_msg();
    let row_val = read_msg();

    if !matches!(starting, WebSocketResponse::CommandStarting(_)) {
        panic!("wrong message!, {starting:?}");
    };

    if let WebSocketResponse::Rows(rows) = columns {
        let names: Vec<&str> = rows.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["application_name"]);
    } else {
        panic!("wrong message!, {columns:?}");
    };

    if let WebSocketResponse::Row(row) = row_val {
        let expected = serde_json::Value::String("billion_dollar_idea".to_string());
        assert_eq!(row, [expected]);
    } else {
        panic!("wrong message!, {row_val:?}");
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn test_ws_notifies_for_bad_options() {
    let server = test_util::TestHarness::default().start_blocking();

    // Create our WebSocket.
    let ws_url = server.ws_addr();
    let (mut ws, _resp) = tungstenite::connect(ws_url).unwrap();
    let options = BTreeMap::from([("bad_var_name".to_string(), "i_do_not_exist".to_string())]);
    test_util::auth_with_ws(&mut ws, options).unwrap();

    let mut read_msg = || -> WebSocketResponse {
        let msg = ws.read().unwrap();
        let msg = msg.into_text().expect("response should be text");
        serde_json::from_str(&msg).unwrap()
    };
    let notice = read_msg();

    // After startup, we should get a notice that our var name was not set.
    if let WebSocketResponse::Notice(notice) = notice {
        let msg = notice.message();
        assert!(msg.starts_with("startup setting bad_var_name not set"));
    } else {
        panic!("wrong message!, {notice:?}");
    };
}

/// A `SELECT` over `/api/ws` emits a `Rows` descriptor, then one `Row` message
/// per row, then `CommandComplete`. This pins the wire shape, which is the same
/// shape a buffered implementation would produce. What proves the rows are
/// emitted incrementally is `test_ws_select_streams_rows_then_size_error`.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn test_ws_select_row_message_shape() {
    let server = test_util::TestHarness::default().start_blocking();
    let ws_url = server.ws_addr();
    let (mut ws, _resp) = tungstenite::connect(ws_url).unwrap();
    test_util::auth_with_ws(&mut ws, BTreeMap::default()).unwrap();

    let query = "SELECT * FROM generate_series(1, 1000)";
    let json = serde_json::json!({ "query": query });
    ws.send(Message::Text(json.to_string().into())).unwrap();

    let mut read_msg = || -> WebSocketResponse {
        let msg = ws.read().unwrap();
        let msg = msg.into_text().expect("response should be text");
        serde_json::from_str(&msg).unwrap()
    };

    match read_msg() {
        WebSocketResponse::CommandStarting(_) => {}
        other => panic!("expected CommandStarting, got {other:?}"),
    }
    match read_msg() {
        WebSocketResponse::Rows(desc) => assert_eq!(desc.columns.len(), 1),
        other => panic!("expected Rows description, got {other:?}"),
    }

    // Every row arrives as its own `Row` message before `CommandComplete`.
    let mut rows_seen = 0;
    loop {
        match read_msg() {
            WebSocketResponse::Row(_) => rows_seen += 1,
            WebSocketResponse::Notice(_) => continue,
            WebSocketResponse::CommandComplete(tag) => {
                assert_eq!(tag, "SELECT 1000");
                break;
            }
            other => panic!("unexpected message before CommandComplete: {other:?}"),
        }
    }
    assert_eq!(rows_seen, 1000);
}

/// Regression test for SQL-428: a `SELECT` over `/api/ws` emits rows as it
/// streams them, so a result that outgrows `max_result_size` mid-flight arrives
/// as some `Row` messages followed by an `Error`. An implementation that
/// buffered the result would size it before emitting anything and send the
/// `Error` alone, so this is the assertion that pins streaming.
///
/// NOTE: clients must therefore tolerate rows that precede an error, which is
/// the contract pgwire has always had.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_ws_select_streams_rows_then_size_error() {
    let server = test_util::TestHarness::default().start_blocking();

    // `max_result_size` is a system parameter, so lower it over the internal
    // (system) port. A normal session cannot.
    let mut system = server.connect_internal(postgres::NoTls).unwrap();
    system
        .batch_execute("ALTER SYSTEM SET max_result_size = '1MB'")
        .unwrap();

    let (mut ws, _resp) = tungstenite::connect(server.ws_addr()).unwrap();
    test_util::auth_with_ws(&mut ws, BTreeMap::default()).unwrap();

    // Each row is ~10 KB, so the cap trips around row 100 of 500.
    const ROWS: usize = 500;
    let query = format!("SELECT repeat('x', 10000) FROM generate_series(1, {ROWS})");
    let json = serde_json::json!({ "query": query });
    ws.send(Message::Text(json.to_string().into())).unwrap();

    let mut read_msg = || -> WebSocketResponse {
        let msg = ws.read().unwrap();
        let msg = msg.into_text().expect("response should be text");
        serde_json::from_str(&msg).unwrap()
    };

    match read_msg() {
        WebSocketResponse::CommandStarting(_) => {}
        other => panic!("expected CommandStarting, got {other:?}"),
    }
    match read_msg() {
        WebSocketResponse::Rows(desc) => assert_eq!(desc.columns.len(), 1),
        other => panic!("expected Rows description, got {other:?}"),
    }

    let mut rows_seen = 0;
    let error = loop {
        match read_msg() {
            WebSocketResponse::Row(_) => rows_seen += 1,
            WebSocketResponse::Notice(_) => continue,
            WebSocketResponse::Error(err) => break err,
            other => panic!("unexpected message before the size error: {other:?}"),
        }
    };

    assert!(
        error.message.contains("result exceeds max size"),
        "expected a result-size error, got: {error:?}"
    );
    assert!(
        rows_seen > 0 && rows_seen < ROWS,
        "expected a truncated stream of rows before the error, got {rows_seen}"
    );
}

/// Runs `request`, which must execute a constant `INSERT INTO {table}` in an implicit
/// transaction, such that the INSERT's commit fails: the INSERT parks after packing its
/// rows, `table` gains a column, and the INSERT resumes with rows of a stale arity.
#[allow(clippy::disallowed_methods)]
fn with_failing_insert_commit<T: Send + 'static>(
    ddl: &mut postgres::Client,
    table: &str,
    request: impl FnOnce() -> T + Send + 'static,
) -> T {
    // Sends "exited" when the request thread ends, also when it panics.
    struct OnExit(std::sync::mpsc::Sender<&'static str>);
    impl Drop for OnExit {
        fn drop(&mut self) {
            let _ = self.0.send("exited");
        }
    }

    let (events, events_rx) = std::sync::mpsc::channel();
    let resume = Arc::new(std::sync::Barrier::new(2));
    fail::cfg_callback("insert_after_pack_before_commit", {
        let events = events.clone();
        let resume = Arc::clone(&resume);
        move || {
            let _ = events.send("packed");
            // The callback parks a runtime worker that the ALTER TABLE below needs.
            // `block_in_place` hands the worker's queue to another thread first, see
            // `test_insert_concurrent_alter_table` in tests/sql.rs.
            tokio::task::block_in_place(|| resume.wait());
        }
    })
    .unwrap();
    let request = thread::spawn(move || {
        let _on_exit = OnExit(events);
        request()
    });
    // A request that ends before the failpoint fails the test with its own error, instead of
    // leaving the test waiting for the failpoint.
    if events_rx.recv().unwrap() != "packed" {
        fail::remove("insert_after_pack_before_commit");
        request.join().unwrap();
        panic!("the request completed without reaching the failpoint");
    }
    ddl.batch_execute(&format!("ALTER TABLE {table} ADD COLUMN b int"))
        .unwrap();
    fail::remove("insert_after_pack_before_commit");
    resume.wait();
    request.join().unwrap()
}

/// Sends `request` and renders its responses up to `ReadyForQuery`, skipping notices and
/// parameter statuses.
fn ws_request_messages(
    ws: &mut tungstenite::WebSocket<tungstenite::stream::MaybeTlsStream<std::net::TcpStream>>,
    request: serde_json::Value,
) -> Vec<String> {
    ws.send(Message::Text(request.to_string().into())).unwrap();
    let mut msgs = Vec::new();
    loop {
        let Message::Text(text) = ws.read().unwrap() else {
            continue;
        };
        let msg = match serde_json::from_str::<WebSocketResponse>(&text).unwrap() {
            WebSocketResponse::CommandStarting(_) => "CommandStarting".to_string(),
            WebSocketResponse::CommandComplete(tag) => format!("CommandComplete {tag}"),
            WebSocketResponse::Error(err) => format!("Error {}", err.code),
            WebSocketResponse::Rows(_) => "Rows".to_string(),
            WebSocketResponse::Row(_) => "Row".to_string(),
            WebSocketResponse::Notice(_) | WebSocketResponse::ParameterStatus(_) => continue,
            WebSocketResponse::ReadyForQuery(_) => break,
            other @ WebSocketResponse::BackendKeyData(_) => panic!("unexpected message {other:?}"),
        };
        msgs.push(msg);
    }
    msgs
}

/// Sends `sql` as a simple query on a new pgwire connection and renders the errors, row
/// descriptions, rows and `CommandComplete`s it gets back, up to `ReadyForQuery`.
fn pgwire_simple_query_messages(addr: std::net::SocketAddr, sql: &str) -> Vec<String> {
    use postgres_protocol::message::backend::Message;
    use postgres_protocol::message::frontend;
    use tokio_postgres::fallible_iterator::FallibleIterator;

    let mut stream = std::net::TcpStream::connect(addr).unwrap();
    let mut read_buf = bytes::BytesMut::new();
    let mut read_until_ready = |stream: &mut std::net::TcpStream| {
        let mut msgs = Vec::new();
        loop {
            if let Some(msg) = Message::parse(&mut read_buf).unwrap() {
                match msg {
                    Message::ReadyForQuery(_) => return msgs,
                    Message::ErrorResponse(err) => {
                        let code = err
                            .fields()
                            .find(|f| Ok(f.type_() == b'C'))
                            .unwrap()
                            .map(|f| String::from_utf8_lossy(f.value_bytes()).into_owned());
                        msgs.push(format!("Error {}", code.unwrap()));
                    }
                    Message::CommandComplete(_) => msgs.push("CommandComplete".into()),
                    Message::RowDescription(_) => msgs.push("Rows".into()),
                    Message::DataRow(_) => msgs.push("Row".into()),
                    _ => {}
                }
            } else {
                let mut chunk = [0; 1 << 13];
                let n = stream.read(&mut chunk).unwrap();
                assert!(n > 0, "connection closed");
                read_buf.extend_from_slice(&chunk[..n]);
            }
        }
    };
    let mut buf = bytes::BytesMut::new();
    frontend::startup_message(
        vec![
            ("user", "materialize"),
            ("options", "--welcome_message=off"),
        ],
        &mut buf,
    )
    .unwrap();
    stream.write_all(&buf).unwrap();
    read_until_ready(&mut stream);
    buf.clear();
    frontend::query(sql, &mut buf).unwrap();
    stream.write_all(&buf).unwrap();
    read_until_ready(&mut stream)
}

/// A commit failure replaces the completion of the statement that ends an implicit transaction,
/// and it stops the request.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_implicit_commit_failure() {
    let server = test_util::TestHarness::default().start_blocking();
    server.enable_feature_flags(&["enable_alter_table_add_column"]);
    let mut system = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();
    let user = &HTTP_DEFAULT_USER.name;
    for statement in [
        format!("CREATE ROLE {user}"),
        format!("GRANT ALL PRIVILEGES ON SYSTEM TO {user}"),
        format!("GRANT ALL PRIVILEGES ON CLUSTER quickstart TO {user}"),
        format!("GRANT ALL PRIVILEGES ON DATABASE materialize TO {user}"),
        format!("GRANT ALL PRIVILEGES ON SCHEMA materialize.public TO {user}"),
    ] {
        system.batch_execute(&statement).unwrap();
    }
    let mut client = server.connect(postgres::NoTls).unwrap();
    let tables = [
        "http_t",
        "http_simple_t",
        "ws_t",
        "ws_simple_t",
        "pg_t",
        "pg_simple_t",
    ];
    for table in tables {
        client
            .batch_execute(&format!("CREATE TABLE {table} (a int)"))
            .unwrap();
    }
    for table in ["http_t", "http_simple_t"] {
        system
            .batch_execute(&format!("GRANT ALL PRIVILEGES ON TABLE {table} TO {user}"))
            .unwrap();
    }

    let http_url = Url::parse(&format!("http://{}/api/sql", server.http_local_addr())).unwrap();
    let mut http_request = |table: &str, request: serde_json::Value| {
        let http_url = http_url.clone();
        with_failing_insert_commit(&mut client, table, move || {
            Client::new()
                .post(http_url)
                .json(&request)
                .send()
                .unwrap()
                .json::<serde_json::Value>()
                .unwrap()
        })
    };
    let body = http_request(
        "http_t",
        serde_json::json!({
            "queries": [{"query": "INSERT INTO http_t VALUES (1)"}, {"query": "SELECT 1"}]
        }),
    );
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 1, "one result, the commit failure: {body}");
    assert_eq!(results[0]["error"]["code"], "40001", "{body}");

    // In a simple request the commit follows the rows of the last statement, and its failure
    // replaces that statement's rows.
    let body = http_request(
        "http_simple_t",
        serde_json::json!({"query": "INSERT INTO http_simple_t VALUES (1); SELECT 1"}),
    );
    let results = body["results"].as_array().unwrap();
    assert_eq!(
        results.len(),
        2,
        "the INSERT's result and the commit failure: {body}"
    );
    assert_eq!(results[0]["ok"], "INSERT 0 1", "{body}");
    assert_eq!(results[1]["error"]["code"], "40001", "{body}");

    let (mut ws, _resp) = tungstenite::connect(server.ws_addr()).unwrap();
    test_util::auth_with_ws(&mut ws, BTreeMap::default()).unwrap();
    let (mut ws, msgs) = with_failing_insert_commit(&mut client, "ws_t", move || {
        let msgs = ws_request_messages(
            &mut ws,
            serde_json::json!({
                "queries": [{"query": "INSERT INTO ws_t VALUES (1)"}, {"query": "SELECT 1"}]
            }),
        );
        (ws, msgs)
    });
    assert_eq!(msgs, ["CommandStarting", "Error 40001"]);

    // In a simple request the statements share one implicit transaction, which commits after
    // the rows of the last statement and before its completion.
    let (_ws, msgs) = with_failing_insert_commit(&mut client, "ws_simple_t", move || {
        let msgs = ws_request_messages(
            &mut ws,
            serde_json::json!({"query": "INSERT INTO ws_simple_t VALUES (1); SELECT 1"}),
        );
        (ws, msgs)
    });
    assert_eq!(
        msgs,
        [
            "CommandStarting",
            "CommandComplete INSERT 0 1",
            "CommandStarting",
            "Rows",
            "Row",
            "Error 40001",
        ]
    );

    // pgwire's simple query protocol commits likewise, so the commit error replaces the
    // CommandComplete of the statement that ends the query.
    let pgwire_addr = server.sql_local_addr();
    let msgs = with_failing_insert_commit(&mut client, "pg_t", move || {
        pgwire_simple_query_messages(pgwire_addr, "INSERT INTO pg_t VALUES (1)")
    });
    assert_eq!(msgs, ["Error 40001"]);
    let msgs = with_failing_insert_commit(&mut client, "pg_simple_t", move || {
        pgwire_simple_query_messages(pgwire_addr, "INSERT INTO pg_simple_t VALUES (1); SELECT 1")
    });
    assert_eq!(msgs, ["CommandComplete", "Rows", "Row", "Error 40001"]);

    for table in tables {
        let count: i64 = client
            .query_one(&format!("SELECT count(*) FROM {table}"), &[])
            .unwrap()
            .get(0);
        assert_eq!(count, 0, "the failed write to {table} must not land");
    }
}

/// Implicit commit waits are outside result readiness, but explicit COMMIT executes the wait.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_execution_time_result_ready_boundary() {
    const HOLD: Duration = Duration::from_secs(1);
    const FAILPOINT: &str = "group_commit_before_apply_write";

    fn arm() {
        fail::cfg_callback(FAILPOINT, move || {
            // Keep runtime workers available while delaying the ordered group committer.
            // Delay every commit because the first one may only advance table uppers.
            tokio::task::block_in_place(|| {
                thread::sleep(HOLD);
            })
        })
        .unwrap();
    }
    let micros = |detail: &serde_json::Value| detail["duration_us"].as_u64().unwrap();
    let hold_micros = u64::try_from(HOLD.as_micros()).unwrap();

    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    client.batch_execute("CREATE TABLE dt (a int)").unwrap();

    let (mut ws, _resp) = tungstenite::connect(server.ws_addr()).unwrap();
    test_util::auth_with_ws(
        &mut ws,
        BTreeMap::from([("emit_execution_time_notice".into(), "on".into())]),
    )
    .unwrap();
    // Bound a broken request instead of hanging the test.
    if let tungstenite::stream::MaybeTlsStream::Plain(stream) = ws.get_ref() {
        stream
            .set_read_timeout(Some(Duration::from_secs(120)))
            .unwrap();
    }
    // Sends `request` and returns the details of its execution time notices and how long the
    // request took.
    let mut run_ws = |request: serde_json::Value| {
        arm();
        let start = Instant::now();
        ws.send(Message::Text(request.to_string().into())).unwrap();
        let mut details = Vec::new();
        loop {
            let Message::Text(text) = ws.read().expect("request must complete") else {
                continue;
            };
            let msg: serde_json::Value = serde_json::from_str(&text).unwrap();
            match msg["type"].as_str().unwrap() {
                "Notice" if msg["payload"]["code"] == "MZ012" => {
                    let detail: serde_json::Value =
                        serde_json::from_str(msg["payload"]["detail"].as_str().unwrap()).unwrap();
                    details.push(detail);
                }
                "ReadyForQuery" => break,
                "Error" => panic!("{msg}"),
                _ => {}
            }
        }
        fail::remove(FAILPOINT);
        (details, start.elapsed())
    };

    // Compare the reported duration with the entire request, not an absolute speed limit.
    // The commit delay must be absent even though success is delivered after that wait.
    let (details, elapsed) = run_ws(serde_json::json!({
        "queries": [{"query": "INSERT INTO dt VALUES (1)"}]
    }));
    let kinds: Vec<_> = details.iter().map(|d| d["kind"].clone()).collect();
    assert_eq!(kinds, ["staged"], "{details:?}");
    assert!(
        elapsed >= Duration::from_micros(micros(&details[0])) + HOLD,
        "{details:?}, request took {elapsed:?}"
    );

    // In an explicit transaction, `COMMIT` carries the commit.
    let (details, _) = run_ws(serde_json::json!({
        "queries": [
            {"query": "BEGIN"},
            {"query": "INSERT INTO dt VALUES (3)"},
            {"query": "COMMIT"}
        ]
    }));
    let kinds: Vec<_> = details.iter().map(|d| d["kind"].clone()).collect();
    assert_eq!(kinds, ["completed", "staged", "completed"], "{details:?}");
    assert!(micros(&details[2]) >= hold_micros, "{details:?}");

    // pgwire's simple query protocol commits before the statement's `CommandComplete` too.
    let (notice_tx, notice_rx) = std::sync::mpsc::channel();
    let mut pg = server
        .pg_config()
        .options("--emit_execution_time_notice=on --welcome_message=off")
        .notice_callback(move |notice| {
            let _ = notice_tx.send(notice);
        })
        .connect(postgres::NoTls)
        .unwrap();
    arm();
    let start = Instant::now();
    pg.batch_execute("INSERT INTO dt VALUES (4)").unwrap();
    let elapsed = start.elapsed();
    fail::remove(FAILPOINT);
    let details: Vec<serde_json::Value> = notice_rx
        .try_iter()
        .filter(|notice| notice.code().code() == "MZ012")
        .map(|notice| serde_json::from_str(notice.detail().unwrap()).unwrap())
        .collect();
    let kinds: Vec<_> = details.iter().map(|d| d["kind"].clone()).collect();
    assert_eq!(kinds, ["staged"], "{details:?}");
    assert!(
        elapsed >= Duration::from_micros(micros(&details[0])) + HOLD,
        "{details:?}, request took {elapsed:?}"
    );
}

/// Regression test for SQL-428: the JSON `/api/sql` endpoint enforces
/// `max_result_size` on `Row::byte_len`, the same quantity the WebSocket
/// transport and pgwire use. A result that exceeds the cap fails cleanly with a
/// result-size error rather than being buffered whole, while a result under the
/// cap succeeds.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_http_sql_result_size_limit() {
    let server = test_util::TestHarness::default().start_blocking();

    // Lower the cap to its minimum. `max_result_size` is a system parameter, so
    // set it via the internal (system) port. A normal session cannot.
    let mut system = server.connect_internal(postgres::NoTls).unwrap();
    system
        .batch_execute("ALTER SYSTEM SET max_result_size = '1MB'")
        .unwrap();

    let http_url = Url::parse(&format!("http://{}/api/sql", server.http_local_addr())).unwrap();
    let post = |query: &str| -> serde_json::Value {
        let json = serde_json::json!({ "query": query });
        let res = Client::new()
            .post(http_url.clone())
            .json(&json)
            .send()
            .unwrap();
        res.json().unwrap()
    };

    // A result whose rows exceed the cap fails cleanly.
    let body = post("SELECT * FROM generate_series(1, 500000)");
    let results = body.get("results").unwrap().as_array().unwrap();
    let err = results[0]
        .get("error")
        .and_then(|e| e.get("message"))
        .and_then(|m| m.as_str());
    assert!(
        err.map_or(false, |m| m.contains("result exceeds max size")),
        "expected a result-size error, got: {body}"
    );

    // A result that fits under the cap succeeds.
    let body = post("SELECT * FROM generate_series(1, 3)");
    let results = body.get("results").unwrap().as_array().unwrap();
    assert!(
        results[0].get("error").is_none(),
        "expected success, got: {body}"
    );
    let rows = results[0].get("rows").unwrap().as_array().unwrap();
    assert_eq!(rows.len(), 3);
}

/// Regression test for SQL-423: a SUBSCRIBE whose client stops reading is
/// retired once its coordinator-side buffer exceeds
/// `subscribe_max_buffered_bytes`, rather than growing environmentd's memory
/// without bound. The client sees a clean "fell behind" error.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_subscribe_buffer_bound() {
    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "subscribe_max_buffered_bytes".to_string(),
            "1024".to_string(),
        )
        .start_blocking();

    let mut writer = server.connect(postgres::NoTls).unwrap();
    writer.batch_execute("CREATE TABLE t (a bigint)").unwrap();

    // Open a SUBSCRIBE over COPY but never read from it, so the coordinator-side
    // buffer fills once the socket backs up.
    let mut reader_client = server.connect(postgres::NoTls).unwrap();
    let mut copy = reader_client
        .copy_out("COPY (SUBSCRIBE t) TO STDOUT")
        .unwrap();

    // Drive far more than the 1 KiB budget through the subscribe while the
    // reader is not draining.
    for _ in 0..200 {
        writer
            .batch_execute("INSERT INTO t SELECT generate_series(1, 1000)")
            .unwrap();
    }

    // Draining now surfaces the terminal "fell behind" error rather than an
    // unbounded backlog. The COPY read fails with the underlying DB error, whose
    // message lives in the error's source chain (the top-level display is just
    // "db error").
    let mut buf = Vec::new();
    let io_err = std::io::Read::read_to_end(&mut copy, &mut buf).unwrap_err();
    let mut chain = io_err.to_string();
    let mut source = std::error::Error::source(&io_err);
    while let Some(err) = source {
        chain.push_str(" | ");
        chain.push_str(&err.to_string());
        source = err.source();
    }
    assert!(
        chain.contains("fell behind"),
        "expected a fell-behind error, got: {chain}"
    );
}

/// Regression test for SQL-423: a client that drains each batch as it arrives is
/// never retired, however many batches flow past the budget in total. A false
/// `SubscribeFellBehind` on a well-behaved client is the failure mode this
/// budget must not introduce.
///
/// The budget here is 64 KiB and each batch costs at least the 1 KiB per-message
/// overhead, so a client that stopped draining would be retired within ~64 of
/// the 200 batches.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_subscribe_keeping_up_client_not_retired() {
    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "subscribe_max_buffered_bytes".to_string(),
            "65536".to_string(),
        )
        .start_blocking();

    let mut writer = server.connect(postgres::NoTls).unwrap();
    writer.batch_execute("CREATE TABLE t (a bigint)").unwrap();

    let mut reader = server.connect(postgres::NoTls).unwrap();
    reader
        .batch_execute("BEGIN; DECLARE c CURSOR FOR SUBSCRIBE t")
        .unwrap();

    // `FETCH` defaults to `WaitOnce`, so each round trip blocks until the batch
    // for the insert it follows has arrived. That makes the drain deterministic
    // rather than timing-dependent.
    const BATCHES: usize = 200;
    let mut rows_seen = 0;
    for i in 0..BATCHES {
        writer
            .execute("INSERT INTO t VALUES ($1)", &[&i64::try_from(i).unwrap()])
            .unwrap();
        rows_seen += reader
            .query("FETCH ALL c", &[])
            .expect("a client that keeps up must not be retired")
            .len();
    }
    assert_eq!(rows_seen, BATCHES);
}

/// Regression test for SQL-423: a SUBSCRIBE whose snapshot is a single batch
/// larger than `subscribe_max_buffered_bytes` completes when the client reads it
/// promptly. The budget bounds accumulated backlog, not the size of any single
/// batch, and it is independent of `max_result_size`, which is what bounds an
/// individual batch.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_subscribe_single_large_batch_not_retired() {
    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "subscribe_max_buffered_bytes".to_string(),
            "1024".to_string(),
        )
        .start_blocking();

    let mut client = server.connect(postgres::NoTls).unwrap();

    // Subscribe to a finite collection whose snapshot is a single batch far
    // larger than the 1 KiB budget. The subscribe finishes once the snapshot is
    // delivered, and a client reading it promptly (via `query`) keeps the
    // backlog at that single batch, so it must stream to completion rather than
    // be retired with a "fell behind" error.
    let rows: usize = 10_000;
    let returned = client
        .query(
            &format!("SUBSCRIBE TO (SELECT * FROM generate_series(1, {rows}))"),
            &[],
        )
        .expect("single large snapshot batch should stream, not be retired");
    assert_eq!(returned.len(), rows);
}

#[derive(Debug, Deserialize)]
struct HttpResponse<R> {
    results: Vec<R>,
}

#[derive(Debug, Deserialize)]
struct HttpRows {
    rows: Vec<Vec<serde_json::Value>>,
    desc: HttpResponseDesc,
    notices: Vec<Notice>,
}

#[derive(Debug, Deserialize)]
struct HttpResponseDesc {
    columns: Vec<HttpResponseColumn>,
}

#[derive(Debug, Deserialize)]
struct HttpResponseColumn {
    name: String,
}

#[derive(Debug, Deserialize)]
struct Notice {
    message: String,
    #[serde(rename = "severity")]
    _severity: String,
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn test_http_options_param() {
    let server = test_util::TestHarness::default().start_blocking();

    #[derive(Debug, Serialize)]
    struct Params {
        options: String,
    }

    let make_request = |params| {
        let http_url = Url::parse(&format!(
            "http://{}/api/sql?{}",
            server.http_local_addr(),
            params
        ))
        .unwrap();

        let json = r#"{ "query": "SHOW application_name;" }"#;
        let json: serde_json::Value = serde_json::from_str(json).unwrap();
        Client::new().post(http_url).json(&json).send().unwrap()
    };

    //
    // Happy path, valid and correctly formatted options dictionary.
    //
    let options = BTreeMap::from([("application_name", "yet_another_client")]);
    let options = serde_json::to_string(&options).unwrap();
    let params = serde_urlencoded::to_string(Params { options }).unwrap();

    let resp = make_request(params);
    assert!(resp.status().is_success());

    let mut result: HttpResponse<HttpRows> = resp.json().unwrap();
    assert_eq!(result.results.len(), 1);

    let mut rows = result.results.pop().unwrap();
    assert!(rows.notices.is_empty());

    let row = rows.rows.pop().unwrap().pop().unwrap();
    let col = rows.desc.columns.pop().unwrap().name;

    assert_eq!(col, "application_name");
    assert_eq!(row, "yet_another_client");

    //
    // Malformed options dictionary.
    //
    let params = "options=not_a_urlencoded_json_object".to_string();
    let resp = make_request(params);
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    //
    // Correctly formed options dictionary, but invalid param.
    //
    let options = BTreeMap::from([("not_a_session_var", "hmmmm")]);
    let options = serde_json::to_string(&options).unwrap();
    let params = serde_urlencoded::to_string(Params { options }).unwrap();

    let resp = make_request(params);
    assert!(resp.status().is_success());

    let result: HttpResponse<HttpRows> = resp.json().unwrap();
    assert_eq!(result.results.len(), 1);
    assert_eq!(result.results[0].notices.len(), 1);

    let notice = &result.results[0].notices[0];
    assert!(
        notice
            .message
            .contains(r#"startup setting not_a_session_var not set"#)
    );
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_max_connections_on_all_interfaces() {
    let query = "SELECT 1";
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    let mut mz_client = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();
    mz_client
        .batch_execute("ALTER SYSTEM SET superuser_reserved_connections = 1")
        .unwrap();
    mz_client
        .batch_execute("ALTER SYSTEM SET max_connections = 2")
        .unwrap();

    let client = server.connect(postgres::NoTls).unwrap();

    let ws_url = server.ws_addr();
    let http_url = Url::parse(&format!("http://{}/api/sql", server.http_local_addr())).unwrap();
    let json = format!("{{\"query\":\"{query}\"}}");
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();

    {
        // while postgres client is connected, http connections error out
        let res = Client::new()
            .post(http_url.clone())
            .json(&json)
            .send()
            .unwrap();
        let status = res.status();
        let text = res.text().expect("no body?");
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_contains!(
            text,
            "creating connection would violate max_connections limit (desired: 2, limit: 2, current: 1)"
        );
    }

    {
        // while postgres client is connected, websockets can't auth
        let (mut ws, _resp) = tungstenite::connect(ws_url.clone()).unwrap();
        let err = test_util::auth_with_ws(&mut ws, BTreeMap::default()).unwrap_err();
        assert_contains!(
            err.to_string_with_causes(),
            "creating connection would violate max_connections limit (desired: 2, limit: 2, current: 1)"
        );
    }

    tracing::info!("closing postgres client");
    client.close().unwrap();
    tracing::info!("closed postgres client");

    tracing::info!("waiting for postgres client to close so that the query goes through");
    Retry::default().max_tries(10).retry(|_state| {
            let res = Client::new().post(http_url.clone()).json(&json).send().unwrap();
            let status = res.status();
            if status == StatusCode::INTERNAL_SERVER_ERROR {
                assert_contains!(res.text().expect("expect body"), "creating connection would violate max_connections limit (desired: 2, limit: 2, current: 1)");
                return Err(());
            }
            assert_eq!(status, StatusCode::OK);
            let result: HttpResponse<HttpRows> = res.json().unwrap();
            assert_eq!(result.results.len(), 1);
            assert_eq!(result.results[0].rows, vec![vec!["1"]]);
            Ok(())
        }).unwrap();

    tracing::info!("http query succeeded");
    let (mut ws, _resp) = tungstenite::connect(ws_url).unwrap();
    test_util::auth_with_ws(&mut ws, BTreeMap::default()).unwrap();
    let json = format!("{{\"query\":\"{query}\"}}");
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    ws.send(Message::Text(json.to_string().into())).unwrap();

    // The specific error isn't forwarded to the client, the connection is just closed.
    match ws.read() {
        Ok(Message::Text(msg)) => {
            assert_eq!(
                msg,
                r#"{"type":"CommandStarting","payload":{"has_rows":true,"is_streaming":false}}"#
            );
            assert_eq!(
                ws.read().unwrap(),
                Message::Text(format!(
                    r#"{{"type":"Rows","payload":{{"columns":[{{"name":"{UNKNOWN_COLUMN_NAME}","type_oid":23,"type_len":4,"type_mod":-1}}]}}}}"#
                ).into())
            );
            assert_eq!(
                ws.read().unwrap(),
                Message::Text("{\"type\":\"Row\",\"payload\":[\"1\"]}".to_string().into())
            );
            tracing::info!("data: {:?}", ws.read().unwrap());
        }
        Ok(msg) => panic!("unexpected msg: {msg:?}"),
        Err(e) => panic!("{e}"),
    }

    // While the websocket connection is still open, http requests fail
    let res = Client::new().post(http_url).json(&json).send().unwrap();
    tracing::info!("res: {:#?}", res);
    let status = res.status();
    let text = res.text().expect("no body?");
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_contains!(
        text,
        "creating connection would violate max_connections limit (desired: 2, limit: 2, current: 1)"
    );

    // Make sure lowering our max connections below the current limit does not
    // cause a panic.
    mz_client
        .batch_execute("ALTER SYSTEM SET max_connections = 10")
        .unwrap();

    // Open a few connections (kept alive to test connection limits).
    #[allow(clippy::collection_is_never_read)]
    let mut clients = Vec::new();
    for _ in 0..5 {
        let client = server
            .pg_config()
            .connect(postgres::NoTls)
            .expect("success opening client");
        clients.push(client);
    }

    // Lower the connection below the number of open clients.
    mz_client
        .batch_execute("ALTER SYSTEM SET max_connections = 2")
        .unwrap();

    // Opening a new connection should fail.
    let result = server.pg_config().connect(postgres::NoTls);
    let Err(failure) = result else {
        panic!("unexpected success connecting to server");
    };
    assert_contains!(
        failure.to_string_with_causes(),
        "creating connection would violate max_connections limit (desired: 7, limit: 2, current: 6)"
    );
}

// Test max_connections and superuser_reserved_connections.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[allow(clippy::disallowed_methods)]
async fn test_max_connections_limits() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let regular_user = UserConfig::generate(
        tenant_id.clone(),
        "user@_.com",
        vec!["MaterializePlatform".into()],
    );
    let admin_user = UserConfig::generate(
        tenant_id.clone(),
        "admin@_.com",
        vec!["MaterializePlatformAdmin".into()],
    );
    let users = BTreeMap::from([
        (regular_user.email.clone(), regular_user.clone()),
        (admin_user.email.clone(), admin_user.clone()),
    ]);

    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();

    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        SYSTEM_TIME.clone(),
        500,
        None,
        None,
    )
    .await
    .unwrap();

    let frontegg_auth = FronteggAuthentication::new(
        FronteggConfig {
            admin_api_token_url: frontegg_server.auth_api_token_url(),
            decoding_key: DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap(),
            tenant_id: Some(tenant_id),
            now: SYSTEM_TIME.clone(),
            refresh_drop_lru_size: DEFAULT_REFRESH_DROP_LRU_CACHE_SIZE,
            refresh_drop_factor: DEFAULT_REFRESH_DROP_FACTOR,
        },
        mz_frontegg_auth::Client::default(),
        &metrics_registry,
    );

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    let tls = make_pg_tls(|b| Ok(b.set_verify(SslVerifyMode::NONE)));

    let connect_regular_user = || async {
        server
            .connect()
            .ssl_mode(SslMode::Require)
            .with_tls(tls.clone())
            .user(&regular_user.email)
            .password(&regular_user.frontegg_password())
            .await
    };
    let connect_external_admin = || async {
        server
            .connect()
            .ssl_mode(SslMode::Require)
            .with_tls(tls.clone())
            .user(&admin_user.email)
            .password(&admin_user.frontegg_password())
            .await
    };
    let connect_system_user = || async { server.connect().internal().await };

    let mz_client = connect_system_user().await.unwrap();
    mz_client
        .batch_execute("ALTER SYSTEM SET max_connections TO 1")
        .await
        .unwrap();
    mz_client
        .batch_execute("ALTER SYSTEM SET superuser_reserved_connections = 1")
        .await
        .unwrap();

    // No regular user connections when max_connections = superuser_reserved_connections.
    assert_contains!(
        connect_regular_user()
            .await
            .expect_err("connect should fail")
            .to_string_with_causes(),
        "creating connection would violate max_connections limit"
    );

    // Set this real high to make sure nothing bad happens.
    mz_client
        .batch_execute("ALTER SYSTEM SET superuser_reserved_connections = 100")
        .await
        .unwrap();
    assert_contains!(
        connect_regular_user()
            .await
            .expect_err("connect should fail")
            .to_string_with_causes(),
        "creating connection would violate max_connections limit"
    );

    mz_client
        .batch_execute("ALTER SYSTEM SET superuser_reserved_connections = 0")
        .await
        .unwrap();

    {
        let client1 = connect_regular_user().await.unwrap();
        client1.batch_execute("SELECT 1").await.unwrap();

        assert_contains!(
            connect_regular_user()
                .await
                .expect_err("connect should fail")
                .to_string_with_causes(),
            "creating connection would violate max_connections limit"
        );

        assert_contains!(
            connect_regular_user()
                .await
                .expect_err("connect should fail")
                .to_string_with_causes(),
            "creating connection would violate max_connections limit"
        );

        let mz_client2 = connect_system_user().await.unwrap();
        mz_client2
            .batch_execute("SELECT 1")
            .await
            .expect("super users are still allowed to do queries");

        // External admins can't get around the connection limit.
        assert_contains!(
            connect_external_admin()
                .await
                .expect_err("connect should fail")
                .to_string_with_causes(),
            "creating connection would violate max_connections limit"
        );

        // Bump the limits.
        mz_client
            .batch_execute("ALTER SYSTEM SET max_connections TO 2")
            .await
            .unwrap();
        mz_client
            .batch_execute("ALTER SYSTEM SET superuser_reserved_connections = 1")
            .await
            .unwrap();

        // Regular users still should not connect.
        assert_contains!(
            connect_regular_user()
                .await
                .expect_err("connect should fail")
                .to_string_with_causes(),
            "creating connection would violate max_connections limit"
        );

        // But external admin should succeed.
        connect_external_admin().await.unwrap();
    }
    // after a client disconnects we can connect once the server notices the close
    Retry::default()
        .max_tries(10)
        .retry_async(|_state| async {
            let client = match connect_regular_user().await {
                Err(e) => {
                    assert_contains!(
                        e.to_string_with_causes(),
                        "creating connection would violate max_connections limit"
                    );
                    return Err(());
                }
                Ok(client) => client,
            };
            client.batch_execute("SELECT 1").await.unwrap();
            Ok(())
        })
        .await
        .unwrap();

    mz_client
        .batch_execute("ALTER SYSTEM RESET max_connections")
        .await
        .unwrap();

    // We can create lots of clients now (kept alive to test connection limits).
    #[allow(clippy::collection_is_never_read)]
    let mut clients = Vec::new();
    for _ in 0..10 {
        let client = connect_regular_user().await.unwrap();
        client.batch_execute("SELECT 1").await.unwrap();
        clients.push(client);
    }
}

// Exercises races between session termination and connection startup: a
// terminating connection must not tear down another session's state via a
// reused connection ID, and a client abandoning a failed startup must not
// panic the Coordinator.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_termination_races() {
    let server = test_util::TestHarness::default().start().await;

    {
        let client = server.connect().await.unwrap();
        client
            .batch_execute("CREATE TABLE t (a INT);")
            .await
            .unwrap();
    }

    let http_url = Url::parse(&format!("http://{}/api/sql", server.http_local_addr())).unwrap();
    let select_json = "{\"queries\":[{\"query\":\"SELECT * FROM t;\",\"params\":[]}]}";
    let select_json: serde_json::Value = serde_json::from_str(select_json).unwrap();

    let insert_json = "{\"queries\":[{\"query\":\"INSERT INTO t VALUES (1);\",\"params\":[]}]}";
    let insert_json: serde_json::Value = serde_json::from_str(insert_json).unwrap();

    // The goal here is to start some connection `B`, after another connection `A` has
    // terminated, but while connection `A` still has some asynchronous work in flight. Then
    // connection `A` will terminate it's session after connection `B` has started it's own
    // session. If they use the same connection ID, then `A` will accidentally tear down `B`'s
    // state and `B` will panic at any point it tries to access it's state. If they don't use
    // the same connection ID, then everything will be fine.
    fail::cfg("async_prepare", "return(true)").unwrap();
    for i in 0..50 {
        let http_url = http_url.clone();
        if i % 2 == 0 {
            let fut = reqwest::Client::new()
                .post(http_url)
                .json(&select_json)
                .send();
            let time = tokio::time::sleep(Duration::from_millis(500));
            futures::select! {
                _ = fut.fuse() => {},
                _ = time.fuse() => {},
            }
        } else {
            reqwest::Client::new()
                .post(http_url)
                .json(&insert_json)
                .send()
                .await
                .unwrap();
        }
    }

    let client = server.connect().await.unwrap();
    client.batch_execute("SELECT 1").await.unwrap();

    // Reuse the running server to also exercise a second connection-lifecycle
    // regression: a client abandoning a failed startup. When startup fails,
    // the Coordinator never registers the connection in `active_conns`, so
    // the cleanup guard in `Client::startup` must not send a `Terminate`
    // command for it when the startup future is dropped without observing the
    // error response. A Terminate for an unknown connection panics the
    // Coordinator.

    // This phase does not prepare statements, disable the failpoint anyway to
    // keep the phases independent.
    fail::cfg("async_prepare", "off").unwrap();

    // Make startup fail deterministically for user roles.
    let system_client = server.connect().internal().await.unwrap();
    system_client
        .batch_execute("ALTER SYSTEM SET allow_user_sessions = false")
        .await
        .unwrap();

    let adapter_client = server.inner.adapter_client();

    // The cleanup guard only runs on a response the startup future never observed, so
    // the future has to be left pending on its first poll. That poll both sends the
    // Startup command and polls the response channel, and the Coordinator runs on its
    // own thread, so it can answer in between and resolve the future right away. Retry
    // until the poll lands while the response is still in flight. A lost attempt
    // leaves nothing behind, a failed startup registers no state in the Coordinator.
    let mut fut = None;
    for _ in 0..100 {
        let conn_id = adapter_client.new_conn_id().unwrap();
        let session = adapter_client.new_session(
            SessionConfig {
                conn_id,
                uuid: Uuid::new_v4(),
                user: "materialize".to_string(),
                client_ip: None,
                external_metadata_rx: None,
                helm_chart_version: None,
                authenticator_kind: AuthenticatorKind::None,
                groups: None,
            },
            Authenticated,
        );
        // Box the future so that dropping it below drops the future itself, not
        // just a reference to it.
        let mut candidate = Box::pin(adapter_client.startup(session));
        // The first poll sends the Startup command to the Coordinator and installs
        // the cleanup guard around the response channel.
        if futures::poll!(&mut candidate).is_pending() {
            fut = Some(candidate);
            break;
        }
    }
    let fut = fut.expect("startup always answered before its first poll finished");

    // Wait for the Coordinator to process the Startup command and place the
    // startup error in the response channel. Commands on the client channel
    // are processed in order, so a completed round trip implies the Startup
    // command has been processed.
    let _ = adapter_client.get_system_vars().await;
    // Drop the future without observing the response. The cleanup guard must
    // not send a Terminate command for the never-registered connection.
    drop(fut);

    // The Coordinator must be unharmed. System sessions are exempt from
    // `allow_user_sessions`, so a working internal connection shows the
    // Coordinator is still alive.
    let check = async {
        let client = server.connect().internal().await.unwrap();
        client.batch_execute("SELECT 1").await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(30), check)
        .await
        .expect("coordinator did not survive an abandoned failed startup");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
async fn test_session_owned_completion_after_role_drop() {
    use mz_adapter::session::{EndTransactionAction, TransactionStatus};
    use mz_postgres_util::{batch_execute, sql};

    let server = test_util::TestHarness::default().start().await;
    let admin = server.connect().await.unwrap();
    batch_execute(&admin, sql!("CREATE ROLE completion_reader"))
        .await
        .unwrap();
    let adapter = server.inner.adapter_client();
    let session = adapter.new_session(
        SessionConfig {
            conn_id: adapter.new_conn_id().unwrap(),
            uuid: Uuid::new_v4(),
            user: "completion_reader".into(),
            client_ip: Some(std::net::Ipv4Addr::LOCALHOST.into()),
            external_metadata_rx: None,
            helm_chart_version: None,
            authenticator_kind: AuthenticatorKind::None,
            groups: None,
        },
        Authenticated,
    );
    let mut session = adapter.startup(session).await.unwrap();
    session.start_transaction(Some(1)).unwrap();
    let stmt = mz_sql::parse::parse("SELECT 1").unwrap().pop().unwrap().ast;
    session
        .declare("completion_portal".into(), stmt, "SELECT 1".into())
        .await
        .unwrap();
    batch_execute(&admin, sql!("DROP ROLE completion_reader"))
        .await
        .unwrap();

    let before = adapter.metrics().frontend_transaction_completions.get();
    let error = session
        .end_transaction(EndTransactionAction::Commit)
        .await
        .unwrap_err();
    assert_contains!(error.to_string(), "concurrently dropped");
    assert_eq!(
        adapter.metrics().frontend_transaction_completions.get(),
        before + 1
    );
    assert!(matches!(
        session.session().transaction(),
        TransactionStatus::Default
    ));
    assert!(
        session
            .session()
            .get_portal_unverified("completion_portal")
            .is_none()
    );
}

#[mz_ore::test]
fn test_internal_console_proxy() {
    let server = test_util::TestHarness::default().start_blocking();

    let res = Client::builder()
        .build()
        .unwrap()
        .get(
            Url::parse(&format!(
                "http://{}/internal-console/",
                server.internal_http_local_addr()
            ))
            .unwrap(),
        )
        .send()
        .unwrap();

    assert_eq!(res.status().is_success(), true);
    assert_contains!(
        res.headers().get(CONTENT_TYPE).unwrap().to_str().unwrap(),
        "text/html"
    );
}

/// Serves a canned HTTP response on a local port, counting requests. Stands in
/// for the upstream console deployment in proxy tests.
fn spawn_mock_console_upstream(body: &'static str) -> (String, Arc<AtomicUsize>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&hits);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else {
                continue;
            };
            hits_clone.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf);
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/html\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    (format!("http://{}", addr), hits)
}

#[mz_ore::test]
fn test_internal_console_proxy_preview_build() {
    let (upstream_url, upstream_hits) = spawn_mock_console_upstream("default-build");
    let server = test_util::TestHarness::default()
        .with_internal_console_redirect_url(Some(upstream_url))
        .start_blocking();

    let client = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let base = format!(
        "http://{}/internal-console/",
        server.internal_http_local_addr()
    );

    // Without a selection, the default upstream serves the request.
    let res = client.get(Url::parse(&base).unwrap()).send().unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.text().unwrap(), "default-build");

    // A GET with a preview build label only renders the confirmation page.
    let res = client
        .get(Url::parse(&format!("{base}?preview_build=console-git-foo&x=1")).unwrap())
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers().get(SET_COOKIE), None);
    let body = res.text().unwrap();
    assert_contains!(body.as_str(), "console-git-foo.127.0.0.1");
    assert_contains!(body.as_str(), "<form method=\"post\"");

    // POSTing the selection sets the cookie and redirects back to the same
    // path, preserving unrelated query parameters.
    let res = client
        .post(Url::parse(&format!("{base}?preview_build=console-git-foo&x=1")).unwrap())
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        res.headers().get(LOCATION).unwrap().to_str().unwrap(),
        "/internal-console/?x=1"
    );
    let cookie = res.headers().get(SET_COOKIE).unwrap().to_str().unwrap();
    assert_contains!(cookie, "mz_console_preview_build=console-git-foo");
    assert_contains!(cookie, "Path=/internal-console");

    // A cross-site POST is rejected on its own provenance, independent of the
    // fronting proxy's session cookie policy.
    for (header, value) in [
        ("sec-fetch-site", "cross-site"),
        (ORIGIN.as_str(), "https://attacker.example"),
    ] {
        let res = client
            .post(Url::parse(&format!("{base}?preview_build=console-git-foo")).unwrap())
            .header(header, value)
            .send()
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
        assert_eq!(res.headers().get(SET_COOKIE), None);
    }

    // A same-origin POST declaring its provenance still succeeds.
    let res = client
        .post(Url::parse(&format!("{base}?preview_build=console-git-foo")).unwrap())
        .header("sec-fetch-site", "same-origin")
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::SEE_OTHER);

    // An invalid label and a label without the console-git- prefix are
    // rejected outright.
    for label in ["Bad_Label", "other-subdomain"] {
        let res = client
            .get(Url::parse(&format!("{base}?preview_build={label}")).unwrap())
            .send()
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    // A POST without a selection is not proxied.
    let res = client.post(Url::parse(&base).unwrap()).send().unwrap();
    assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED);

    // A selection cookie routes the request to the preview host instead of
    // the default upstream. `https://console-git-foo.127.0.0.1` is
    // unreachable, so the proxy serves the recovery page rather than falling
    // back.
    let hits_before = upstream_hits.load(Ordering::SeqCst);
    let res = client
        .get(Url::parse(&base).unwrap())
        .header(COOKIE, "mz_console_preview_build=console-git-foo")
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
    assert_contains!(res.text().unwrap(), "?preview_build=");
    assert_eq!(upstream_hits.load(Ordering::SeqCst), hits_before);

    // Invalid or non-prefixed cookie values are ignored, serving the default
    // build.
    for cookie in [
        "mz_console_preview_build=NOT!VALID",
        "mz_console_preview_build=other-subdomain",
    ] {
        let res = client
            .get(Url::parse(&base).unwrap())
            .header(COOKIE, cookie)
            .send()
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.text().unwrap(), "default-build");
    }

    // An empty selection clears the cookie.
    let res = client
        .get(Url::parse(&format!("{base}?preview_build=")).unwrap())
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::SEE_OTHER);
    let cookie = res.headers().get(SET_COOKIE).unwrap().to_str().unwrap();
    assert_contains!(cookie, "mz_console_preview_build=;");
    assert_contains!(cookie, "Max-Age=0");
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_metrics_public_endpoint() {
    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "enable_public_metrics_endpoint".to_string(),
            "true".to_string(),
        )
        .start_blocking();

    let cluster_name = "test_cluster_1";
    let label = format!("cluster_name=\"{cluster_name}\"");

    let mut client = server.connect(postgres::NoTls).unwrap();
    client
        .batch_execute(&format!(
            "CREATE CLUSTER {cluster_name} REPLICAS (r1 (SIZE 'scale=2,workers=2'))"
        ))
        .unwrap();

    let url = Url::parse(&format!(
        "http://{}/metrics/public",
        server.http_local_addr()
    ))
    .unwrap();
    let fetch_body = || {
        let res = Client::new().get(url.clone()).send().unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        res.text().unwrap()
    };

    // Retry the scrape until the replica's `http` listener is up;
    // until then `/metrics/public` only returns env's local metrics with no
    // cluster_name labels.
    Retry::default()
        .max_duration(Duration::from_secs(60))
        .retry(|_| {
            if fetch_body().contains(label.as_str()) {
                Ok(())
            } else {
                Err(format!("{label} not yet in /metrics/public"))
            }
        })
        .unwrap();

    client
        .batch_execute(&format!("DROP CLUSTER {cluster_name}"))
        .unwrap();

    assert!(!fetch_body().contains(label.as_str()));
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn test_internal_http_auth() {
    let server = test_util::TestHarness::default().start_blocking();
    let json = serde_json::json!({"query": "SELECT current_user;"});
    let url = Url::parse(&format!(
        "http://{}/api/sql",
        server.internal_http_local_addr()
    ))
    .unwrap();

    let res = Client::new()
        .post(url.clone())
        .header("x-materialize-user", "mz_system")
        .json(&json)
        .send()
        .unwrap();

    tracing::info!("response: {res:?}");
    assert_eq!(
        res.status(),
        StatusCode::OK,
        "{:?}",
        res.json::<serde_json::Value>()
    );
    // can be explicitly set to mz_system
    assert!(res.text().unwrap().to_string().contains("mz_system"));

    // Check that mz_system is a superuser
    let json_superuser = serde_json::json!({"query": "SHOW is_superuser;"});
    let res = Client::new()
        .post(url.clone())
        .header("x-materialize-user", "mz_system")
        .json(&json_superuser)
        .send()
        .unwrap();

    assert_eq!(
        res.status(),
        StatusCode::OK,
        "{:?}",
        res.json::<serde_json::Value>()
    );
    assert!(res.text().unwrap().to_string().contains("on"));

    let res = Client::new()
        .post(url.clone())
        .header("x-materialize-user", "mz_support")
        .json(&json)
        .send()
        .unwrap();

    assert_eq!(
        res.status(),
        StatusCode::OK,
        "{:?}",
        res.json::<serde_json::Value>()
    );
    // can be explicitly set to mz_support
    assert!(res.text().unwrap().to_string().contains("mz_support"));

    // Check that mz_support is not a superuser
    let res = Client::new()
        .post(url.clone())
        .header("x-materialize-user", "mz_support")
        .json(&json_superuser)
        .send()
        .unwrap();

    assert_eq!(
        res.status(),
        StatusCode::OK,
        "{:?}",
        res.json::<serde_json::Value>()
    );
    assert!(res.text().unwrap().to_string().contains("off"));

    let res = Client::new()
        .post(url.clone())
        .header("x-materialize-user", "invalid value")
        .json(&json)
        .send()
        .unwrap();

    // invalid header returns an error
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED, "{:?}", res.text());
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn test_internal_ws_auth() {
    let server = test_util::TestHarness::default().start_blocking();

    // Create our WebSocket.
    let ws_url = server.internal_ws_addr();
    let make_req = || {
        Request::builder()
            .uri(ws_url.clone())
            .method("GET")
            .header("Host", ws_url.host().unwrap())
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header("Sec-WebSocket-Key", "foobar")
            // Set our user to the mz_support user
            .header("x-materialize-user", "mz_support")
            .body(())
            .unwrap()
    };

    let (mut ws, _resp) = tungstenite::connect(make_req()).unwrap();
    let options = BTreeMap::from([
        (
            "application_name".to_string(),
            "billion_dollar_idea".to_string(),
        ),
        ("welcome_message".to_string(), "off".to_string()),
    ]);
    // We should receive error if sending the standard bearer auth, since that is unexpected
    // for the Internal HTTP API
    assert_err!(test_util::auth_with_ws(&mut ws, options.clone()));

    // Recreate the websocket
    let (mut ws, _resp) = tungstenite::connect(make_req()).unwrap();
    // Auth with OptionsOnly
    test_util::auth_with_ws_impl(
        &mut ws,
        Message::Text(
            serde_json::to_string(&WebSocketAuth::OptionsOnly { options })
                .unwrap()
                .into(),
        ),
    )
    .unwrap();

    // Query to make sure we get back the correct user, which should be
    // set from the headers passed with the websocket request.
    let json = "{\"query\":\"SELECT current_user;\"}";
    let json: serde_json::Value = serde_json::from_str(json).unwrap();
    ws.send(Message::Text(json.to_string().into())).unwrap();

    let mut read_msg = || -> WebSocketResponse {
        let msg = ws.read().unwrap();
        let msg = msg.into_text().expect("response should be text");
        serde_json::from_str(&msg).unwrap()
    };
    let starting = read_msg();
    let columns = read_msg();
    let row_val = read_msg();

    if !matches!(starting, WebSocketResponse::CommandStarting(_)) {
        panic!("wrong message!, {starting:?}");
    };

    if let WebSocketResponse::Rows(rows) = columns {
        let names: Vec<&str> = rows.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["current_user"]);
    } else {
        panic!("wrong message!, {columns:?}");
    };

    if let WebSocketResponse::Row(row) = row_val {
        let expected = serde_json::Value::String("mz_support".to_string());
        assert_eq!(row, [expected]);
    } else {
        panic!("wrong message!, {row_val:?}");
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_leader_promotion_always_using_deploy_generation() {
    let tmpdir = TempDir::new().unwrap();
    let harness = test_util::TestHarness::default()
        .unsafe_mode()
        .data_directory(tmpdir.path())
        .with_deploy_generation(2);
    {
        // propose a deploy generation for the first time
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        client.simple_query("SELECT 1").unwrap();
    }
    {
        // keep it the same, no need to promote the leader
        let server = harness.start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        client.simple_query("SELECT 1").unwrap();

        let http_client = reqwest::blocking::Client::new();

        // check that we're the leader and promotion doesn't do anything
        let status_http_url = Url::parse(&format!(
            "http://{}/api/leader/status",
            server.internal_http_local_addr()
        ))
        .unwrap();
        let res = http_client.get(status_http_url).send().unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let response = res.text().unwrap();
        assert_eq!(response, r#"{"status":"IsLeader"}"#);

        let promote_http_url = Url::parse(&format!(
            "http://{}/api/leader/promote",
            server.internal_http_local_addr()
        ))
        .unwrap();
        let res = http_client.post(promote_http_url).send().unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let response = res.text().unwrap();
        assert_eq!(response, r#"{"result":"Success"}"#);
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_leader_promotion_mixed_code_version() {
    let tmpdir = TempDir::new().unwrap();
    let this_version = mz_environmentd::BUILD_INFO.semver_version();
    let next_version = semver::Version::new(this_version.major, this_version.minor + 1, 0);
    let harness = test_util::TestHarness::default()
        .unsafe_mode()
        .data_directory(tmpdir.path())
        .with_deploy_generation(1)
        .with_code_version(this_version)
        // The caught-up stability gate would otherwise hold the new version in
        // read-only for the production default period before it reports ready.
        .with_system_parameter_default(
            "with_0dt_caught_up_check_stability_period".to_string(),
            "0s".to_string(),
        );

    // Query a server at the current version before we start a second server.
    let server_this = harness.clone().start().await;
    let client_this = server_this.connect().await.unwrap();
    client_this.simple_query("SELECT 1").await.unwrap();

    // Simulate a rolling upgrade and wait for the preflight checks.
    let listeners_next = test_util::Listeners::new(&harness).unwrap();
    let internal_http_addr_next = listeners_next.inner.http["internal"].handle.local_addr;
    let config_next = harness
        .clone()
        .with_deploy_generation(2)
        .with_code_version(next_version.clone());
    let _server_next = mz_ore::task::spawn(|| "next version", async move {
        listeners_next.serve(config_next).await.unwrap()
    })
    .abort_on_drop();

    let status_http_url_next = Url::parse(&format!(
        "http://{}/api/leader/status",
        internal_http_addr_next
    ))
    .unwrap();
    // Wait for the new version to be ready to promote.
    Retry::default()
        .retry_async(|_state| async {
            let res = reqwest::Client::new()
                .get(status_http_url_next.clone())
                .send()
                .await
                .unwrap();
            tracing::info!("{} response: {res:?}", next_version);
            assert_eq!(res.status(), StatusCode::OK);
            let response = res.text().await.unwrap();
            tracing::info!("{} response body: {response:?}", next_version);
            assert_ne!(response, r#"{"status":"IsLeader"}"#);
            if response == r#"{"status":"ReadyToPromote"}"# {
                Ok(())
            } else {
                Err(())
            }
        })
        .await
        .unwrap();
    // The next_version preflight checks shouldn't fence out the this_version
    // server.
    client_this.simple_query("SELECT 1").await.unwrap();
}

#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
async fn test_caught_up_reads_do_not_block_coordinator() {
    let tmpdir = TempDir::new().unwrap();
    let harness = test_util::TestHarness::default()
        .unsafe_mode()
        .data_directory(tmpdir.path())
        .with_deploy_generation(1);
    let _leader = harness.clone().start().await;

    let (entered_tx, entered_rx) = oneshot::channel();
    let entered_tx = Mutex::new(Some(entered_tx));
    let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
    let resume_rx = Mutex::new(resume_rx);
    fail::cfg_callback("0dt_caught_up_read", move || {
        let tx = entered_tx.lock().unwrap().take();
        if let Some(tx) = tx {
            // Leave runtime workers available while the catch-up read is held.
            tokio::task::block_in_place(|| {
                let _ = tx.send(());
                let _ = resume_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(120));
            });
        }
    })
    .unwrap();
    let follower = harness.with_deploy_generation(2).start().await;
    tokio::time::timeout(Duration::from_secs(60), entered_rx)
        .await
        .unwrap()
        .unwrap();

    let query = tokio::time::timeout(Duration::from_secs(10), async {
        let client = follower.connect().await.unwrap();
        client
            .query_one("SELECT 1", &[])
            .await
            .unwrap()
            .get::<_, i32>(0)
    })
    .await;
    // Release the read before asserting, including on a timeout, so teardown
    // never leaves a runtime worker parked at the rendezvous.
    fail::remove("0dt_caught_up_read");
    let _ = resume_tx.send(());
    assert_eq!(
        query.expect("coordinator blocked behind the caught-up read"),
        1
    );
}

/// The migrated builtin MVs that the 0dt hydration tests read.
///
/// `mz_clusters` is the interesting one: it joins the `mz_cluster_replica_size_internal` builtin
/// table, whose replacement shard is written once at bootstrap and thereafter only kept moving by
/// `read_only_mode_table_worker`.
const FORCED_BUILTIN_MIGRATION_MVS: &[&str] =
    &["mz_catalog.mz_databases", "mz_catalog.mz_clusters"];

/// How long a single read of a migrated builtin MV may take before it counts as unreadable.
const MIGRATED_BUILTIN_MV_READ_TIMEOUT: Duration = Duration::from_secs(3);

/// Reads every MV in [`FORCED_BUILTIN_MIGRATION_MVS`], reporting whether all of them returned rows.
///
/// Each read gets its own connection, dropped on timeout so the session ends and takes the peek
/// with it. `statement_timeout` bounds INSERT/UPDATE/DELETE, not a `SELECT` waiting on a frontier,
/// so it would leave the poll loop hanging on an unwritten replacement shard.
#[allow(clippy::disallowed_methods)]
async fn migrated_builtin_mvs_readable(server: &test_util::TestServer) -> bool {
    for relation in FORCED_BUILTIN_MIGRATION_MVS {
        let client = server.connect().await.unwrap();
        let query = format!("SELECT count(*) FROM {relation}");
        let read = tokio::time::timeout(
            MIGRATED_BUILTIN_MV_READ_TIMEOUT,
            client.query_one(&query, &[]),
        );
        match read.await {
            Ok(Ok(row)) => {
                let count: i64 = row.get(0);
                if count == 0 {
                    tracing::info!("`{query}` returned 0 rows");
                    return false;
                }
            }
            Ok(Err(err)) => {
                tracing::info!("`{query}` errored: {err}");
                return false;
            }
            Err(_) => {
                tracing::info!(
                    "`{query}` did not return within {MIGRATED_BUILTIN_MV_READ_TIMEOUT:?}"
                );
                return false;
            }
        }
    }
    true
}

/// Boots a leader deployment plus a read-only deployment whose builtins were force-migrated by
/// shard replacement, and reports whether the migrated builtin MVs had become readable by the time
/// the read-only deployment first said `ReadyToPromote`.
///
/// Status and readability are polled in the same loop on purpose. Reading the MVs only *after*
/// observing `ReadyToPromote` proves nothing about ordering: a peek against an unwritten
/// replacement shard blocks, but so does a peek against an MV that is merely late.
#[allow(clippy::disallowed_methods)]
async fn migrated_builtin_mvs_readable_at_ready_to_promote(hydrate_migrated_mvs: bool) -> bool {
    let tmpdir = TempDir::new().unwrap();
    let harness = test_util::TestHarness::default()
        .unsafe_mode()
        .data_directory(tmpdir.path())
        .with_deploy_generation(1)
        // Tick often, and tolerate far less lag than production, so the test finishes quickly and
        // actually exercises the gate. The allowed lag has to stay *below* the stability period: a
        // frozen collection looks caught up for as long as the tolerance lasts, so it must fall
        // out of tolerance before an uninterrupted streak can complete.
        .with_system_parameter_default(
            "0dt_deployment_hydration_check_interval".to_string(),
            "1s".to_string(),
        )
        .with_system_parameter_default(
            "with_0dt_caught_up_check_allowed_lag".to_string(),
            "5s".to_string(),
        )
        .with_system_parameter_default(
            "with_0dt_caught_up_check_stability_period".to_string(),
            "10s".to_string(),
        )
        .with_system_parameter_default(
            "enable_0dt_hydrate_migrated_builtin_mvs".to_string(),
            hydrate_migrated_mvs.to_string(),
        );

    // The leader deployment.
    let server_leader = harness.clone().start().await;
    let client_leader = server_leader.connect().await.unwrap();
    client_leader.simple_query("SELECT 1").await.unwrap();

    // The new deployment, booting read-only. Forcing the `replacement` mechanism gives every
    // builtin storage collection a fresh shard, which is what a release carrying a
    // `MigrationStep::replacement` does for the collections it names.
    let server_new = harness
        .clone()
        .with_deploy_generation(2)
        .with_force_builtin_schema_migration("replacement")
        .start()
        .await;

    let status_url = Url::parse(&format!(
        "http://{}/api/leader/status",
        server_new.internal_http_local_addr()
    ))
    .unwrap();

    // Readability is monotonic, so latching the first `true` can only understate how early the MVs
    // hydrated, never overstate it, and a readable-mid-tick race can't fail the test spuriously.
    // The budget stays inside nextest's 240s kill for this package, so a gate that never opens
    // fails the assertion rather than timing the test out.
    let mvs_readable = Cell::new(false);
    Retry::default()
        .max_duration(Duration::from_secs(120))
        .retry_async(|_state| {
            let status_url = status_url.clone();
            let server_new = &server_new;
            let mvs_readable = &mvs_readable;
            async move {
                if !mvs_readable.get() {
                    mvs_readable.set(migrated_builtin_mvs_readable(server_new).await);
                }

                let res = reqwest::Client::new().get(status_url).send().await.unwrap();
                assert_eq!(res.status(), StatusCode::OK);
                let response = res.text().await.unwrap();
                tracing::info!(
                    mvs_readable = mvs_readable.get(),
                    "leader status of the new deployment: {response}"
                );
                assert_ne!(response, r#"{"status":"IsLeader"}"#);
                if response == r#"{"status":"ReadyToPromote"}"# {
                    Ok(())
                } else {
                    Err(())
                }
            }
        })
        .await
        .expect("new deployment never reported ReadyToPromote");

    // NOTE: we never promote. Cut-over `halt!`s the process, taking the test with it.
    mvs_readable.get()
}

/// Regression test for builtin MVs migrated by shard replacement: they must be hydrated by the
/// time the read-only deployment reports `ReadyToPromote`.
///
/// A replacement migration hands the new deployment a fresh shard that no other environment
/// writes. Leave the MV's dataflow read-only and that shard stays empty, so the MV and everything
/// downstream of it drop out of the 0dt caught-up gate and then all hydrate at once at cut-over.
///
/// Reaching `ReadyToPromote` at all is the other half of the assertion. Write-enabling puts these
/// MVs back *into* the gate, so anything they cannot catch up to now blocks promotion instead of
/// being waved through.
///
/// NOTE: this covers the ordering, not the gate's lag comparison. Forcing `replacement` replaces
/// `mz_cluster_replica_frontiers` too, and the gate reads its "live" frontiers out of that
/// collection, so here it compares this deployment against itself.
#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn test_0dt_migrated_builtin_mv_hydrates_before_promotion() {
    assert!(
        migrated_builtin_mvs_readable_at_ready_to_promote(true).await,
        "migrated builtin MVs were not readable when the new deployment reported ReadyToPromote"
    );
}

/// The break-glass half of [`test_0dt_migrated_builtin_mv_hydrates_before_promotion`]: with
/// `enable_0dt_hydrate_migrated_builtin_mvs` off, the migrated MVs are excluded from the caught-up
/// gate again, so the deployment reports `ReadyToPromote` with them still unhydrated.
///
/// The two tests differ only in the flag, so a change that reaches `ReadyToPromote` without
/// hydrating cannot pass both.
#[mz_ore::test(tokio::test(flavor = "multi_thread"))]
#[cfg_attr(miri, ignore)] // too slow
async fn test_0dt_migrated_builtin_mv_flag_off_promotes_unhydrated() {
    assert!(
        !migrated_builtin_mvs_readable_at_ready_to_promote(false).await,
        "migrated builtin MVs hydrated even with enable_0dt_hydrate_migrated_builtin_mvs off"
    );
}

// Test that websockets observe cancellation.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `epoll_wait` on OS `linux`
#[allow(clippy::disallowed_methods)]
fn test_cancel_ws() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    client.batch_execute("CREATE TABLE t (i INT);").unwrap();

    // Start a thread to perform the cancel while the SUBSCRIBE is running in this thread.
    let handle = thread::spawn(move || {
        // Wait for the subscription to start.
        let conn_id = Retry::default()
            .retry(|_| {
                let conn_id: String = client
                    .query_one(
                        "SELECT s.connection_id::text FROM mz_internal.mz_subscriptions b JOIN mz_internal.mz_sessions s ON s.id = b.session_id",
                        &[],
                    )?
                    .get(0);
                Ok::<_, postgres::Error>(conn_id)
            })
            .unwrap();

        client
            .query_one(&format!("SELECT pg_cancel_backend({conn_id})"), &[])
            .unwrap();
    });

    let (mut ws, _resp) = tungstenite::connect(server.ws_addr()).unwrap();
    test_util::auth_with_ws(&mut ws, BTreeMap::default()).unwrap();
    let json = r#"{"queries":[{"query":"SUBSCRIBE t"}]}"#;
    let json: serde_json::Value = serde_json::from_str(json).unwrap();
    ws.send(Message::Text(json.to_string().into())).unwrap();

    loop {
        let msg = ws.read().unwrap();
        if let Ok(msg) = msg.into_text() {
            if msg.contains("canceling statement") {
                break;
            }
        }
    }
    handle.join().unwrap();
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn smoketest_webhook_source() {
    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.unwrap();

    #[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize, Clone)]
    struct WebhookEvent {
        ts: u128,
        name: String,
        attrs: Vec<String>,
    }

    // Create a webhook source.
    client
        .execute(
            "CREATE CLUSTER webhook_cluster REPLICAS (r1 (SIZE 'scale=1,workers=1'));",
            &[],
        )
        .await
        .expect("failed to create cluster");
    client
        .execute(
            "CREATE SOURCE webhook_json IN CLUSTER webhook_cluster FROM WEBHOOK BODY FORMAT JSON",
            &[],
        )
        .await
        .expect("failed to create source");

    let now = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time went backwards")
            .as_nanos()
    };

    // Generate some events.
    const NUM_EVENTS: i64 = 100;
    let events: BTreeSet<_> = (0..NUM_EVENTS)
        .map(|i| WebhookEvent {
            ts: now(),
            name: format!("event_{i}"),
            attrs: (0..i).map(|j| format!("attr_{j}")).collect(),
        })
        .collect();

    let http_client = reqwest::Client::new();
    let webhook_url = Arc::new(format!(
        "http://{}/api/webhook/materialize/public/webhook_json",
        server.http_local_addr()
    ));
    // Send all of our events to our webhook source.
    let mut handles = Vec::with_capacity(events.len());
    for event in &events {
        let webhook_url = Arc::clone(&webhook_url);
        let event = event.clone();
        let http_client_ = http_client.clone();
        let handle = mz_ore::task::spawn(|| "smoketest_webhook_source_event", async move {
            let resp = http_client_
                .post(&*webhook_url)
                .json(&event)
                .send()
                .await
                .expect("failed to POST event");
            assert!(resp.status().is_success());
        });
        handles.push(handle);
    }
    futures::future::join_all(handles).await;

    let total_requests_metric = server
        .metrics_registry
        .gather()
        .into_iter()
        .find(|metric| metric.name() == "mz_http_requests_total")
        .unwrap();
    let total_requests_metric = &total_requests_metric.get_metric()[0];
    assert_eq!(total_requests_metric.get_counter().value(), 100.0);

    let path_label = &total_requests_metric.get_label()[0];
    assert_eq!(
        path_label.value(),
        "/api/webhook/{:database}/{:schema}/{:id}"
    );

    let status_label = &total_requests_metric.get_label()[2];
    assert_eq!(status_label.value(), "200");

    // Wait for the events to be persisted.
    let (client, result) = mz_ore::retry::Retry::default()
        .max_tries(10)
        .retry_async_with_state(client, |_, client| async move {
            let cnt: i64 = client
                .query_one("SELECT COUNT(*) FROM webhook_json", &[])
                .await
                .expect("failed to get count")
                .get(0);

            if cnt != 100 {
                (client, Err(anyhow::anyhow!("not all rows present")))
            } else {
                (client, Ok(()))
            }
        })
        .await;
    result.expect("failed to read events");

    // Read all of our events back.
    let events_roundtrip: BTreeSet<WebhookEvent> = client
        .query("SELECT * FROM webhook_json", &[])
        .await
        .expect("failed to query source")
        .into_iter()
        .map(|row| serde_json::from_value(row.get("body")).expect("failed to deserialize"))
        .collect();

    similar_asserts::assert_eq!(events, events_roundtrip);
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_invalid_webhook_body() {
    let server = test_util::TestHarness::default().start_blocking();

    let mut client = server.connect(postgres::NoTls).unwrap();
    let http_client = Client::new();

    // Create a cluster we can install webhook sources on.
    client
        .execute(
            "CREATE CLUSTER webhook_cluster REPLICAS (r1 (SIZE 'scale=1,workers=1'));",
            &[],
        )
        .expect("failed to create cluster");

    // Create a webhook source with a body format of text.
    client
        .execute(
            "CREATE SOURCE webhook_text IN CLUSTER webhook_cluster FROM WEBHOOK BODY FORMAT TEXT",
            &[],
        )
        .expect("failed to create source");
    let webhook_url = format!(
        "http://{}/api/webhook/materialize/public/webhook_text",
        server.http_local_addr()
    );

    // Send non-UTF8 text which will fail to get deserialized.
    let non_utf8 = vec![255, 255, 255, 255];
    assert_err!(std::str::from_utf8(&non_utf8));

    let resp = http_client
        .post(webhook_url)
        .body(non_utf8)
        .send()
        .expect("failed to POST event");
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Create a webhook source with a body format of JSON.
    client
        .execute(
            "CREATE SOURCE webhook_json IN CLUSTER webhook_cluster FROM WEBHOOK BODY FORMAT JSON",
            &[],
        )
        .expect("failed to create source");
    let webhook_url = format!(
        "http://{}/api/webhook/materialize/public/webhook_json",
        server.http_local_addr()
    );

    // Send invalid JSON which will fail to get deserialized.
    let resp = http_client
        .post(webhook_url)
        .body("a")
        .send()
        .expect("failed to POST event");
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // Create a webhook source with a body format of bytes.
    client
        .execute(
            "CREATE SOURCE webhook_bytes IN CLUSTER webhook_cluster FROM WEBHOOK BODY FORMAT BYTES",
            &[],
        )
        .expect("failed to create source");
    let webhook_url = format!(
        "http://{}/api/webhook/materialize/public/webhook_bytes",
        server.http_local_addr()
    );

    // No matter what is in the body, we should always succeed.
    let mut data = [0u8; 128];
    rand::rng().fill_bytes(&mut data);
    println!("Random bytes: {data:?}");
    let resp = http_client
        .post(webhook_url)
        .body(data.to_vec())
        .send()
        .expect("failed to POST event");
    assert!(resp.status().is_success());
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_webhook_source_url_follows_http_host_name() {
    let data_dir = TempDir::new().unwrap();
    let harness = test_util::TestHarness::default().data_directory(data_dir.path());

    // The harness passes the address of its HTTP listener as the host name, and
    // every start binds a new port, so a restart changes the host name.
    let assert_url = |server: &test_util::TestServerWithRuntime| {
        let mut client = server.connect(postgres::NoTls).unwrap();
        let url: String = client
            .query_one(
                "SELECT url FROM mz_internal.mz_webhook_sources WHERE name = 'webhook_text'",
                &[],
            )
            .unwrap()
            .get(0);
        let port = server.http_local_addr().port();
        assert_eq!(
            url,
            format!("https://localhost:{port}/api/webhook/materialize/public/webhook_text"),
        );
    };

    {
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        client
            .batch_execute("CREATE SOURCE webhook_text FROM WEBHOOK BODY FORMAT TEXT")
            .unwrap();
        assert_url(&server);
    }

    let server = harness.start_blocking();
    assert_url(&server);
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_webhook_duplicate_headers() {
    let server = test_util::TestHarness::default().start_blocking();

    let mut client = server.connect(postgres::NoTls).unwrap();
    let http_client = Client::new();

    // Create a webhook source that includes headers.
    client
        .execute(
            "CREATE CLUSTER webhook_cluster REPLICAS (r1 (SIZE 'scale=1,workers=1'));",
            &[],
        )
        .expect("failed to create cluster");
    client
        .execute(
            "CREATE SOURCE webhook_text IN CLUSTER webhook_cluster FROM WEBHOOK BODY FORMAT TEXT INCLUDE HEADERS",
            &[],
        )
        .expect("failed to create source");
    let webhook_url = format!(
        "http://{}/api/webhook/materialize/public/webhook_text",
        server.http_local_addr()
    );

    // Send a request with duplicate headers.
    let resp = http_client
        .post(webhook_url)
        .body("test")
        .header("dupe", "first")
        .header("DUPE", "second")
        .header("dUpE", "third")
        .header("dUpE", "final")
        .send()
        .expect("failed to POST event");
    assert_eq!(resp.status().as_u16(), 401);
}

// Test that websockets observe cancellation and leave the transaction in an idle state.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `epoll_wait` on OS `linux`
#[allow(clippy::disallowed_methods)]
fn test_github_20262() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    client.batch_execute("CREATE TABLE t (i INT);").unwrap();

    let mut cancel = || {
        // Wait for the subscription to start.
        let conn_id = Retry::default()
            .retry(|_| {
                let conn_id: String = client
                    .query_one(
                        "SELECT s.connection_id::text FROM mz_internal.mz_subscriptions b JOIN mz_internal.mz_sessions s ON s.id = b.session_id",
                        &[],
                    )?
                    .get(0);
                Ok::<_, postgres::Error>(conn_id)
            })
            .unwrap();
        client
            .query_one(&format!("SELECT pg_cancel_backend({conn_id})"), &[])
            .unwrap();
    };

    let subscribe: serde_json::Value =
        serde_json::from_str(r#"{"queries":[{"query":"SUBSCRIBE t"}]}"#).unwrap();
    let subscribe = subscribe.to_string();
    let commit: serde_json::Value =
        serde_json::from_str(r#"{"queries":[{"query":"COMMIT"}]}"#).unwrap();
    let commit = commit.to_string();
    let select: serde_json::Value =
        serde_json::from_str(r#"{"queries":[{"query":"SELECT 1"}]}"#).unwrap();
    let select = select.to_string();

    let (mut ws, _resp) = tungstenite::connect(server.ws_addr()).unwrap();
    test_util::auth_with_ws(&mut ws, BTreeMap::default()).unwrap();
    ws.send(Message::Text(subscribe.into())).unwrap();
    cancel();
    ws.send(Message::Text(commit.into())).unwrap();
    ws.send(Message::Text(select.into())).unwrap();

    let mut expect = VecDeque::from([
        r#"{"type":"CommandStarting","payload":{"has_rows":true,"is_streaming":true}}"#.to_string(),
        r#"{"type":"Rows","payload":{"columns":[{"name":"mz_timestamp","type_oid":1700,"type_len":-1,"type_mod":2555908},{"name":"mz_diff","type_oid":20,"type_len":8,"type_mod":-1},{"name":"i","type_oid":23,"type_len":4,"type_mod":-1}]}}"#.to_string(),
        r#"{"type":"Error","payload":{"message":"canceling statement due to user request","code":"57014"}}"#.to_string(),
        r#"{"type":"ReadyForQuery","payload":"I"}"#.to_string(),
        r#"{"type":"Notice","payload":{"message":"there is no transaction in progress","code":"25P01","severity":"warning"}}"#.to_string(),
        r#"{"type":"CommandStarting","payload":{"has_rows":false,"is_streaming":false}}"#.to_string(),
        r#"{"type":"CommandComplete","payload":"COMMIT"}"#.to_string(),
        r#"{"type":"ReadyForQuery","payload":"I"}"#.to_string(),
        r#"{"type":"CommandStarting","payload":{"has_rows":true,"is_streaming":false}}"#.to_string(),
        format!(r#"{{"type":"Rows","payload":{{"columns":[{{"name":"{UNKNOWN_COLUMN_NAME}","type_oid":23,"type_len":4,"type_mod":-1}}]}}}}"#),
        r#"{"type":"Row","payload":["1"]}"#.to_string(),
        r#"{"type":"CommandComplete","payload":"SELECT 1"}"#.to_string(),
        r#"{"type":"ReadyForQuery","payload":"I"}"#.to_string(),
    ]);
    while !expect.is_empty() {
        if let Message::Text(text) = ws.read().unwrap() {
            let next = expect.pop_front().unwrap();
            assert_eq!(text, next);
        }
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
async fn test_http_metrics() {
    let server = test_util::TestHarness::default().start().await;

    let http_url = Url::parse(&format!("http://{}/api/sql", server.http_local_addr(),)).unwrap();

    // Handled query (successful)
    let json = r#"{ "query": "SHOW application_name;" }"#;
    let json: serde_json::Value = serde_json::from_str(json).unwrap();
    let response = reqwest::Client::new()
        .post(http_url.clone())
        .json(&json)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());

    // Handled query (error)
    let json = r#"{ "query": "invalid sql 123;" }"#;
    let json: serde_json::Value = serde_json::from_str(json).unwrap();
    let response = reqwest::Client::new()
        .post(http_url.clone())
        .json(&json)
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = response.json().await.unwrap();
    let is_error = body
        .get("results")
        .unwrap()
        .get(0)
        .unwrap()
        .get("error")
        .is_some();
    assert!(is_error);

    // Invalid request
    let json = r#"{ "q": "invalid sql 123;" }"#;
    let json: serde_json::Value = serde_json::from_str(json).unwrap();
    let response = reqwest::Client::new()
        .post(http_url)
        .json(&json)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_client_error());

    let metrics = server.metrics_registry.gather();
    let http_metrics: Vec<_> = metrics
        .into_iter()
        .filter(|metric| metric.name().starts_with("mz_http"))
        .collect();

    // Make sure the duration metric exists.
    let duration_count = http_metrics
        .iter()
        .filter(|metric| metric.name() == "mz_http_request_duration_seconds")
        .count();
    assert_eq!(duration_count, 1);
    // Make sure the active count metric exists.
    let active_count = http_metrics
        .iter()
        .filter(|metric| metric.name() == "mz_http_requests_active")
        .count();
    assert_eq!(active_count, 1);

    // Make sure our metrics capture the one successful query and the one failure.
    let mut request_metrics: Vec<_> = http_metrics
        .into_iter()
        .filter(|metric| metric.name() == "mz_http_requests_total")
        .collect();
    assert_eq!(request_metrics.len(), 1);

    let request_metric = request_metrics.pop().unwrap();
    let success_metric = &request_metric.get_metric()[0];
    assert_eq!(success_metric.get_counter().value(), 2.0);
    assert_eq!(success_metric.get_label()[0].value(), "/api/sql");
    assert_eq!(success_metric.get_label()[2].value(), "200");

    let failure_metric = &request_metric.get_metric()[1];
    assert_eq!(failure_metric.get_counter().value(), 1.0);
    assert_eq!(failure_metric.get_label()[0].value(), "/api/sql");
    assert_eq!(failure_metric.get_label()[2].value(), "422");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
async fn test_session_end_does_not_force_group_commit() {
    const SESSIONS: u64 = 100;
    let server = test_util::TestHarness::default().start().await;
    let watcher = server.connect().await.unwrap();
    let live_sessions = || async {
        watcher
            .query_one("SELECT count(*) FROM mz_internal.mz_sessions", &[])
            .await
            .unwrap()
            .get::<_, i64>(0)
    };
    let group_commits = || {
        server
            .metrics_registry
            .gather()
            .into_iter()
            .find(|m| m.name() == "mz_append_table_duration_seconds")
            .map_or(0, |m| m.get_metric()[0].get_histogram().get_sample_count())
    };

    let sessions_before = live_sessions().await;
    let commits_before = group_commits();
    let start = Instant::now();
    for _ in 0..SESSIONS {
        let client = server.connect().await.unwrap();
        client.query_one("SELECT 1", &[]).await.unwrap();
    }
    Retry::default()
        .max_duration(Duration::from_secs(30))
        .retry_async(|_| async {
            match live_sessions().await {
                n if n == sessions_before => Ok(()),
                n => Err(n),
            }
        })
        .await
        .expect("closed sessions should leave mz_sessions");
    let elapsed = start.elapsed();
    let commits = group_commits() - commits_before;

    // Tables still advance about once a second, so allow those commits plus slack.
    let allowed = elapsed.as_secs() + 5;
    assert!(
        commits <= allowed,
        "{SESSIONS} sessions ending caused {commits} group commits in {elapsed:?}, allowed {allowed}",
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
async fn test_statement_metrics() {
    let server = test_util::TestHarness::default().start().await;

    let client = server.connect().application_name("dbt").await.unwrap();
    let _ = client.query_one("SELECT 1", &[]).await.unwrap();

    let metrics = server.metrics_registry.gather();
    let metric = metrics
        .into_iter()
        .find(|m| m.name() == "mz_time_to_first_row_seconds")
        .expect("mz_time_to_first_row_seconds metric should exist");

    // Find the series produced by our query.
    let series = metric
        .get_metric()
        .iter()
        .find(|m| {
            m.get_label()
                .iter()
                .any(|l| l.name() == "application_name" && l.value() == "dbt")
        })
        .expect("a `mz_time_to_first_row_seconds` series for application_name=dbt should exist");

    // Validate the labels are correct
    let mut labels: Vec<(&str, &str)> = series
        .get_label()
        .iter()
        .map(|l| (l.name(), l.value()))
        .collect();

    labels.sort();

    assert_eq!(
        labels,
        vec![
            ("application_name", "dbt"),
            ("instance_id", "none"),
            ("isolation_level", "strict serializable"),
            ("strategy", "constant"),
        ],
    );

    // An HTTP or WebSocket result that needs no cluster gets the same strategy. The metric's
    // `application_name` label holds only recognized names, so this uses the SQL Shell's.
    let mut http_url = Url::parse(&format!("http://{}/api/sql", server.http_local_addr())).unwrap();
    http_url
        .query_pairs_mut()
        .append_pair("options", r#"{"application_name":"web_console_shell"}"#);
    let response = reqwest::Client::new()
        .post(http_url)
        .json(&serde_json::json!({"query": "SELECT 1"}))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    let strategy = server
        .metrics_registry
        .gather()
        .into_iter()
        .find(|m| m.name() == "mz_time_to_first_row_seconds")
        .expect("mz_time_to_first_row_seconds metric should exist")
        .get_metric()
        .iter()
        .find(|m| {
            m.get_label()
                .iter()
                .any(|l| l.name() == "application_name" && l.value() == "web_console_shell")
        })
        .and_then(|m| {
            m.get_label()
                .iter()
                .find(|l| l.name() == "strategy")
                .map(|l| l.value().to_string())
        });
    assert_eq!(strategy.as_deref(), Some("constant"));

    // Each SELECT or SUBSCRIBE with an AS OF clause counts once per execution. A cursor's SUBSCRIBE
    // counts when FETCH runs it, not at DECLARE.
    let as_of_queries = |kind, statement, application_name| {
        test_util::get_counter_value(
            &server.metrics_registry,
            "mz_as_of_queries_total",
            &[
                ("session_type", "user"),
                ("kind", kind),
                ("statement", statement),
                ("application_name", application_name),
            ],
        )
    };

    // The harness's default application name reports as `unrecognized`.
    let client = server.connect().await.unwrap();
    client
        .batch_execute("CREATE TABLE t (a int)")
        .await
        .unwrap();
    client.batch_execute("SELECT * FROM t").await.unwrap();
    client
        .batch_execute("SELECT * FROM t AS OF AT LEAST 0")
        .await
        .unwrap();
    client.batch_execute("SELECT 1 AS OF 0").await.unwrap();
    assert_eq!(as_of_queries("at_least", "select", "unrecognized"), 1);
    assert_eq!(as_of_queries("at", "select", "unrecognized"), 1);

    client.batch_execute("BEGIN").await.unwrap();
    client
        .batch_execute("DECLARE c CURSOR FOR SUBSCRIBE t AS OF AT LEAST 0")
        .await
        .unwrap();
    assert_eq!(as_of_queries("at_least", "subscribe", "unrecognized"), 0);
    client
        .batch_execute("FETCH ALL c WITH (timeout = '0s')")
        .await
        .unwrap();
    assert_eq!(as_of_queries("at_least", "subscribe", "unrecognized"), 1);
    client.batch_execute("COMMIT").await.unwrap();

    for application_name in ["web_console", "web_console_shell"] {
        let client = server
            .connect()
            .application_name(application_name)
            .await
            .unwrap();
        client
            .batch_execute("SELECT * FROM t AS OF AT LEAST 0")
            .await
            .unwrap();
        assert_eq!(as_of_queries("at_least", "select", application_name), 1);
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn webhook_concurrent_actions() {
    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.unwrap();

    #[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
    struct WebhookEvent {
        ts: u128,
        name: String,
        thread: usize,
    }

    // Create a webhook source.
    let src_name = "webhook_json";
    client
        .execute(
            "CREATE CLUSTER webhook_cluster_concurrent REPLICAS (r1 (SIZE 'scale=1,workers=1'));",
            &[],
        )
        .await
        .expect("failed to create cluster");
    client
        .execute(
            &format!("CREATE SOURCE {src_name} IN CLUSTER webhook_cluster_concurrent FROM WEBHOOK BODY FORMAT JSON"),
            &[],
        )
        .await
        .expect("failed to create source");

    fn now() -> u128 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time went backwards")
            .as_nanos()
    }

    // Flag that lets us shutdown our threads.
    let keep_sending = Arc::new(AtomicBool::new(true));
    // Track how many requests were resolved before we dropped the collection.
    let num_requests_before_drop = Arc::new(AtomicUsize::new(0));

    // Spin up tasks that will contiously push data to the webhook.
    let keep_sending_ = Arc::clone(&keep_sending);
    let num_requests_before_drop_ = Arc::clone(&num_requests_before_drop);
    let addr = server.http_local_addr();

    let poster = mz_ore::task::spawn(|| "webhook_concurrent_actions-poster", async move {
        let mut i = 0;

        let http_client = reqwest::Client::new();
        let mut tasks = Vec::with_capacity(500);

        // Keep sending events until we're told to stop.
        while keep_sending_.load(std::sync::atomic::Ordering::Relaxed) {
            let webhook_url = format!(
                "http://{}/api/webhook/materialize/public/webhook_json",
                addr,
            );

            let http_client_ = http_client.clone();
            let num_requests_before_drop__ = Arc::clone(&num_requests_before_drop_);
            let handle =
                mz_ore::task::spawn(|| "webhook_concurrent_actions-appender", async move {
                    // Create an event.
                    let event = WebhookEvent {
                        ts: now(),
                        name: format!("event_{i}"),
                        thread: 1,
                    };

                    // Send all of our events to our webhook source.
                    let resp = http_client_
                        .post(&webhook_url)
                        .json(&event)
                        .send()
                        .await
                        .expect("failed to POST event");
                    num_requests_before_drop__.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                    resp
                });
            tasks.push(handle);
            i += 1;

            // Wait before sending another request.
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Wait on all of the tasks to finish, then return the results.
        futures::future::join_all(tasks).await
    });

    // Let the posting threads run for a bit.
    tokio::time::sleep(Duration::from_secs(5)).await;

    // We should see at least this many successes.
    let num_requests_before_drop =
        num_requests_before_drop.load(std::sync::atomic::Ordering::Relaxed);
    // Drop the source
    client
        .execute(&format!("DROP SOURCE {src_name};"), &[])
        .await
        .expect("failed to drop source");

    // Keep sending for a bit.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    // Stop the threads.
    keep_sending.store(false, std::sync::atomic::Ordering::Relaxed);
    let results = poster.await;

    // Inspect the results.
    let mut results = results.into_iter().collect::<Vec<_>>().into_iter();

    for _ in 0..num_requests_before_drop {
        let response = results.next().expect("element");
        let status = response.status();

        // We expect the following response codes:
        //
        // 1. 200 - Successfully append data.
        // 2. 429 - Rate limited.
        // 3. 404 - Collection not found. Due to the artificial latency we add to appending, we
        //    could send a request, it gets queued, we drop the source, pull all requests from the
        //    queue, find our source is missing. This should cause a 404 Not Found, not a 500.
        //
        assert!(
            status.is_success()
                || status == StatusCode::TOO_MANY_REQUESTS
                || status == StatusCode::NOT_FOUND,
            "response: {response:?}"
        )
    }
    // We should have seen at least 100 requests before dropping the source.
    assert!(num_requests_before_drop > 100);

    // Make sure the source got dropped.
    //
    // Note: this doubles as a check to make sure nothing internally panicked.
    let sources: Vec<String> = client
        .query("SELECT name FROM mz_sources", &[])
        .await
        .expect("success")
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert!(!sources.iter().any(|name| name == src_name));

    // Best effort cleanup.
    let _ = client
        .execute("DROP CLUSTER webhook_cluster_concurrent CASCADE", &[])
        .await;
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn webhook_concurrency_limit() {
    let concurrency_limit = 15;
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    // Note: we need enable_unstable_dependencies to use mz_sleep.
    server.enable_feature_flags(&[
        "unsafe_enable_unstable_dependencies",
        "unsafe_enable_unsafe_functions",
    ]);

    // Reduce the webhook concurrency limit;
    let mut mz_client = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();
    mz_client
        .batch_execute(&format!(
            "ALTER SYSTEM SET webhook_concurrent_request_limit = {concurrency_limit}"
        ))
        .unwrap();

    let mut client = server.connect(postgres::NoTls).unwrap();

    // Create a webhook source.
    client
        .execute(
            "CREATE CLUSTER webhook_cluster REPLICAS (r1 (SIZE 'scale=1,workers=1'));",
            &[],
        )
        .expect("failed to create cluster");
    client
        .execute(
            "CREATE SOURCE webhook_text IN CLUSTER webhook_cluster FROM WEBHOOK \
             BODY FORMAT TEXT \
             CHECK ( WITH(BODY) mz_unsafe.mz_sleep(length(body) * 5) IS NULL )",
            &[],
        )
        .expect("failed to create source");

    let http_client = reqwest::Client::new();
    let webhook_url = format!(
        "http://{}/api/webhook/materialize/public/webhook_text",
        server.http_local_addr().clone(),
    );
    let mut handles = Vec::with_capacity(concurrency_limit + 5);

    for _ in 0..concurrency_limit + 5 {
        let http_client_ = http_client.clone();
        let webhook_url_ = webhook_url.clone();

        let handle = server.runtime().spawn_named(
            || "webhook-concurrency-limit-test".to_string(),
            async move {
                let resp = http_client_
                    .post(webhook_url_)
                    .body("a")
                    .send()
                    .await
                    .expect("response to succeed");
                resp.status()
            },
        );
        handles.push(handle);
    }
    let results = server
        .runtime()
        .block_on(futures::future::join_all(handles));

    let successes = results
        .iter()
        .filter(|status_code| status_code.is_success())
        .count();
    // Note: if this status code changes, we need to update our docs.
    let rate_limited = results
        .iter()
        .filter(|status_code| **status_code == StatusCode::TOO_MANY_REQUESTS)
        .count();

    // We expect at least the number of requests we allow concurrently to succeed.
    assert!(successes >= concurrency_limit);
    // We send 5 more requests than our limit, but we assert only at least 3 get
    // rate limited to reduce test flakiness.
    assert!(rate_limited >= 3);
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn webhook_too_large_request() {
    let metrics_registry = MetricsRegistry::new();
    let server = test_util::TestHarness::default()
        .with_metrics_registry(metrics_registry.clone())
        .start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    // Create a webhook source.
    client
        .execute(
            "CREATE CLUSTER webhook_cluster REPLICAS (r1 (SIZE 'scale=1,workers=1'));",
            &[],
        )
        .expect("failed to create cluster");
    client
        .execute(
            "CREATE SOURCE webhook_bytes IN CLUSTER webhook_cluster FROM WEBHOOK BODY FORMAT BYTES",
            &[],
        )
        .expect("failed to create source");

    let http_client = Client::new();
    let webhook_url = format!(
        "http://{}/api/webhook/materialize/public/webhook_bytes",
        server.http_local_addr(),
    );

    // Send an event with a body larger that is exactly our max size.
    let five_mib = usize::cast_from(bytesize::mib(5u64));
    let body = vec![42u8; five_mib];
    let resp = http_client
        .post(&webhook_url)
        .body(body)
        .send()
        .expect("failed to POST event");
    assert!(resp.status().is_success());

    // Send an event that is one larger than our max size.
    let body = vec![42u8; five_mib + 1];
    let resp = http_client
        .post(&webhook_url)
        .body(body)
        .send()
        .expect("failed to POST event");

    // Note: If this changes then we need to update our docs.
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // Ensure we logged a prometheus metric that we responded with a 413.
    let metrics: Vec<_> = metrics_registry.gather().into_iter().collect();
    let payload_too_large = metrics
        .iter()
        .find(|metric_family| metric_family.name() == "mz_http_requests_total")
        .unwrap()
        .get_metric()
        .iter()
        .find(|metric| {
            metric
                .get_label()
                .iter()
                .find(|label_pair| label_pair.value() == "413")
                .is_some()
        })
        .unwrap()
        .get_counter()
        .value();
    assert_eq!(payload_too_large, 1.0);
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn webhook_max_request_size() {
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    let mut mz_client = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();

    let mut client = server.connect(postgres::NoTls).unwrap();

    client
        .execute(
            "CREATE CLUSTER webhook_cluster (SIZE 'scale=1,workers=1');",
            &[],
        )
        .expect("failed to create cluster");
    client
        .execute(
            "CREATE SOURCE webhook_bytes IN CLUSTER webhook_cluster \
             FROM WEBHOOK BODY FORMAT BYTES",
            &[],
        )
        .expect("failed to create source");

    let http_client = reqwest::Client::new();
    let webhook_url = format!(
        "http://{}/api/webhook/materialize/public/webhook_bytes",
        server.http_local_addr(),
    );

    // Helper: POST a body of `len` bytes, return the HTTP status.
    let post = |len: usize| {
        let body = vec![b'a'; len];
        server.runtime().block_on(async {
            http_client
                .post(&webhook_url)
                .body(body)
                .send()
                .await
                .expect("request failed")
                .status()
        })
    };

    const DEFAULT_LIMIT: usize = 5 * 1024 * 1024;
    assert_eq!(post(DEFAULT_LIMIT + 1).as_u16(), 413);

    // Raise the limit to 10 MiB and confirm the same body is now accepted.
    mz_client
        .batch_execute("ALTER SYSTEM SET webhook_max_request_size_bytes = 10485760")
        .unwrap();
    // The dyncfg propagates to the shared persist ConfigSet asynchronously,
    // so retry briefly until the new limit takes effect.
    Retry::default()
        .max_duration(std::time::Duration::from_secs(30))
        .retry(|_| {
            if post(DEFAULT_LIMIT + 1).is_success() {
                Ok(())
            } else {
                Err(())
            }
        })
        .expect("body over the default accepted after raising the limit to 10 MiB");

    // Lower the limit below the default and confirm enforcement is live: a
    // body that would have been accepted at the default is now rejected.
    mz_client
        .batch_execute("ALTER SYSTEM SET webhook_max_request_size_bytes = 1024")
        .unwrap();
    Retry::default()
        .max_duration(std::time::Duration::from_secs(30))
        .retry(|_| {
            if post(1024 + 1).as_u16() == 413 {
                Ok(())
            } else {
                Err(())
            }
        })
        .expect("body over 1 KiB rejected after lowering the limit to 1 KiB");
}

/// A `CHECK` expression that allocates a multiple of the request body must be refused rather than
/// allowed to hold the memory (SQL-431).
///
/// `environmentd` evaluates one `CHECK` per in-flight request, so before the budget existed 150
/// concurrent 5 MB posts to a source checking `length(repeat(body, 20)) >= 0` took the process from
/// 355 MiB to 8.7 GiB, growing with the number of clients. Every request returned 200. Nothing
/// refused the work, so the memory was just held.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn webhook_validation_memory_budget() {
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    let mut mz_client = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();

    let mut client = server.connect(postgres::NoTls).unwrap();

    client
        .execute(
            "CREATE CLUSTER webhook_cluster (SIZE 'scale=1,workers=1');",
            &[],
        )
        .expect("failed to create cluster");
    client
        .execute(
            "CREATE SOURCE webhook_amplify IN CLUSTER webhook_cluster \
             FROM WEBHOOK BODY FORMAT TEXT \
             CHECK (WITH (BODY) length(repeat(body, 20)) >= 0)",
            &[],
        )
        .expect("failed to create source");

    let http_client = reqwest::Client::new();
    let webhook_url = format!(
        "http://{}/api/webhook/materialize/public/webhook_amplify",
        server.http_local_addr(),
    );

    let post = |len: usize| {
        let body = vec![b'a'; len];
        server.runtime().block_on(async {
            http_client
                .post(&webhook_url)
                .body(body)
                .send()
                .await
                .expect("request failed")
                .status()
        })
    };

    // The default budget is 20 MiB. A 2 MiB body amplifies to 40 MiB, so the `CHECK` is refused
    // with 400 rather than allocating. Note that nothing else rejects this: 40 MiB is comfortably
    // under the 100 MiB per-call ceiling that applies in a cluster, and 2 MiB is under the 5 MiB
    // request-size limit.
    assert_eq!(post(2 * 1024 * 1024).as_u16(), 400);

    // A body whose amplified size fits the budget still succeeds through the same source, so the
    // rejection above is the budget and not the `CHECK` or the source being broken.
    assert!(post(512 * 1024).is_success());

    // Raising the budget above the amplified size accepts the body that was just rejected. This is
    // what pins the test to the budget: with enforcement removed the 2 MiB case would already have
    // succeeded and the first assertion would fail.
    mz_client
        .batch_execute("ALTER SYSTEM SET webhook_validation_memory_budget_bytes = 67108864")
        .unwrap();
    // The dyncfg propagates to the shared persist ConfigSet asynchronously, so retry briefly.
    Retry::default()
        .max_duration(std::time::Duration::from_secs(30))
        .retry(|_| {
            if post(2 * 1024 * 1024).is_success() {
                Ok(())
            } else {
                Err(())
            }
        })
        .expect("2 MiB body accepted after raising the budget to 64 MiB");

    // And lowering it below what the smaller body needs rejects that too, confirming the knob is
    // live in both directions rather than the first result being a fixed threshold.
    mz_client
        .batch_execute("ALTER SYSTEM SET webhook_validation_memory_budget_bytes = 1024")
        .unwrap();
    Retry::default()
        .max_duration(std::time::Duration::from_secs(30))
        .retry(|_| {
            if post(512 * 1024).as_u16() == 400 {
                Ok(())
            } else {
                Err(())
            }
        })
        .expect("512 KiB body rejected after lowering the budget to 1 KiB");
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_webhook_url_notice() {
    let server = test_util::TestHarness::default().start_blocking();
    let (tx, mut rx) = futures::channel::mpsc::unbounded();

    let mut client = server
        .pg_config()
        .notice_callback(move |notice| tx.unbounded_send(notice).expect("send notice"))
        .connect(postgres::NoTls)
        .unwrap();
    let http_client = Client::new();

    // Create a webhook source that includes headers.
    client
        .execute(
            "CREATE CLUSTER webhook_cluster REPLICAS (r1 (SIZE 'scale=1,workers=1'));",
            &[],
        )
        .expect("failed to create cluster");
    client
        .execute(
            "CREATE SOURCE \"webhook-source(with odd/name\" IN CLUSTER webhook_cluster FROM WEBHOOK BODY FORMAT TEXT INCLUDE HEADERS",
            &[],
        )
        .expect("failed to create source");

    let url_notice = rx.try_recv().expect("contains notice");
    // We should only get the one notice.
    assert_err!(rx.try_recv());

    // Print the notice to stderr for future debug-ability.
    eprintln!("notice: {}", url_notice.message());
    let url_in_quotes = url_notice
        .message()
        .strip_prefix("URL to POST data is ")
        .expect("got wrong message");
    // Remove the single quotes.
    let https_url = url_in_quotes.replace('\'', "");
    // Our local test server does not have the certs for https.
    let http_url = https_url.replace("https", "http");

    // Send a request with duplicate headers.
    let resp = http_client
        .post(http_url)
        .body("request_foo")
        .send()
        .expect("failed to POST event");
    assert_eq!(resp.status().as_u16(), 200);

    // Wait for the source to process our request.
    std::thread::sleep(std::time::Duration::from_secs(3));

    let row = client
        .query_one("SELECT body FROM \"webhook-source(with odd/name\"", &[])
        .expect("success");
    let body: String = row.get("body");
    assert_eq!(body, "request_foo");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn webhook_concurrent_swap() {
    let server = test_util::TestHarness::default().start().await;
    let mut client = server.connect().await.unwrap();

    // Create our webhook sources.
    let webhook_cluster = "webhook_cluster_concurrent_swap";
    client
        .execute(
            &format!("CREATE CLUSTER {webhook_cluster} REPLICAS (r1 (SIZE 'scale=1,workers=1'));"),
            &[],
        )
        .await
        .expect("failed to create cluster");

    let src_foo = "webhook_foo";
    client
        .execute(
            &format!(
                "CREATE SOURCE {src_foo} IN CLUSTER {webhook_cluster} FROM WEBHOOK BODY FORMAT TEXT"
            ),
            &[],
        )
        .await
        .expect("failed to create source");
    let src_bar = "webhook_bar";
    client
        .execute(
            &format!(
                "CREATE SOURCE {src_bar} IN CLUSTER {webhook_cluster} FROM WEBHOOK BODY FORMAT TEXT"
            ),
            &[],
        )
        .await
        .expect("failed to create source");

    // Spin up tasks that will contiously push data to both webhooks.
    let addr = server.http_local_addr();
    let http_client = reqwest::Client::new();
    let keep_sending = Arc::new(AtomicBool::new(true));

    let create_poster = |name: &'static str,
                         client: reqwest::Client,
                         addr,
                         keep_sending: Arc<AtomicBool>,
                         count: Arc<AtomicUsize>| {
        let url = format!("http://{addr}/api/webhook/materialize/public/{name}");
        mz_ore::task::spawn(|| format!("POST-{name}"), async move {
            let mut tasks = Vec::new();

            while keep_sending.load(std::sync::atomic::Ordering::Relaxed) {
                let http_client = client.clone();
                let webhook_url = url.clone();
                let handle =
                    mz_ore::task::spawn(|| "webhook_concurrent_actions-appender", async move {
                        // Send all of our events to our webhook source.
                        http_client
                            .post(&webhook_url)
                            .body(name)
                            .send()
                            .await
                            .expect("failed to POST event");
                    });
                tasks.push(handle);
                count.fetch_add(1, Ordering::SeqCst);

                // Wait before sending another request.
                tokio::time::sleep(Duration::from_millis(100)).await;
            }

            // Wait for all of the inner sends to finish.
            futures::future::join_all(tasks).await;
        })
    };

    // Spawn tasks that will continuously POST events to our webhook sources.
    let foo_count = Arc::new(AtomicUsize::new(0));
    let foo_poster = create_poster(
        src_foo,
        http_client.clone(),
        addr.clone(),
        Arc::clone(&keep_sending),
        Arc::clone(&foo_count),
    );
    let bar_count = Arc::new(AtomicUsize::new(0));
    let bar_poster = create_poster(
        src_bar,
        http_client.clone(),
        addr.clone(),
        Arc::clone(&keep_sending),
        Arc::clone(&bar_count),
    );

    // Let the posting tasks run for a bit.
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Swap the two sources.
    let txn = client
        .transaction()
        .await
        .expect("failed to start a transaction");

    txn.execute(&format!("ALTER SOURCE {src_foo} RENAME TO temp"), &[])
        .await
        .expect("failed to rename foo");
    txn.execute(&format!("ALTER SOURCE {src_bar} RENAME TO {src_foo}"), &[])
        .await
        .expect("failed to swap bar");
    txn.execute(&format!("ALTER SOURCE temp RENAME TO {src_bar}"), &[])
        .await
        .expect("failed to swap foo");

    txn.commit().await.expect("transaction failed");

    // Now that we've swapped the source, this is the maximum number of original events we should
    // see in each source.
    let max_foo = foo_count.load(Ordering::SeqCst);
    let max_bar = bar_count.load(Ordering::SeqCst);

    // Let the posting tasks run for a bit longer.
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Stop the tasks.
    keep_sending.store(false, Ordering::SeqCst);
    let _ = foo_poster.await;
    let _ = bar_poster.await;

    let foo_row = client
        .query_one(
            &format!("SELECT COUNT(*) FROM {src_bar} WHERE body = '{src_foo}'"),
            &[],
        )
        .await
        .expect("failed to count foos");
    let foo_count: usize = foo_row.get::<_, i64>(0).try_into().expect("invalid count");

    let bar_row = client
        .query_one(
            &format!("SELECT COUNT(*) FROM {src_foo} WHERE body = '{src_bar}'"),
            &[],
        )
        .await
        .expect("failed to count foos");
    let bar_count: usize = bar_row.get::<_, i64>(0).try_into().expect("invalid count");

    assert!(foo_count <= max_foo);
    assert!(bar_count <= max_bar);

    let appender_count = server
        .metrics_registry
        .gather()
        .into_iter()
        .find(|m| m.name() == "mz_webhook_get_appender_count")
        .unwrap()
        .take_metric()[0]
        .get_counter()
        .value();

    // We should only get a webhook appender from the Coordinator 4 times, once for each source
    // when we start posting, and then once again for each source after they are renamed.
    assert_eq!(appender_count, 4.0);

    // Best effort cleanup.
    let _ = client
        .execute(&format!("DROP CLUSTER {webhook_cluster} CASCADE"), &[])
        .await;
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn copy_from() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    client
        .execute("CREATE TABLE copy_from_test ( x text )", &[])
        .expect("success");

    let mut writer = client
        .copy_in("COPY copy_from_test FROM STDIN (FORMAT TEXT)")
        .expect("success");
    writer
        .write_all(b"hello\nworld\n")
        .expect("write all to succeed");
    writer.finish().expect("success");

    let rows = client
        .query("SELECT * FROM copy_from_test", &[])
        .expect("success");
    assert_eq!(rows.len(), 2);
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn copy_from_csv_batch_end_at_cr() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    client.execute("CREATE TABLE t (a text)", &[]).unwrap();

    // Pgwire ends a batch after 2^20 blank lines. The CR of that line is the
    // last byte of a message in the first run (1 + 275 * 3813 lines), and inside
    // one large message in the second. A batch that ended at the CR would leave
    // the LF to the next batch, where it is a blank line and one more row.
    for (lines, messages) in [(3813, 400), (1_638_400, 1)] {
        let message = format!("\n{}\r", "\r\n".repeat(lines - 1));
        let mut writer = client.copy_in("COPY t FROM STDIN (FORMAT CSV)").unwrap();
        for _ in 0..messages {
            // The writer sends a write of over 4 KiB as one message.
            writer.write_all(message.as_bytes()).unwrap();
        }
        writer.write_all(b"\n").unwrap();
        let rows = usize::cast_from(writer.finish().unwrap());
        assert_eq!(rows, 1 + messages * lines);
    }
}

// Test that a cluster dropped mid transaction results in an error.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn concurrent_cluster_drop() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut txn_client = server.connect(postgres::NoTls).unwrap();
    let mut drop_client = server.connect(postgres::NoTls).unwrap();

    txn_client
        .execute(
            "CREATE CLUSTER c REPLICAS (r1 (SIZE 'scale=1,workers=1'));",
            &[],
        )
        .expect("failed to create cluster");
    txn_client
        .execute("CREATE TABLE t (a INT);", &[])
        .expect("failed to create cluster");

    txn_client
        .execute("SET CLUSTER TO c", &[])
        .expect("success");
    txn_client.execute("BEGIN", &[]).expect("success");
    let _ = txn_client.query("SELECT * FROM t", &[]).expect("success");

    drop_client.execute("DROP CLUSTER c", &[]).expect("success");

    let err = txn_client
        .execute("SELECT * FROM t", &[])
        .expect_err("error");

    assert_eq!(
        err.as_db_error().unwrap().message(),
        "the transaction's active cluster has been dropped"
    );
}

// Test connection ID properties.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_connection_id() {
    let harness = test_util::TestHarness::default();
    let envid = harness.environment_id.organization_id().as_u128();
    let server = harness.start().await;
    let client = server.connect().await.unwrap();

    let pid: i32 = client
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(pid > 0);
    let envid_lower = u32::try_from(envid & 0xFFF).unwrap();
    let pid = u32::from_le_bytes(pid.to_le_bytes());
    let pid_envid = pid >> 19;
    assert_eq!(envid_lower, pid_envid);
}

// Test connection ID properties.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_github_25388() {
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start()
        .await;
    server
        .enable_feature_flags(&["unsafe_enable_unsafe_functions"])
        .await;

    let client1 = server.connect().await.unwrap();

    client1
        .batch_execute("CREATE TABLE t (a int)")
        .await
        .unwrap();

    // May be flakey/racey due to various sleeps.
    Retry::default()
        .retry_async(|_| async {
            client1
                .batch_execute("DROP INDEX IF EXISTS idx")
                .await
                .unwrap();
            client1
                .batch_execute("CREATE INDEX idx ON t(a)")
                .await
                .unwrap();

            let client2 = server.connect().await.unwrap();
            mz_ore::task::spawn(|| "test", async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                client2.batch_execute("DROP INDEX idx").await.unwrap();
            });

            match client1
                .query("SUBSCRIBE (SELECT *, mz_unsafe.mz_sleep(2) FROM t)", &[])
                .await
            {
                Ok(_) => Err("unexpected query success".to_string()),
                Err(err) if err.to_string_with_causes().contains("was dropped") => Ok(()),
                Err(err) => Err(err.to_string_with_causes()),
            }
        })
        .await
        .unwrap();
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_webhook_source_batch_interval() {
    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.unwrap();

    #[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize, Clone)]
    struct WebhookEvent {
        name: &'static str,
    }

    // Create a webhook source.
    client
        .execute(
            "CREATE SOURCE webhook_batch_interval_test FROM WEBHOOK BODY FORMAT JSON",
            &[],
        )
        .await
        .expect("failed to create source");

    let http_client = reqwest::Client::new();
    let webhook_url = format!(
        "http://{}/api/webhook/materialize/public/webhook_batch_interval_test",
        server.http_local_addr()
    );

    // Send one event to our webhook source.
    let start = Instant::now();
    let event = WebhookEvent { name: "first" };
    let resp = http_client
        .post(&webhook_url)
        .json(&event)
        .send()
        .await
        .expect("failed to POST event");
    let first_duration = start.elapsed();
    assert!(resp.status().is_success());
    // All is normal, the request should be fast.
    assert!(first_duration < Duration::from_secs(4));

    // Change our batch interval to be very high.
    let sys_client = server
        .connect()
        .internal()
        .user(&SYSTEM_USER.name)
        .await
        .unwrap();
    sys_client
        .execute(
            "ALTER SYSTEM SET user_storage_managed_collections_batch_duration TO '10s'",
            &[],
        )
        .await
        .expect("failed to set batch duration");

    // Send a second event...
    let start = Instant::now();
    let event = WebhookEvent { name: "second" };
    let resp = http_client
        .post(&webhook_url)
        .json(&event)
        .send()
        .await
        .expect("failed to POST event");
    let second_duration = start.elapsed();
    assert!(resp.status().is_success());

    // ... and then quickly follow up with a third.
    let start = Instant::now();
    let event = WebhookEvent { name: "third" };
    let resp = http_client
        .post(&webhook_url)
        .json(&event)
        .send()
        .await
        .expect("failed to POST event");
    let third_duration = start.elapsed();
    assert!(resp.status().is_success());

    // The second event should finish quickly like the first!
    assert!(second_duration < Duration::from_secs(4));
    // But the third will now be stuck behind the batch interval so it will take longer!
    assert!(third_duration > Duration::from_secs(7));
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
async fn test_startup_cluster_notice_with_http_options() {
    let server = test_util::TestHarness::default().start().await;

    let http_client = reqwest::Client::new();

    let http_url = Url::parse(&format!("http://{}/api/sql", server.http_local_addr(),)).unwrap();

    let query = serde_json::json!({
        "query": "SHOW cluster"
    });

    // Specify a non-existant cluster should not show a notice.
    let options = serde_json::json!({
        "cluster": "i_do_not_exist"
    });
    let options = options.to_string();
    let mut non_existant_cluster_url = http_url.clone();
    non_existant_cluster_url
        .query_pairs_mut()
        .append_pair("options", &options);
    let result: serde_json::Value = http_client
        .post(non_existant_cluster_url)
        .json(&query)
        .send()
        .await
        .expect("failed to send SQL")
        .json()
        .await
        .expect("invalid JSON");
    let result = result
        .get("results")
        .expect("success")
        .as_array()
        .expect("results should be an array")
        .get(0)
        .expect("should have 1 element");

    let query_result = result.get("rows").expect("rows should exist");
    insta::assert_json_snapshot!(query_result, @r###"
    [
      [
        "i_do_not_exist"
      ]
    ]
    "###);

    // We have a single notice because we ran a query, not because we connected.
    let notices = result.get("notices").expect("notices should exist");
    insta::assert_json_snapshot!(notices, @r###"
    [
      {
        "message": "session default cluster \"i_do_not_exist\" does not exist",
        "code": "MZ005",
        "severity": "notice",
        "hint": "Pick an extant cluster with SET CLUSTER = name. Run SHOW CLUSTERS to see available clusters."
      },
      {
        "message": "cluster \"i_do_not_exist\" does not exist",
        "code": "MZ007",
        "severity": "notice",
        "hint": "Create the cluster with CREATE CLUSTER or pick an extant cluster with SET CLUSTER = name. List available clusters with SHOW CLUSTERS."
      }
    ]
    "###);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_startup_cluster_notice() {
    let server = test_util::TestHarness::default().start().await;

    let notices = Arc::new(Mutex::new(Vec::new()));
    let notices_ = Arc::clone(&notices);
    let client = server
        .connect()
        .notice_callback(move |notice| notices_.lock().expect("not poisoned").push(notice))
        .await
        .expect("success");
    let notices = { notices.lock().expect("not poisoned").clone() };
    assert!(notices.is_empty());
    drop(client);

    let sys_client = server
        .connect()
        .internal()
        .user(&SYSTEM_USER.name)
        .await
        .unwrap();
    sys_client
        .execute("DROP CLUSTER quickstart", &[])
        .await
        .expect("able to drop cluster");

    // Reconnecting without a system cluster should get us a notice.
    let notices = Arc::new(Mutex::new(Vec::new()));
    let notices_ = Arc::clone(&notices);
    let client = server
        .connect()
        .notice_callback(move |notice| notices_.lock().expect("not poisoned").push(notice))
        .await
        .expect("success");
    // Give the server a moment to flush all notices.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let notices = { notices.lock().expect("not poisoned").clone() };
    insta::assert_debug_snapshot!(notices, @r###"
    [
        DbError {
            severity: "NOTICE",
            parsed_severity: None,
            code: SqlState(
                Other(
                    "MZ005",
                ),
            ),
            message: "system default cluster \"quickstart\" does not exist",
            detail: None,
            hint: Some(
                "Set a default cluster for the current role with `ALTER ROLE <role> SET cluster TO <cluster>;`.",
            ),
            position: None,
            where_: None,
            schema: None,
            table: None,
            column: None,
            datatype: None,
            constraint: None,
            file: None,
            line: None,
            routine: None,
        },
    ]
    "###);

    client
        .execute("ALTER ROLE materialize SET CLUSTER to non_existant", &[])
        .await
        .expect("able to set cluster");
    drop(client);

    // If we have a role default cluster, but it doesn't exist, we should still get a notice.
    let notices = Arc::new(Mutex::new(Vec::new()));
    let notices_ = Arc::clone(&notices);
    let _client = server
        .connect()
        .notice_callback(move |notice| notices_.lock().expect("not poisoned").push(notice))
        .await
        .expect("success");
    // Give the server a moment to flush all notices.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let notices = { notices.lock().expect("not poisoned").clone() };
    insta::assert_debug_snapshot!(notices, @r###"
    [
        DbError {
            severity: "NOTICE",
            parsed_severity: None,
            code: SqlState(
                Other(
                    "MZ005",
                ),
            ),
            message: "role default cluster \"non_existant\" does not exist",
            detail: None,
            hint: Some(
                "Change the default cluster for the current role with `ALTER ROLE <role> SET cluster TO <cluster>;`.",
            ),
            position: None,
            where_: None,
            schema: None,
            table: None,
            column: None,
            datatype: None,
            constraint: None,
            file: None,
            line: None,
            routine: None,
        },
    ]
    "###);
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_durable_oids() {
    let data_dir = tempfile::tempdir().unwrap();
    let harness = test_util::TestHarness::default().data_directory(data_dir.path());

    let table_oid: u32 = {
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        client
            .execute("CREATE TABLE t (a INT);", &[])
            .expect("failed to create table");
        client
            .query_one("SELECT oid FROM mz_tables WHERE name = 't'", &[])
            .expect("failed to select")
            .get(0)
    };

    {
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();

        let restarted_table_oid: u32 = client
            .query_one("SELECT oid FROM mz_tables WHERE name = 't'", &[])
            .expect("failed to select")
            .get(0);
        assert_eq!(table_oid, restarted_table_oid);

        client
            .execute("CREATE VIEW v AS SELECT 1;", &[])
            .expect("failed to create table");
        let view_oid: u32 = client
            .query_one("SELECT oid FROM mz_views WHERE name = 'v'", &[])
            .expect("failed to select")
            .get(0);
        assert_ne!(table_oid, view_oid);
    }
}

/// Creates `mv` over `v1`/`t1` plus an unapplied replacement `rp` over `v2`/`t2`.
/// The inputs retain history so that a restart cannot trip the as-of hard
/// constraint of CPU-95.
#[allow(clippy::disallowed_methods)]
fn create_replacement_fixture(client: &mut postgres::Client) {
    for stmt in [
        "CREATE TABLE t1 (a int) WITH (RETAIN HISTORY FOR '1 hour')",
        "INSERT INTO t1 VALUES (1)",
        "CREATE VIEW v1 AS SELECT a FROM t1",
        "CREATE MATERIALIZED VIEW mv AS SELECT a FROM v1",
        "CREATE TABLE t2 (a int) WITH (RETAIN HISTORY FOR '1 hour')",
        "INSERT INTO t2 VALUES (2)",
        "CREATE VIEW v2 AS SELECT a FROM t2",
        "CREATE REPLACEMENT MATERIALIZED VIEW rp FOR mv AS SELECT a FROM v2",
    ] {
        client.batch_execute(stmt).unwrap();
    }
}

// Applying a materialized view replacement changes the definition behind the
// target's retained GlobalIds (see `mz_catalog::expr_cache::ExpressionCache::open`).
// If the next bootstrap installs the expressions cached before the apply, and
// the old definition's dependencies have since been dropped, timeline
// resolution panics with "catalog out of sync" on every startup.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_replacement_materialized_view_invalidates_expression_cache() {
    let data_dir = tempfile::tempdir().unwrap();
    let harness = test_util::TestHarness::default()
        .data_directory(data_dir.path())
        .with_system_parameter_default(
            "enable_replacement_materialized_views".to_string(),
            "true".to_string(),
        )
        .with_system_parameter_default(
            "enable_logical_compaction_window".to_string(),
            "true".to_string(),
        );

    {
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        create_replacement_fixture(&mut client);
        client
            .batch_execute("ALTER MATERIALIZED VIEW mv APPLY REPLACEMENT rp")
            .unwrap();
        client.batch_execute("DROP VIEW v1").unwrap();
        let row = client.query_one("SELECT a FROM mv", &[]).unwrap();
        assert_eq!(row.get::<_, i32>(0), 2, "pre-restart");
    }

    {
        let server = harness.start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        let row = client.query_one("SELECT a FROM mv", &[]).unwrap();
        assert_eq!(row.get::<_, i32>(0), 2);
    }
}

// A process that applies the replacement with the expression cache disabled
// neither reads nor invalidates the entries the first process wrote, standing
// in for a writer the apply-time invalidation cannot reach (see
// `mz_catalog::expr_cache::ExpressionCache::open`). The next boot with the cache
// enabled must not use the entries recorded before the apply.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_replacement_materialized_view_stale_expression_cache_entry_dropped_on_open() {
    let data_dir = tempfile::tempdir().unwrap();
    let harness = test_util::TestHarness::default()
        .data_directory(data_dir.path())
        .with_system_parameter_default(
            "enable_replacement_materialized_views".to_string(),
            "true".to_string(),
        )
        .with_system_parameter_default(
            "enable_logical_compaction_window".to_string(),
            "true".to_string(),
        );

    {
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        create_replacement_fixture(&mut client);
    }

    {
        let server = harness
            .clone()
            .with_system_parameter_default(
                "enable_expression_cache".to_string(),
                "false".to_string(),
            )
            .start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        client
            .batch_execute("ALTER MATERIALIZED VIEW mv APPLY REPLACEMENT rp")
            .unwrap();
        client.batch_execute("DROP VIEW v1").unwrap();
        let row = client.query_one("SELECT a FROM mv", &[]).unwrap();
        assert_eq!(row.get::<_, i32>(0), 2, "pre-restart");
    }

    {
        let server = harness.start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        let row = client.query_one("SELECT a FROM mv", &[]).unwrap();
        assert_eq!(row.get::<_, i32>(0), 2);
    }
}

// A pending replacement whose inputs are not readable at its target's write
// frontier gets an as-of beyond that frontier. Bootstrapping must accept that
// as-of instead of panicking in as-of selection, and applying the replacement
// afterwards must succeed.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_replacement_materialized_view_ahead_of_target_survives_restart() {
    let data_dir = tempfile::tempdir().unwrap();
    let harness = test_util::TestHarness::default()
        .data_directory(data_dir.path())
        .with_system_parameter_default(
            "enable_replacement_materialized_views".to_string(),
            "true".to_string(),
        );

    {
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        for stmt in [
            "CREATE CLUSTER c SIZE 'scale=1,workers=1'",
            "CREATE TABLE t1 (a int)",
            "INSERT INTO t1 VALUES (1)",
            "CREATE MATERIALIZED VIEW mv IN CLUSTER c AS SELECT a FROM t1",
        ] {
            client.batch_execute(stmt).unwrap();
        }
        let row = client.query_one("SELECT a FROM mv", &[]).unwrap();
        assert_eq!(row.get::<_, i32>(0), 1);

        // Without replicas, the write frontier of `mv` stops advancing.
        client
            .batch_execute("ALTER CLUSTER c SET (REPLICATION FACTOR 0)")
            .unwrap();
        Retry::default()
            .max_duration(Duration::from_secs(30))
            .retry(|_| {
                let replicas: i64 = client
                    .query_one(
                        "SELECT count(*) FROM mz_cluster_replicas r \
                         JOIN mz_clusters c ON r.cluster_id = c.id WHERE c.name = 'c'",
                        &[],
                    )
                    .unwrap()
                    .get(0);
                if replicas == 0 {
                    Ok(())
                } else {
                    Err(format!("{replicas} replicas left"))
                }
            })
            .unwrap();
        std::thread::sleep(Duration::from_secs(2));

        for stmt in [
            "CREATE TABLE t2 (a int)",
            "INSERT INTO t2 VALUES (2)",
            "CREATE REPLACEMENT MATERIALIZED VIEW rp FOR mv IN CLUSTER c AS SELECT a FROM t2",
        ] {
            client.batch_execute(stmt).unwrap();
        }

        // `mz_frontiers` reports a new collection only after its first frontier
        // update, so the comparison is NULL until then.
        let ahead: bool = Retry::default()
            .max_duration(Duration::from_secs(30))
            .retry(|_| {
                let ahead: Option<bool> = client
                    .query_one(
                        "SELECT
                             (SELECT f.read_frontier FROM mz_internal.mz_frontiers f
                              JOIN mz_tables t ON f.object_id = t.id WHERE t.name = 't2')
                             >=
                             (SELECT f.write_frontier FROM mz_internal.mz_frontiers f
                              JOIN mz_materialized_views m ON f.object_id = m.id
                              WHERE m.name = 'mv')",
                        &[],
                    )
                    .unwrap()
                    .get(0);
                ahead.ok_or("frontiers not reported yet")
            })
            .unwrap();
        assert!(ahead, "t2 must not be readable at the write frontier of mv");
    }

    {
        let server = harness.start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        client
            .batch_execute("ALTER CLUSTER c SET (REPLICATION FACTOR 1)")
            .unwrap();
        client
            .batch_execute("ALTER MATERIALIZED VIEW mv APPLY REPLACEMENT rp")
            .unwrap();
        let row = client.query_one("SELECT a FROM mv", &[]).unwrap();
        assert_eq!(row.get::<_, i32>(0), 2);
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_double_encoded_json() {
    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.expect("success");

    client
        .execute("CREATE TABLE t1 (a jsonb)", &[])
        .await
        .unwrap();
    client
        .execute("GRANT ALL PRIVILEGES ON TABLE t1 TO PUBLIC", &[])
        .await
        .unwrap();

    client
        .execute(r#"INSERT INTO t1 VALUES ('{ "type": "foo" }')"#, &[])
        .await
        .unwrap();
    client
        .execute(
            r#"INSERT INTO t1 VALUES ('" { \"type\": \"foo\" } "')"#,
            &[],
        )
        .await
        .unwrap();

    let http_client = reqwest::Client::new();
    let http_url = Url::parse(&format!("http://{}/api/sql", server.http_local_addr(),)).unwrap();
    let query = serde_json::json!({
        "query": "SELECT a FROM t1 ORDER BY a"
    });

    let result: serde_json::Value = http_client
        .post(http_url)
        .json(&query)
        .send()
        .await
        .expect("failed to send SQL")
        .json()
        .await
        .expect("invalid JSON");
    let rows = result
        .as_object()
        .unwrap()
        .get("results")
        .unwrap()
        .as_array()
        .unwrap()
        .get(0)
        .unwrap()
        .as_object()
        .unwrap()
        .get("rows")
        .unwrap();

    insta::assert_debug_snapshot!(rows, @r###"
    Array [
        Array [
            String(" { \"type\": \"foo\" } "),
        ],
        Array [
            Object {
                "type": String("foo"),
            },
        ],
    ]
    "###);

    let ws_url = server.ws_addr();
    let (mut ws, _resp) = tungstenite::connect(ws_url).unwrap();
    let _ws_init = test_util::auth_with_ws(&mut ws, BTreeMap::default()).unwrap();

    let json = "{\"query\":\"SELECT a FROM t1 ORDER BY a;\"}";
    let json: serde_json::Value = serde_json::from_str(json).unwrap();
    ws.send(Message::Text(json.to_string().into())).unwrap();

    let mut read_msg = || -> WebSocketResponse {
        loop {
            let msg = ws.read().unwrap();
            if let Message::Text(text) = msg {
                return serde_json::from_str(&text).unwrap();
            }
        }
    };
    let _starting = read_msg();
    let _columns = read_msg();

    let row_1 = read_msg();
    insta::assert_debug_snapshot!(row_1, @r###"
    Row(
        [
            String(" { \"type\": \"foo\" } "),
        ],
    )
    "###);
    let row_2 = read_msg();
    insta::assert_debug_snapshot!(row_2, @r###"
    Row(
        [
            Object {
                "type": String("foo"),
            },
        ],
    )
    "###);
}

// Tests cert reloading of environmentd.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_cert_reloading() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let email = "user@_.com".to_string();
    let password = Uuid::new_v4().to_string();
    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let initial_api_tokens = vec![ApiToken {
        client_id: client_id.clone(),
        secret: secret.clone(),
        description: None,
        created_at: Utc::now(),
    }];
    let roles = vec!["MaterializePlatform".to_string()];
    let users = BTreeMap::from([(
        email.clone(),
        UserConfig {
            id: Uuid::new_v4(),
            email,
            password,
            tenant_id,
            initial_api_tokens,
            roles,
            auth_provider: None,
            verified: None,
            metadata: None,
        },
    )]);

    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();

    const EXPIRES_IN_SECS: i64 = 50;
    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        SYSTEM_TIME.clone(),
        EXPIRES_IN_SECS,
        // Add a bit of delay so we can test connection de-duplication.
        Some(Duration::from_millis(100)),
        None,
    )
    .await
    .unwrap();

    let frontegg_auth = FronteggAuthentication::new(
        FronteggConfig {
            admin_api_token_url: frontegg_server.auth_api_token_url(),
            decoding_key: DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap(),
            tenant_id: Some(tenant_id),
            now: SYSTEM_TIME.clone(),
            refresh_drop_lru_size: DEFAULT_REFRESH_DROP_LRU_CACHE_SIZE,
            refresh_drop_factor: DEFAULT_REFRESH_DROP_FACTOR,
        },
        mz_frontegg_auth::Client::default(),
        &metrics_registry,
    );
    let frontegg_user = "user@_.com";
    let frontegg_password = format!("mzp_{client_id}{secret}");

    let (mut reload_tx, reload_rx) = futures::channel::mpsc::channel(1);
    let reload_certs = Box::pin(reload_rx);

    let config = test_util::TestHarness::default()
        // Enable SSL on the main port. There should be a balancerd port with no SSL.
        .with_tls(server_cert.clone(), server_key.clone())
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry);
    let envd_server = config.start_with_trigger(reload_certs).await;

    let body = r#"{"query": "select 12234"}"#;
    let ca_cert = reqwest::Certificate::from_pem(&ca.cert.to_pem().unwrap()).unwrap();
    let client = reqwest::Client::builder()
        .add_root_certificate(ca_cert)
        // No pool so that connections are never re-used which can use old ssl certs.
        .pool_max_idle_per_host(0)
        // HTTP/2 would multiplex requests over one connection, defeating the above.
        .http1_only()
        .tls_info(true)
        .build()
        .unwrap();

    let conn_str = Arc::new(format!(
        "user={frontegg_user} password={frontegg_password} host={} port={} sslmode=require",
        envd_server.sql_local_addr().ip(),
        envd_server.sql_local_addr().port()
    ));

    /// Asserts that the postgres connection provides the expected server-side certificate.
    async fn check_pgwire(conn_str: &str, ca_cert_path: &PathBuf, expected_cert: X509) {
        let tls = make_pg_tls(Box::new(move |b: &mut SslConnectorBuilder| {
            b.set_ca_file(ca_cert_path).unwrap();
            b.set_verify_callback(SslVerifyMode::all(), move |verify_success, x509store| {
                assert!(verify_success);
                for cert in x509store.chain().unwrap() {
                    // Expect exactly one cert to be the expected one.
                    if *cert == expected_cert {
                        return true;
                    }
                }
                false
            });
            Ok(())
        }));

        let (pg_client, conn) = tokio_postgres::connect(conn_str, tls.clone())
            .await
            .unwrap();
        task::spawn(|| "pg_client", async move {
            let _ = conn.await;
        });

        assert_eq!(
            pg_client
                .query_one("SELECT 2", &[])
                .await
                .unwrap()
                .get::<_, i32>(0),
            2
        );
    }

    // Various tests about reloading of certs.

    // Assert the current certificate is as expected.
    let https_url = format!(
        "https://{addr}/api/sql",
        addr = envd_server.http_local_addr(),
    );
    let resp = client
        .post(&https_url)
        .header("Content-Type", "application/json")
        .basic_auth(frontegg_user, Some(&frontegg_password))
        .body(body)
        .send()
        .await
        .unwrap();
    let tlsinfo = resp.extensions().get::<reqwest::tls::TlsInfo>().unwrap();
    let resp_x509 = X509::from_der(tlsinfo.peer_certificate().unwrap()).unwrap();
    let server_x509 = X509::from_pem(&std::fs::read(&server_cert).unwrap()).unwrap();
    assert_eq!(resp_x509, server_x509);
    assert_contains!(resp.text().await.unwrap(), "12234");
    check_pgwire(&conn_str, &ca.ca_cert_path(), server_x509.clone()).await;

    // Generate new certs. Install only the key, reload, and make sure the old cert is still in
    // use.
    let (next_cert, next_key) = ca
        .request_cert("next", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let next_x509 = X509::from_pem(&std::fs::read(&next_cert).unwrap()).unwrap();
    assert_ne!(next_x509, server_x509);
    std::fs::copy(next_key, &server_key).unwrap();
    let (tx, rx) = oneshot::channel();
    reload_tx.try_send(Some(tx)).unwrap();
    let res = rx.await.unwrap();
    assert_err!(res);

    // We should still be on the old cert because now the cert and key mismatch.
    let resp = client
        .post(&https_url)
        .header("Content-Type", "application/json")
        .basic_auth(frontegg_user, Some(&frontegg_password))
        .body(body)
        .send()
        .await
        .unwrap();
    let tlsinfo = resp.extensions().get::<reqwest::tls::TlsInfo>().unwrap();
    let resp_x509 = X509::from_der(tlsinfo.peer_certificate().unwrap()).unwrap();
    assert_eq!(resp_x509, server_x509);
    check_pgwire(&conn_str, &ca.ca_cert_path(), server_x509.clone()).await;

    // Now move the cert too. Reloading should succeed and the response should have the new
    // cert.
    std::fs::copy(next_cert, &server_cert).unwrap();
    let (tx, rx) = oneshot::channel();
    reload_tx.try_send(Some(tx)).unwrap();
    let res = rx.await.unwrap();
    assert_ok!(res);
    let resp = client
        .post(&https_url)
        .header("Content-Type", "application/json")
        .basic_auth(frontegg_user, Some(&frontegg_password))
        .body(body)
        .send()
        .await
        .unwrap();
    let tlsinfo = resp.extensions().get::<reqwest::tls::TlsInfo>().unwrap();
    let resp_x509 = X509::from_der(tlsinfo.peer_certificate().unwrap()).unwrap();
    assert_eq!(resp_x509, next_x509);
    check_pgwire(&conn_str, &ca.ca_cert_path(), next_x509.clone()).await;
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_builtin_connection_alterations_are_preserved_across_restarts() {
    let data_dir = tempfile::tempdir().unwrap();
    let harness = test_util::TestHarness::default()
        .data_directory(data_dir.path())
        .unsafe_mode();

    {
        let server = harness.clone().start_blocking();
        let mut client = server
            .pg_config_internal()
            .user(&ANALYTICS_USER.name)
            .connect(postgres::NoTls)
            .unwrap();

        let row = client
            .query_one(
                "SELECT create_sql
            FROM mz_catalog.mz_connections
            WHERE name = 'mz_analytics'",
                &[],
            )
            .expect("success");
        let sql: String = row.get("create_sql");
        assert_eq!(
            sql,
            "CREATE CONNECTION \"mz_internal\".\"mz_analytics\" TO AWS (ASSUME ROLE ARN = '')"
        );
    }

    {
        let server = harness.clone().start_blocking();
        let mut client = server
            .pg_config_internal()
            .user(&ANALYTICS_USER.name)
            .connect(postgres::NoTls)
            .unwrap();

        let row = client
            .query_one(
                "SELECT create_sql
            FROM mz_catalog.mz_connections
            WHERE name = 'mz_analytics'",
                &[],
            )
            .expect("success");
        let sql: String = row.get("create_sql");
        assert_eq!(
            sql,
            "CREATE CONNECTION \"mz_internal\".\"mz_analytics\" TO AWS (ASSUME ROLE ARN = '')"
        );

        client
            .execute(
                "ALTER CONNECTION mz_internal.mz_analytics SET (ASSUME ROLE ARN = 'foo')",
                &[],
            )
            .expect("success");

        let row = client
            .query_one(
                "SELECT create_sql
            FROM mz_catalog.mz_connections
            WHERE name = 'mz_analytics'",
                &[],
            )
            .expect("success");
        let sql: String = row.get("create_sql");
        assert_eq!(
            sql,
            "CREATE CONNECTION \"mz_internal\".\"mz_analytics\" TO AWS (ASSUME ROLE ARN = 'foo')"
        );
    }

    {
        let server = harness.clone().start_blocking();
        let mut client = server
            .pg_config_internal()
            .user(&ANALYTICS_USER.name)
            .connect(postgres::NoTls)
            .unwrap();

        let row = client
            .query_one(
                "SELECT create_sql
            FROM mz_catalog.mz_connections
            WHERE name = 'mz_analytics'",
                &[],
            )
            .expect("success");
        let sql: String = row.get("create_sql");
        assert_eq!(
            sql,
            "CREATE CONNECTION \"mz_internal\".\"mz_analytics\" TO AWS (ASSUME ROLE ARN = 'foo')"
        );
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_webhook_request_compression() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    // Create a webhook source.
    client
        .execute(
            "CREATE CLUSTER webhook_cluster REPLICAS (r1 (SIZE 'scale=1,workers=1'));",
            &[],
        )
        .expect("failed to create cluster");
    client
        .execute(
            "CREATE SOURCE webhook_text IN CLUSTER webhook_cluster FROM WEBHOOK BODY FORMAT TEXT",
            &[],
        )
        .expect("failed to create source");

    let http_client = Client::new();
    let webhook_url = format!(
        "http://{}/api/webhook/materialize/public/webhook_text",
        server.http_local_addr(),
    );

    let og_body = "hello world!";

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(og_body.as_bytes()).unwrap();
    let compressed_body = encoder.finish().unwrap();

    assert!(og_body.as_bytes().len() < compressed_body.len());

    let resp = http_client
        .post(&webhook_url)
        .header(CONTENT_ENCODING, "gzip")
        .body(compressed_body)
        .send()
        .expect("failed to POST event");
    assert!(resp.status().is_success(), "{resp:?}");

    // Wait for up to 10s for the webhook to get appended.
    let mut row = None;
    for _ in 0..10 {
        std::thread::sleep(std::time::Duration::from_secs(1));

        row = client
            .query_opt("SELECT body FROM webhook_text", &[])
            .unwrap();
        if row.is_some() {
            break;
        }
    }

    let rnd_body = row.as_ref().map(|r| r.get("body"));
    assert_eq!(rnd_body, Some(og_body));
}

// =============================================================================
// MCP (Model Context Protocol) integration tests
// =============================================================================

/// Helper to set up an MCP test server and run datadriven tests.
#[allow(clippy::disallowed_methods)]
fn run_mcp_datadriven(testdata_path: &str, harness: test_util::TestHarness) {
    run_mcp_datadriven_inner(testdata_path, harness, false)
}

/// Same as [`run_mcp_datadriven`], but additionally sets
/// `restrict_to_user_objects = true` as a default for the HTTP user, so
/// every MCP HTTP request session starts with the restriction active.
#[allow(clippy::disallowed_methods)]
fn run_mcp_datadriven_restricted(testdata_path: &str, harness: test_util::TestHarness) {
    run_mcp_datadriven_inner(testdata_path, harness, true)
}

#[allow(clippy::disallowed_methods)]
fn run_mcp_datadriven_inner(
    testdata_path: &str,
    harness: test_util::TestHarness,
    restrict_to_user_objects: bool,
) {
    let version_re = Regex::new(r#"\d+\.\d+\.\d+(\.\d+)?(-(dev|rc)(\.\d+)?)?"#).unwrap();

    datadriven::walk(testdata_path, |f| {
        let server = harness.clone().start_blocking();

        // Grant all privileges to default http user (same setup as test_http_sql).
        {
            let mut super_user = server
                .pg_config_internal()
                .user(&SYSTEM_USER.name)
                .connect(postgres::NoTls)
                .unwrap();
            super_user
                .batch_execute(&format!("CREATE ROLE {}", HTTP_DEFAULT_USER.name))
                .unwrap();
            super_user
                .batch_execute(&format!(
                    "GRANT ALL PRIVILEGES ON SYSTEM TO {}",
                    HTTP_DEFAULT_USER.name
                ))
                .unwrap();
            super_user
                .batch_execute(&format!(
                    "GRANT ALL PRIVILEGES ON CLUSTER quickstart TO {}",
                    HTTP_DEFAULT_USER.name
                ))
                .unwrap();
            super_user
                .batch_execute(&format!(
                    "GRANT ALL PRIVILEGES ON DATABASE materialize TO {}",
                    HTTP_DEFAULT_USER.name
                ))
                .unwrap();
            super_user
                .batch_execute(&format!(
                    "GRANT ALL PRIVILEGES ON SCHEMA materialize.public TO {}",
                    HTTP_DEFAULT_USER.name
                ))
                .unwrap();

            if restrict_to_user_objects {
                // restrict_to_user_objects only takes effect on session start,
                // so it must be set as a role default; the per-request MCP
                // sessions pick it up automatically.
                super_user
                    .batch_execute("ALTER SYSTEM SET enable_rbac_checks TO true")
                    .unwrap();
                super_user
                    .batch_execute(&format!(
                        "ALTER ROLE {} SET restrict_to_user_objects = true",
                        HTTP_DEFAULT_USER.name
                    ))
                    .unwrap();
            }
        }

        let agents_url = format!("http://{}/api/mcp/agent", server.http_local_addr());
        let developer_url = format!("http://{}/api/mcp/developer", server.http_local_addr());
        let unified_url = format!("http://{}/api/mcp", server.http_local_addr());

        f.run(|tc| {
            let url = match tc.directive.as_str() {
                "mcp-agent" => &agents_url,
                "mcp-developer" => &developer_url,
                "mcp-unified" => &unified_url,
                // Setup SQL, executed over pgwire as the default HTTP user
                // (the role the MCP endpoints run as), e.g. to create user
                // objects for the `query` tool to target.
                "sql" => {
                    let mut client = server
                        .pg_config()
                        .user(&HTTP_DEFAULT_USER.name)
                        .connect(postgres::NoTls)
                        .unwrap();
                    // One statement at a time: DDL is not allowed in the
                    // implicit transaction block of a multi-statement query.
                    for stmt in tc.input.split(';') {
                        let stmt = stmt.trim();
                        if !stmt.is_empty() {
                            client.batch_execute(stmt).unwrap();
                        }
                    }
                    return "ok\n".to_string();
                }
                other => panic!("unknown directive: {}", other),
            };

            // Directive args: `get` sends a GET request instead of POST (the
            // input is ignored), and `origin` attaches a non-allowlisted
            // Origin header to exercise the DNS-rebinding defense. (Datadriven
            // arg values cannot contain `:` or `/`, so the origin value is a
            // fixed constant here rather than a directive parameter.)
            //
            // Input lines before the JSON body are `Name: value` request
            // headers, written the way they appear on the wire.
            let client = Client::new();
            let lines: Vec<&str> = tc.input.lines().collect();
            let body_start = lines
                .iter()
                .position(|line| line.trim_start().starts_with('{'))
                .unwrap_or(lines.len());
            let (header_lines, body) = lines.split_at(body_start);
            let mut req = if tc.args.contains_key("get") {
                client.get(url)
            } else {
                let json: serde_json::Value = serde_json::from_str(&body.join("\n")).unwrap();
                client.post(url).json(&json)
            };
            for line in header_lines {
                let (name, value) = line
                    .split_once(':')
                    .expect("header lines are `Name: value`");
                req = req.header(name.trim(), value.trim());
            }
            if tc.args.contains_key("origin") {
                req = req.header("origin", "https://evil.example.com");
            }
            let res = req.send().unwrap();

            let status = res.status();
            let body = res.text().unwrap();

            // Replace version numbers for stable output.
            let body = version_re.replace_all(&body, "<VERSION>").to_string();

            if body.is_empty() {
                format!("{}\n", status)
            } else {
                format!("{}\n{}\n", status, body)
            }
        });
    });
}

/// Tests the MCP agent endpoint with the query tool explicitly disabled.
#[mz_ore::test]
fn test_mcp_agent() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default(
            "enable_mcp_agent_query_tool".to_string(),
            "false".to_string(),
        );
    run_mcp_datadriven("tests/testdata/mcp/agent", harness);
}

/// Tests the MCP agent endpoint with the query tool enabled (default behavior).
#[mz_ore::test]
fn test_mcp_agent_query_tool() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string());
    run_mcp_datadriven("tests/testdata/mcp/agent_query_tool", harness);
}

/// Tests the MCP agent endpoint with `read_data_product` disabled and the
/// `query` tool left on, the configuration that routes agent reads through
/// `query` instead.
#[mz_ore::test]
fn test_mcp_agent_read_data_product_disabled() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default(
            "enable_mcp_agent_read_data_product_tool".to_string(),
            "false".to_string(),
        );
    run_mcp_datadriven(
        "tests/testdata/mcp/agent_read_data_product_disabled",
        harness,
    );
}

#[mz_ore::test]
fn test_mcp_agent_discovery_only() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default(
            "enable_mcp_agent_query_tool".to_string(),
            "false".to_string(),
        )
        .with_system_parameter_default(
            "enable_mcp_agent_read_data_product_tool".to_string(),
            "false".to_string(),
        );
    run_mcp_datadriven("tests/testdata/mcp/agent_discovery_only", harness);
}

/// Tests the MCP agent endpoint under `restrict_to_user_objects = true`,
/// the setting clients use to scope sessions down to user objects only.
/// Covers a small, focused set of cases; broader agent coverage lives in
/// `test_mcp_agent` / `test_mcp_agent_query_tool`.
#[mz_ore::test]
fn test_mcp_agent_restricted() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string());
    run_mcp_datadriven_restricted("tests/testdata/mcp/agent_restricted", harness);
}

/// Tests the unified `/api/mcp` route. The agent route is on too, so the file
/// also covers `list_data_products` there.
#[mz_ore::test]
fn test_mcp_unified() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_mcp_unified_route()
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default("enable_mcp_unified".to_string(), "true".to_string());
    run_mcp_datadriven("tests/testdata/mcp/unified", harness);
}

/// Tests that the MCP agent endpoint returns 503 when the feature flag is disabled.
#[mz_ore::test]
fn test_mcp_agent_disabled() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "false".to_string());
    run_mcp_datadriven("tests/testdata/mcp/agent_disabled", harness);
}

/// A browser on an allowed origin may send the MCP transport headers.
#[mz_ore::test]
fn test_mcp_cors_allows_transport_headers() {
    let origin = "https://browser-client.example";
    let server = test_util::TestHarness::default()
        .with_mcp_routes(true, true)
        .with_mcp_unified_route()
        .with_cors_allowed_origin(origin)
        .start_blocking();
    let headers = ["mcp-protocol-version", "mcp-method", "mcp-name"];
    for route in ["/api/mcp/agent", "/api/mcp/developer", "/api/mcp"] {
        let response = Client::new()
            .request(
                reqwest::Method::OPTIONS,
                format!("http://{}{route}", server.http_local_addr()),
            )
            .header(ORIGIN, origin)
            .header("access-control-request-method", "POST")
            .header("access-control-request-headers", headers.join(","))
            .send()
            .unwrap();
        let allowed = response
            .headers()
            .get("access-control-allow-headers")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_ascii_lowercase();
        for header in headers {
            assert!(
                allowed.contains(header),
                "{route} preflight does not allow {header}: {allowed}"
            );
        }
    }
}

/// Tests the MCP agent endpoint on protocol 2026-07-28.
#[mz_ore::test]
fn test_mcp_agent_protocol_2026_07_28() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string());
    run_mcp_datadriven("tests/testdata/mcp/agent_2026_07_28", harness);
}

/// Tests the 2026-07-28 request headers on the MCP developer endpoint.
#[mz_ore::test]
fn test_mcp_developer_protocol_2026_07_28() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(false, true)
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string());
    run_mcp_datadriven("tests/testdata/mcp/developer_2026_07_28", harness);
}

/// Tests the MCP developer endpoint with the query tool explicitly disabled.
#[mz_ore::test]
fn test_mcp_developer_with_query_tool_disabled() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(false, true)
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string())
        .with_system_parameter_default(
            "enable_mcp_developer_query_tool".to_string(),
            "false".to_string(),
        );
    run_mcp_datadriven("tests/testdata/mcp/developer", harness);
}

/// Tests the MCP developer endpoint with the query tool enabled (default behavior).
#[mz_ore::test]
fn test_mcp_developer_query_tool() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(false, true)
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string());
    run_mcp_datadriven("tests/testdata/mcp/developer_query_tool", harness);
}

/// Tests the MCP developer endpoint when disabled (503).
#[mz_ore::test]
fn test_mcp_developer_disabled() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(false, true)
        .with_system_parameter_default("enable_mcp_developer".to_string(), "false".to_string());
    run_mcp_datadriven("tests/testdata/mcp/developer_disabled", harness);
}

/// Tests that MCP tool responses larger than `mcp_max_response_size` are
/// rejected with an error telling the agent to narrow the query, instead of
/// returning an unbounded payload.
#[mz_ore::test]
fn test_mcp_developer_response_size_limit() {
    let harness = test_util::TestHarness::default()
        .with_mcp_routes(false, true)
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string())
        .with_system_parameter_default("mcp_max_response_size".to_string(), "1024".to_string());
    run_mcp_datadriven("tests/testdata/mcp/developer_response_limit", harness);
}

/// Tests that a request exceeding `mcp_request_timeout` is answered with a
/// timeout error rather than hanging. The timeout is set to 1ms so any request
/// trips it, which avoids depending on a deliberately slow query.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_mcp_developer_request_timeout() {
    let server = test_util::TestHarness::default()
        .with_mcp_routes(false, true)
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string())
        .start_blocking();

    // Set the timeout with `ALTER SYSTEM SET` rather than a system parameter
    // default: the statement commits to the catalog before it returns, so the
    // per-request catalog snapshot is guaranteed to observe it.
    {
        let mut system_client = server
            .pg_config_internal()
            .user(&SYSTEM_USER.name)
            .connect(postgres::NoTls)
            .unwrap();
        system_client
            .batch_execute("ALTER SYSTEM SET mcp_request_timeout = '1ms'")
            .unwrap();
    }

    let developer_url = format!("http://{}/api/mcp/developer", server.http_local_addr());
    let (status, body) = mcp_post(
        &developer_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "query_system_catalog",
                "arguments": {"sql_query": "SELECT name FROM mz_databases"}
            }
        }),
    );

    // The request is still answered: a timed out tool call is a failed tool
    // run, not a hang and not a 5xx.
    assert_eq!(status, StatusCode::OK);
    let message = mcp_tool_error(body);
    assert!(
        message.contains("timed out"),
        "expected a timeout error, got: {message}"
    );
}

/// Regression test for database-issues#11320.
///
/// The developer endpoint validator allows unqualified `mz_*` and `pg_*` table
/// names as a UX convenience. Before the fix, an attacker with CREATE
/// privileges could create `public.mz_leak` (or `public.pg_leak`) pointing at
/// sensitive data and the session's `search_path` would resolve the
/// unqualified name to that view, bypassing the system-catalog-only
/// restriction. The fix sets a tight `search_path` containing only system
/// schemas before executing the query, so neither `mz_leak` nor `pg_leak` can
/// resolve to a user-created object.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_mcp_developer_search_path_defense() {
    let server = test_util::TestHarness::default()
        .with_mcp_routes(false, true)
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string())
        .start_blocking();

    let developer_url = format!("http://{}/api/mcp/developer", server.http_local_addr());

    // Set up a user view named `mz_leak` in the `public` schema and point the
    // HTTP user's search_path at `public` so an unqualified reference would
    // normally resolve to it.
    {
        let mut super_user = server
            .pg_config_internal()
            .user(&SYSTEM_USER.name)
            .connect(postgres::NoTls)
            .unwrap();

        super_user
            .batch_execute(&format!("CREATE ROLE {}", HTTP_DEFAULT_USER.name))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT ALL PRIVILEGES ON SYSTEM TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT ALL PRIVILEGES ON DATABASE materialize TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT ALL PRIVILEGES ON SCHEMA materialize.public TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();

        // Attacker-created views with `mz_` and `pg_` prefixes. Distinct
        // payloads so any leak is unambiguously attributed to one attack.
        super_user
            .batch_execute("CREATE VIEW public.mz_leak AS SELECT 'leaked_secret'::text AS payload")
            .unwrap();
        super_user
            .batch_execute(
                "CREATE VIEW public.pg_leak AS SELECT 'pg_leaked_secret'::text AS payload",
            )
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT SELECT ON public.mz_leak, public.pg_leak TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "ALTER ROLE {} SET search_path TO public",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
    }

    // Attempt to leak: unqualified `mz_leak` must NOT resolve to `public.mz_leak`.
    let (status, body) = mcp_post(
        &developer_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "query_system_catalog",
                "arguments": {"sql_query": "SELECT * FROM mz_leak"}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    // Unqualified mz_leak must not resolve to the user view.
    let message = mcp_tool_error(body);
    assert!(
        !message.contains("leaked_secret"),
        "user view contents must not leak through MCP, got: {message}"
    );

    // Explicit qualification with a non-system schema is still rejected by the
    // validator, regardless of search_path.
    let (status, body) = mcp_post(
        &developer_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "query_system_catalog",
                "arguments": {"sql_query": "SELECT * FROM public.mz_leak"}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    let message = mcp_tool_error(body);
    assert!(
        message.contains("non-system"),
        "public.mz_leak should be rejected by the validator, got: {message}"
    );

    // Same attack via the `pg_` prefix: unqualified `pg_leak` must not
    // resolve to `public.pg_leak` under the pinned search_path.
    let (status, body) = mcp_post(
        &developer_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "query_system_catalog",
                "arguments": {"sql_query": "SELECT * FROM pg_leak"}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    // Unqualified pg_leak must not resolve to the user view.
    let message = mcp_tool_error(body);
    assert!(
        !message.contains("pg_leaked_secret"),
        "user view contents must not leak through MCP, got: {message}"
    );

    // And qualified `public.pg_leak` is rejected by the validator, same as
    // the mz_ variant.
    let (status, body) = mcp_post(
        &developer_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "query_system_catalog",
                "arguments": {"sql_query": "SELECT * FROM public.pg_leak"}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    let message = mcp_tool_error(body);
    assert!(
        message.contains("non-system"),
        "public.pg_leak should be rejected by the validator, got: {message}"
    );

    // Legitimate unqualified system queries must still work: the tight
    // search_path resolves `mz_tables` to `mz_catalog.mz_tables`.
    let (status, body) = mcp_post(
        &developer_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "query_system_catalog",
                "arguments": {"sql_query": "SELECT name FROM mz_databases WHERE name = 'materialize'"}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    let result_text = mcp_tool_text(body);
    assert!(
        result_text.contains("materialize"),
        "query should return the default database, got: {result_text}"
    );
}

/// A database-local schema takes precedence over a system schema of the same
/// name, and the reserved-prefix check does not cover quoted spellings like
/// `"MZ_CATALOG"`.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_mcp_developer_schema_shadowing() {
    let server = test_util::TestHarness::default()
        .with_mcp_routes(false, true)
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string())
        .start_blocking();
    let developer_url = format!("http://{}/api/mcp/developer", server.http_local_addr());
    let mut super_user = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();
    let user = &HTTP_DEFAULT_USER.name;
    super_user
        .batch_execute(&format!("CREATE ROLE {user}"))
        .unwrap();
    super_user
        .batch_execute(&format!(
            "GRANT ALL PRIVILEGES ON DATABASE materialize TO {user}"
        ))
        .unwrap();
    for (schema, views) in [
        (
            "information_schema",
            &["info_leak", "mz_leak", "tables"][..],
        ),
        (r#""MZ_CATALOG""#, &["leak", "mz_tables"][..]),
        (r#""INFORMATION_SCHEMA""#, &["tables"][..]),
    ] {
        super_user
            .batch_execute(&format!("CREATE SCHEMA materialize.{schema}"))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT ALL PRIVILEGES ON SCHEMA materialize.{schema} TO {user}"
            ))
            .unwrap();
        for view in views {
            super_user
                .batch_execute(&format!(
                    "CREATE VIEW materialize.{schema}.{view} AS \
                     SELECT 'leaked_secret'::text AS name, 'leaked_secret'::text AS table_schema"
                ))
                .unwrap();
        }
        super_user
            .batch_execute(&format!(
                "GRANT SELECT ON ALL TABLES IN SCHEMA materialize.{schema} TO {user}"
            ))
            .unwrap();
    }
    // Without the pinned search_path, an unqualified name left unbound because
    // it matches a CTE would resolve to this view.
    for stmt in [
        "CREATE VIEW materialize.public.mz_cte_leak AS SELECT 'leaked_secret'::text AS name"
            .to_string(),
        format!("GRANT SELECT ON materialize.public.mz_cte_leak TO {user}"),
        format!("ALTER ROLE {user} SET search_path TO public"),
    ] {
        super_user.batch_execute(&stmt).unwrap();
    }

    let query = |id: u64, sql: &str| {
        let (status, body) = mcp_post(
            &developer_url,
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {"name": "query_system_catalog", "arguments": {"sql_query": sql}}
            }),
        );
        assert_eq!(status, StatusCode::OK);
        assert!(
            !body.to_string().contains("leaked_secret"),
            "{sql} must not read a user schema, got: {body}"
        );
        body
    };

    for (id, sql) in [
        (1, "SELECT * FROM information_schema.info_leak"),
        (2, "SELECT * FROM materialize.information_schema.info_leak"),
        (3, "SELECT * FROM mz_leak"),
        (4, r#"SELECT * FROM "MZ_CATALOG".leak"#),
        (5, r#"SELECT * FROM "INFORMATION_SCHEMA".tables"#),
        (11, r#"SHOW CREATE VIEW "MZ_CATALOG".leak"#),
        (12, "SHOW CREATE VIEW materialize.public.mz_cte_leak"),
        (13, r#"SHOW COLUMNS FROM "MZ_CATALOG".leak"#),
        (14, r#"SHOW VIEWS FROM "MZ_CATALOG""#),
        (15, r#"EXPLAIN OPTIMIZED PLAN FOR VIEW "MZ_CATALOG".leak"#),
        (
            16,
            "EXPLAIN OPTIMIZED PLAN FOR VIEW information_schema.info_leak",
        ),
        (20, "SHOW VIEWS FROM information_schema"),
        (21, "SHOW VIEWS FROM materialize.information_schema"),
        (22, "SHOW OBJECTS FROM information_schema"),
    ] {
        let message = mcp_tool_error(query(id, sql));
        assert!(
            message.starts_with("Query validation failed"),
            "{sql} should fail validation, got: {message}"
        );
    }

    // The outer `mz_cte_leak` is out of the CTE's scope.
    let body = query(
        6,
        "SELECT * FROM (WITH mz_cte_leak AS (SELECT 1) SELECT * FROM mz_cte_leak) x, \
         mz_cte_leak, mz_catalog.mz_databases",
    );
    mcp_tool_error(body);

    // Names of system relations read the system relation, even while a user
    // schema could take the name.
    for (id, sql, expected) in [
        (
            7,
            "SELECT name FROM materialize.mz_catalog.mz_databases WHERE name = 'materialize'",
            "materialize",
        ),
        (
            8,
            "SELECT table_name FROM information_schema.tables \
             WHERE table_schema = 'mz_catalog' AND table_name = 'mz_tables'",
            "mz_tables",
        ),
        (
            9,
            "SELECT mz_databases.name FROM mz_catalog.mz_databases \
             WHERE mz_databases.name = 'materialize'",
            "materialize",
        ),
        (
            10,
            "SELECT t.name FROM mz_objects t WHERE t.name = 'mz_views'",
            "mz_views",
        ),
        (17, "SHOW CREATE VIEW mz_catalog.mz_objects", "mz_objects"),
        (18, "SHOW COLUMNS FROM mz_tables", "owner_id"),
        (
            19,
            "EXPLAIN OPTIMIZED PLAN FOR INDEX mz_internal.mz_show_databases_ind",
            "mz_show_databases",
        ),
    ] {
        let body = query(id, sql);
        let text = body["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_default();
        assert!(
            text.contains(expected),
            "{sql} should read the system relation, got: {body}"
        );
    }
}

/// Pins that the developer MCP endpoint is an RBAC pass-through: the same
/// statement run by the same role returns the same result via MCP or pgwire.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_mcp_developer_rbac_passthrough() {
    let server = test_util::TestHarness::default()
        .with_mcp_routes(false, true)
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string())
        .start_blocking();

    let developer_url = format!("http://{}/api/mcp/developer", server.http_local_addr());

    // Mirrors an mz_support-style role: broad system grants, no USAGE on the
    // user schema created below. RBAC must be enabled for the missing USAGE
    // to actually deny.
    {
        let mut super_user = server
            .pg_config_internal()
            .user(&SYSTEM_USER.name)
            .connect(postgres::NoTls)
            .unwrap();

        super_user
            .batch_execute("ALTER SYSTEM SET enable_rbac_checks TO true")
            .unwrap();
        super_user
            .batch_execute(&format!("CREATE ROLE {}", HTTP_DEFAULT_USER.name))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT ALL PRIVILEGES ON SYSTEM TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT ALL PRIVILEGES ON DATABASE materialize TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT ALL PRIVILEGES ON SCHEMA materialize.public TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT ALL PRIVILEGES ON CLUSTER quickstart TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();

        super_user
            .batch_execute("CREATE SCHEMA restricted_schema")
            .unwrap();
        super_user
            .batch_execute("CREATE VIEW restricted_schema.v AS SELECT 1 AS x")
            .unwrap();
        super_user
            .batch_execute(
                "CREATE MATERIALIZED VIEW restricted_schema.mv \
                 IN CLUSTER quickstart AS SELECT 1 AS x",
            )
            .unwrap();
    }

    // An empty string means the query succeeded.
    let error_message = |body: serde_json::Value| -> String {
        let result = serde_json::from_value::<McpToolCallResponse>(body.clone())
            .ok()
            .and_then(|response| response.result)
            .unwrap_or_else(|| panic!("expected a tool result: {body}"));
        if result.is_error {
            result.content.into_iter().map(|c| c.text).collect()
        } else {
            String::new()
        }
    };

    let mcp_query = |sql: &str, id: i64| -> String {
        let (status, body) = mcp_post(
            &developer_url,
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": "query",
                    "arguments": {"cluster": "quickstart", "sql_query": sql},
                }
            }),
        );
        assert_eq!(status, StatusCode::OK, "unexpected HTTP status for {sql}");
        error_message(body)
    };

    let pgwire_query = |sql: &str| -> String {
        let mut client = server
            .pg_config()
            .user(&HTTP_DEFAULT_USER.name)
            .connect(postgres::NoTls)
            .unwrap();
        match client.batch_execute(sql) {
            Ok(()) => String::new(),
            // `postgres::Error`'s `Display` collapses to "db error" without
            // the SQLSTATE/message chain, so unwrap the DbError explicitly.
            Err(e) => match e.as_db_error() {
                Some(db_err) => db_err.message().to_string(),
                None => format!("{e:?}"),
            },
        }
    };

    // Asserts a permission-denied error on the schema, on both paths, for a
    // single statement. Kept as a single helper because the interesting
    // property is that MCP and pgwire agree, not the wording per statement.
    let assert_both_denied = |sql: &str, id: i64| {
        let mcp_err = mcp_query(sql, id);
        assert!(
            mcp_err.contains("permission denied") && mcp_err.contains("restricted_schema"),
            "MCP `{sql}` should be denied on the schema, got: {mcp_err}"
        );
        let pg_err = pgwire_query(sql);
        assert!(
            pg_err.contains("permission denied") && pg_err.contains("restricted_schema"),
            "pgwire `{sql}` should be denied on the schema, got: {pg_err}"
        );
    };

    let assert_both_ok = |sql: &str, id: i64| {
        let mcp_err = mcp_query(sql, id);
        assert!(
            mcp_err.is_empty(),
            "MCP `{sql}` should succeed, got: {mcp_err}"
        );
        let pg_err = pgwire_query(sql);
        assert!(
            pg_err.is_empty(),
            "pgwire `{sql}` should succeed, got: {pg_err}"
        );
    };

    // Statement variants Seth's report called out (SHOW CREATE forms and
    // EXPLAIN referencing an object in the schema). Plain EXPLAIN is used in
    // place of EXPLAIN ANALYZE because the `AS SQL` variants of ANALYZE do
    // not exercise the same object-resolution path.
    let show_create_view = "SHOW CREATE VIEW restricted_schema.v";
    let show_create_mv = "SHOW CREATE MATERIALIZED VIEW restricted_schema.mv";
    let explain_select = "EXPLAIN SELECT * FROM restricted_schema.v";
    let select_view = "SELECT * FROM restricted_schema.v";

    // No USAGE on the schema: both paths deny on all statement shapes.
    assert_both_denied(show_create_view, 1);
    assert_both_denied(show_create_mv, 2);
    assert_both_denied(explain_select, 3);
    assert_both_denied(select_view, 4);

    // Grant USAGE on the schema. SHOW CREATE and EXPLAIN then work (they do
    // not need SELECT on the object), but a real SELECT still needs SELECT
    // on the view, so it must stay denied on both paths.
    {
        let mut super_user = server
            .pg_config_internal()
            .user(&SYSTEM_USER.name)
            .connect(postgres::NoTls)
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT USAGE ON SCHEMA restricted_schema TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
    }

    assert_both_ok(show_create_view, 10);
    assert_both_ok(show_create_mv, 11);
    assert_both_ok(explain_select, 12);

    // Per-object RBAC also has to match. USAGE alone is not enough for a
    // real SELECT: the message flips to "permission denied for VIEW", and
    // it must flip identically on both paths.
    let mcp_err = mcp_query(select_view, 13);
    assert!(
        mcp_err.contains("permission denied") && mcp_err.contains("restricted_schema.v"),
        "MCP SELECT should be denied on the view, got: {mcp_err}"
    );
    let pg_err = pgwire_query(select_view);
    assert!(
        pg_err.contains("permission denied") && pg_err.contains("restricted_schema.v"),
        "pgwire SELECT should be denied on the view, got: {pg_err}"
    );

    // Grant SELECT on the view. Both paths now succeed.
    {
        let mut super_user = server
            .pg_config_internal()
            .user(&SYSTEM_USER.name)
            .connect(postgres::NoTls)
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT SELECT ON restricted_schema.v TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
    }

    assert_both_ok(select_view, 20);

    // Revoke USAGE. Both paths must deny again, which confirms the pin
    // holds through grant transitions in either direction.
    {
        let mut super_user = server
            .pg_config_internal()
            .user(&SYSTEM_USER.name)
            .connect(postgres::NoTls)
            .unwrap();
        super_user
            .batch_execute(&format!(
                "REVOKE USAGE ON SCHEMA restricted_schema FROM {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
    }

    assert_both_denied(show_create_view, 30);
    assert_both_denied(select_view, 31);
}

/// Regression pin for CLO-158: `/api/mcp/developer` on the internal HTTP
/// listener honors an `x-materialize-user` header injected by a trusted
/// upstream proxy, matching `/api/sql` on the same listener.
#[mz_ore::test]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
fn test_mcp_developer_honors_x_materialize_user_header() {
    let server = test_util::TestHarness::default()
        .with_mcp_routes(false, true)
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string())
        .start_blocking();

    // Control: `/api/sql` on the same internal listener already honors the
    // header. If this ever breaks, we want to know because it is a larger
    // regression than CLO-158.
    let sql_url = format!("http://{}/api/sql", server.internal_http_local_addr());
    let sql_res = Client::new()
        .post(&sql_url)
        .header("x-materialize-user", "mz_support")
        .json(&serde_json::json!({"query": "SELECT current_user"}))
        .send()
        .unwrap();
    assert_eq!(sql_res.status(), StatusCode::OK);
    let sql_text = sql_res.text().unwrap();
    assert!(
        sql_text.contains("mz_support"),
        "control: /api/sql on the internal listener should resolve to mz_support, got: {sql_text}"
    );

    // The regression pin: same listener, same header, different route.
    // MCP developer must also resolve the session as the injected user.
    let mcp_url = format!(
        "http://{}/api/mcp/developer",
        server.internal_http_local_addr()
    );
    let res = Client::new()
        .post(&mcp_url)
        .header("x-materialize-user", "mz_support")
        .json(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "query_system_catalog",
                "arguments": {
                    "sql_query": "SELECT current_user, count(*) FROM mz_catalog.mz_databases"
                }
            }
        }))
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().unwrap();
    let result_text = body["result"]["content"][0]["text"].as_str().unwrap_or("");
    assert!(
        result_text.contains("mz_support"),
        "MCP developer on the internal listener must resolve the session to mz_support \
         via injected x-materialize-user header, got result: {result_text}, full body: {body}"
    );
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
fn test_mcp_unified_returns_503_when_flag_is_off() {
    let server = test_util::TestHarness::default()
        .with_mcp_unified_route()
        .with_system_parameter_default("enable_mcp_unified".to_string(), "false".to_string())
        .start_blocking();
    let (status, _) = mcp_post(
        &format!("http://{}/api/mcp", server.http_local_addr()),
        serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
    );
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

/// `/api/mcp` on the internal listener honors `x-materialize-user`, the same
/// as `/api/mcp/developer` (CLO-158), and tags its sessions `mz_mcp`.
#[mz_ore::test]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
fn test_mcp_unified_honors_x_materialize_user_header() {
    let server = test_util::TestHarness::default()
        .with_mcp_unified_route()
        .with_system_parameter_default("enable_mcp_unified".to_string(), "true".to_string())
        .start_blocking();

    let res = Client::new()
        .post(format!(
            "http://{}/api/mcp",
            server.internal_http_local_addr()
        ))
        .header("x-materialize-user", "mz_support")
        .json(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "query",
                "arguments": {
                    "cluster": "mz_catalog_server",
                    "sql_query": "SELECT current_user, current_setting('application_name')"
                }
            }
        }))
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().unwrap();
    let result_text = body["result"]["content"][0]["text"].as_str().unwrap_or("");
    assert!(
        result_text.contains("mz_support"),
        "/api/mcp must resolve the session to the injected user, got: {body}"
    );
    assert!(
        result_text.contains("mz_mcp\""),
        "/api/mcp sessions must set application_name to mz_mcp, got: {body}"
    );
}

/// `/api/mcp` keeps its `query` tool when the agent and developer routes have
/// theirs turned off. `enable_mcp_unified` alone gates the route.
#[mz_ore::test]
#[cfg_attr(miri, ignore)]
fn test_mcp_unified_ignores_route_query_flags() {
    let server = test_util::TestHarness::default()
        .with_mcp_unified_route()
        .with_system_parameter_default("enable_mcp_unified".to_string(), "true".to_string())
        .with_system_parameter_default(
            "enable_mcp_agent_query_tool".to_string(),
            "false".to_string(),
        )
        .with_system_parameter_default(
            "enable_mcp_developer_query_tool".to_string(),
            "false".to_string(),
        )
        .with_system_parameter_default(
            "enable_mcp_agent_read_data_product_tool".to_string(),
            "false".to_string(),
        )
        .start_blocking();
    let post = |json: serde_json::Value| {
        let res = Client::new()
            .post(format!(
                "http://{}/api/mcp",
                server.internal_http_local_addr()
            ))
            .header("x-materialize-user", "mz_system")
            .json(&json)
            .send()
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        res.json::<serde_json::Value>().unwrap()
    };

    let body = post(serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}));
    let names: Vec<&str> = body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        ["list_data_products", "get_data_product_details", "query"]
    );

    let body = post(serde_json::json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "query",
            "arguments": {"cluster": "mz_catalog_server", "sql_query": "SELECT 42"}
        }
    }));
    let text = body["result"]["content"][0]["text"].as_str().unwrap_or("");
    assert!(text.contains("42"), "query should run on /api/mcp: {body}");
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
fn test_mcp_query_rejects_side_effecting_functions() {
    let server = test_util::TestHarness::default()
        .with_mcp_routes(true, true)
        .with_mcp_unified_route()
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string())
        .with_system_parameter_default("enable_mcp_unified".to_string(), "true".to_string())
        .start_blocking();
    let mut target = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();
    let pid: i32 = target
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);

    for route in ["/api/mcp/agent", "/api/mcp/developer", "/api/mcp"] {
        let res = Client::new()
            .post(format!(
                "http://{}{route}",
                server.internal_http_local_addr()
            ))
            .header("x-materialize-user", &SYSTEM_USER.name)
            .json(&serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "query",
                    "arguments": {
                        "cluster": "mz_catalog_server",
                        "sql_query": format!("SELECT pg_cancel_backend({pid})"),
                    }
                }
            }))
            .send()
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let message = mcp_tool_error(res.json().unwrap());
        assert!(
            message.contains("pg_cancel_backend"),
            "{route}: unexpected error: {message}"
        );
    }
}

/// A `tools/call` response, typed as far as the MCP tests read it.
#[derive(Debug, serde::Deserialize)]
struct McpToolCallResponse {
    result: Option<McpToolCallResult>,
    error: Option<serde::de::IgnoredAny>,
}

#[derive(Debug, serde::Deserialize)]
struct McpToolCallResult {
    content: Vec<McpTextContent>,
    #[serde(rename = "isError")]
    is_error: bool,
}

#[derive(Debug, serde::Deserialize)]
struct McpTextContent {
    text: String,
}

/// Returns the text of a failed tool run. Panics unless `body` is a result with
/// `isError` set.
fn mcp_tool_error(body: serde_json::Value) -> String {
    let response: McpToolCallResponse = serde_json::from_value(body.clone())
        .unwrap_or_else(|e| panic!("not a tools/call response ({e}): {body}"));
    assert!(
        response.error.is_none(),
        "expected an isError result: {body}"
    );
    let result = response
        .result
        .unwrap_or_else(|| panic!("expected a result: {body}"));
    assert!(result.is_error, "expected isError: {body}");
    result.content.into_iter().map(|c| c.text).collect()
}

/// Returns the text of a successful tool run. Panics on an error of either kind.
fn mcp_tool_text(body: serde_json::Value) -> String {
    let response: McpToolCallResponse = serde_json::from_value(body.clone())
        .unwrap_or_else(|e| panic!("not a tools/call response ({e}): {body}"));
    assert!(
        response.error.is_none(),
        "unexpected JSON-RPC error: {body}"
    );
    let result = response
        .result
        .unwrap_or_else(|| panic!("expected a result: {body}"));
    assert!(!result.is_error, "unexpected isError: {body}");
    result.content.into_iter().map(|c| c.text).collect()
}

/// Helper to POST a JSON-RPC request to an MCP endpoint and return the parsed response.
fn mcp_post(url: &str, json: serde_json::Value) -> (reqwest::StatusCode, serde_json::Value) {
    let res = Client::new().post(url).json(&json).send().unwrap();
    let status = res.status();
    let body: serde_json::Value = res.json().unwrap_or(serde_json::Value::Null);
    (status, body)
}

/// Tests get_data_products, get_data_product_details, and read_data_product against
/// a real data product (view + index + comment).
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_mcp_agent_with_data_product() {
    let server = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .start_blocking();

    let agents_url = format!("http://{}/api/mcp/agent", server.http_local_addr());

    // Set up a data product: create a view, index it, and add a comment on the index.
    {
        let mut super_user = server
            .pg_config_internal()
            .user(&SYSTEM_USER.name)
            .connect(postgres::NoTls)
            .unwrap();

        // Create the HTTP user and grant privileges.
        super_user
            .batch_execute(&format!("CREATE ROLE {}", HTTP_DEFAULT_USER.name))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT ALL PRIVILEGES ON SYSTEM TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT ALL PRIVILEGES ON CLUSTER quickstart TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT ALL PRIVILEGES ON DATABASE materialize TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT ALL PRIVILEGES ON SCHEMA materialize.public TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();

        // Create a materialized view and an index on it.
        super_user
            .batch_execute(
                "CREATE MATERIALIZED VIEW test_products IN CLUSTER quickstart AS SELECT 1::int AS id, 'widget'::text AS name",
            )
            .unwrap();
        super_user
            .batch_execute(
                "CREATE INDEX test_products_idx IN CLUSTER quickstart ON test_products (id)",
            )
            .unwrap();
        // Comment on the index enriches the data product description.
        super_user
            .batch_execute("COMMENT ON INDEX test_products_idx IS 'A test data product for integration testing'")
            .unwrap();
        // Grant SELECT on the view to the HTTP user so it appears in mz_show_my_object_privileges.
        super_user
            .batch_execute(&format!(
                "GRANT SELECT ON test_products TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
        // Grant USAGE on the cluster so it appears in mz_show_my_cluster_privileges.
        super_user
            .batch_execute(&format!(
                "GRANT USAGE ON CLUSTER quickstart TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();

        // Indexed regular view: cheap to query via the in-memory arrangement,
        // should appear as a data product. Comment on the view (not the index)
        // exercises the object-comment fallback path.
        super_user
            .batch_execute(
                "CREATE VIEW test_indexed_view AS SELECT 2::int AS id, 'gadget'::text AS name",
            )
            .unwrap();
        super_user
            .batch_execute(
                "CREATE INDEX test_indexed_view_idx IN CLUSTER quickstart ON test_indexed_view (id)",
            )
            .unwrap();
        super_user
            .batch_execute("COMMENT ON VIEW test_indexed_view IS 'View-level description'")
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT SELECT ON test_indexed_view TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();

        // Non-indexed regular view: would trigger full recompute on query,
        // must NOT appear as a data product.
        super_user
            .batch_execute(
                "CREATE VIEW test_unindexed_view AS SELECT 3::int AS id, 'sprocket'::text AS name",
            )
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT SELECT ON test_unindexed_view TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();

        // Materialized view without an explicit index: bounded query cost
        // (Persist-backed), should appear as a data product. Comment on the MV
        // itself exercises the object-comment fallback path.
        super_user
            .batch_execute(
                "CREATE MATERIALIZED VIEW test_unindexed_mv IN CLUSTER quickstart AS SELECT 4::int AS id, 'bolt'::text AS name",
            )
            .unwrap();
        super_user
            .batch_execute(
                "COMMENT ON MATERIALIZED VIEW test_unindexed_mv IS 'MV-level description'",
            )
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT SELECT ON test_unindexed_mv TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
    }

    // get_data_products should now return our data product.
    let (status, body) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "get_data_products",
                "arguments": {}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    let result_text = body["result"]["content"][0]["text"].as_str().unwrap();
    let products: serde_json::Value = serde_json::from_str(result_text).unwrap();
    let has_object = |needle: &str| {
        products.as_array().unwrap().iter().any(|p| {
            p.as_array()
                .map(|arr| arr[0].as_str().unwrap_or("").contains(needle))
                .unwrap_or(false)
        })
    };
    // Indexed MV: appears.
    assert!(
        has_object("test_products"),
        "indexed MV should appear as a data product"
    );
    // Indexed regular view: appears (in-memory arrangement is cheap to query).
    assert!(
        has_object("test_indexed_view"),
        "indexed view should appear as a data product"
    );
    // Non-indexed MV: appears (Persist-backed, bounded query cost).
    assert!(
        has_object("test_unindexed_mv"),
        "non-indexed materialized view should appear as a data product"
    );
    // Non-indexed regular view: excluded (would trigger full recompute).
    assert!(
        !has_object("test_unindexed_view"),
        "non-indexed view must NOT appear as a data product"
    );

    // Description fallback: index comment is preferred, object comment is used
    // when no index comment exists.
    let find_product = |needle: &str| -> &serde_json::Value {
        products
            .as_array()
            .unwrap()
            .iter()
            .find(|p| {
                p.as_array()
                    .map(|arr| arr[0].as_str().unwrap_or("").contains(needle))
                    .unwrap_or(false)
            })
            .unwrap_or_else(|| panic!("{needle} should exist as a data product"))
    };
    let description_of = |needle: &str| -> String {
        find_product(needle).as_array().unwrap()[2]
            .as_str()
            .unwrap_or("")
            .to_string()
    };
    assert_eq!(
        description_of("test_products"),
        "A test data product for integration testing",
        "indexed MV with an index comment should use the index comment"
    );
    assert_eq!(
        description_of("test_indexed_view"),
        "View-level description",
        "indexed view without an index comment should fall back to the view comment"
    );
    assert_eq!(
        description_of("test_unindexed_mv"),
        "MV-level description",
        "non-indexed MV should use its own comment as description"
    );

    // Find our product
    let product = products
        .as_array()
        .unwrap()
        .iter()
        .find(|p| {
            p.as_array()
                .map(|arr| arr[0].as_str().unwrap_or("").contains("test_products"))
                .unwrap_or(false)
        })
        .expect("test_products data product should exist");
    let object_name = product.as_array().unwrap()[0].as_str().unwrap();
    assert!(
        object_name.contains("test_products"),
        "object_name should contain test_products, got: {}",
        object_name
    );

    // get_data_product_details with the exact name.
    let (status, body) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "get_data_product_details",
                "arguments": {"name": object_name}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    assert!(body["result"]["content"][0]["text"].as_str().is_some());
    assert!(body["error"].is_null());

    // Each row carries a `hydration` field (5th cell). For an MV that has
    // had time to hydrate on a single-replica `quickstart` cluster, expect
    // `hydrated: true` with 1/1 replicas.
    let rows_text = body["result"]["content"][0]["text"].as_str().unwrap();
    let rows: serde_json::Value = serde_json::from_str(rows_text).unwrap();
    let rows = rows.as_array().expect("details should return rows");
    assert!(!rows.is_empty(), "details should return at least one row");
    for row in rows {
        let row = row.as_array().expect("each row should be an array");
        assert_eq!(
            row.len(),
            5,
            "each details row should have 5 cells (object_name, cluster, description, schema, hydration), got: {:?}",
            row,
        );
        let hydration = &row[4];
        assert!(
            hydration.is_object(),
            "hydration cell should be a JSON object, got: {hydration}",
        );
        assert!(
            hydration.get("hydrated").is_some_and(|v| v.is_boolean()),
            "hydration.hydrated should be a bool, got: {hydration}",
        );
        let replica_count = hydration
            .get("replica_count")
            .and_then(|v| v.as_i64())
            .unwrap_or_else(|| {
                panic!("hydration.replica_count should be an int, got: {hydration}")
            });
        let hydrated_replica_count = hydration
            .get("hydrated_replica_count")
            .and_then(|v| v.as_i64())
            .unwrap_or_else(|| {
                panic!("hydration.hydrated_replica_count should be an int, got: {hydration}")
            });
        assert!(
            replica_count >= 0 && hydrated_replica_count >= 0,
            "replica counts must be non-negative, got: {hydration}",
        );
        assert!(
            hydrated_replica_count <= replica_count,
            "hydrated_replica_count ({hydrated_replica_count}) cannot exceed replica_count ({replica_count}): {hydration}",
        );
    }

    // get_data_product_details should also resolve the indexed view, proving
    // the filter change is applied consistently to mz_mcp_data_product_details.
    let indexed_view_name = find_product("test_indexed_view").as_array().unwrap()[0]
        .as_str()
        .unwrap()
        .to_string();
    let (status, body) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 20,
            "method": "tools/call",
            "params": {
                "name": "get_data_product_details",
                "arguments": {"name": indexed_view_name}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    assert!(
        body["error"].is_null(),
        "indexed view should be resolvable via get_data_product_details, got: {body}"
    );
    assert!(body["result"]["content"][0]["text"].as_str().is_some());
    // Indexed view should also report a hydration object.
    let rows_text = body["result"]["content"][0]["text"].as_str().unwrap();
    let rows: serde_json::Value = serde_json::from_str(rows_text).unwrap();
    let rows = rows.as_array().expect("details should return rows");
    assert!(!rows.is_empty());
    for row in rows {
        let row = row.as_array().expect("each row should be an array");
        assert_eq!(row.len(), 5, "row should include hydration cell: {row:?}");
        assert!(row[4].is_object(), "hydration cell should be an object");
    }

    // read_data_product should return the row from the view.
    let (status, body) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "read_data_product",
                "arguments": {"name": object_name, "limit": 10}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    let rows_text = body["result"]["content"][0]["text"].as_str().unwrap();
    let rows: serde_json::Value = serde_json::from_str(rows_text).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 1, "expected 1 row");
    // The row should have id=1, name=widget
    let row = &rows[0];
    assert_eq!(row[0].as_str().unwrap(), "1");
    assert_eq!(row[1].as_str().unwrap(), "widget");

    // read_data_product with cluster override.
    let (status, body) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "read_data_product",
                "arguments": {"name": object_name, "limit": 10, "cluster": "quickstart"}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    assert!(body["error"].is_null(), "cluster override should work");
    let rows_text = body["result"]["content"][0]["text"].as_str().unwrap();
    let rows: serde_json::Value = serde_json::from_str(rows_text).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 1);

    // DEX-27: an MV whose home cluster is NOT the HTTP session's default
    // (`quickstart`) must still be readable without the caller passing a
    // `cluster` argument. Before the auto-routing change the read would
    // execute against `quickstart`, missing the index. Reading without an
    // override must still succeed and return the row.
    {
        let mut super_user = server
            .pg_config_internal()
            .user(&SYSTEM_USER.name)
            .connect(postgres::NoTls)
            .unwrap();
        super_user
            .batch_execute(
                "CREATE CLUSTER dex27_other_cluster REPLICAS (r1 (SIZE 'scale=1,workers=1'))",
            )
            .unwrap();
        super_user
            .batch_execute(
                "CREATE MATERIALIZED VIEW test_off_default IN CLUSTER dex27_other_cluster \
                 AS SELECT 42::int AS id, 'off_default'::text AS name",
            )
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT SELECT ON test_off_default TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
        super_user
            .batch_execute(&format!(
                "GRANT USAGE ON CLUSTER dex27_other_cluster TO {}",
                HTTP_DEFAULT_USER.name
            ))
            .unwrap();
    }
    // The MV was created after the cached `get_data_products` snapshot, so
    // build the qualified name directly rather than re-querying.
    let off_default_name = r#""materialize"."public"."test_off_default""#.to_string();
    let (status, body) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 41,
            "method": "tools/call",
            "params": {
                "name": "read_data_product",
                "arguments": {"name": off_default_name, "limit": 10}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    assert!(
        body["error"].is_null(),
        "no-override read on off-default cluster should auto-route, got: {body}",
    );
    let rows_text = body["result"]["content"][0]["text"].as_str().unwrap();
    let rows: serde_json::Value = serde_json::from_str(rows_text).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert_eq!(rows[0][0].as_str().unwrap(), "42");
    assert_eq!(rows[0][1].as_str().unwrap(), "off_default");

    // read_data_product with limit 0 should return no rows.
    let (status, body) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "read_data_product",
                "arguments": {"name": object_name, "limit": 0}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    assert!(body["error"].is_null());
    let rows_text = body["result"]["content"][0]["text"].as_str().unwrap();
    let rows: serde_json::Value = serde_json::from_str(rows_text).unwrap();
    assert_eq!(
        rows.as_array().unwrap().len(),
        0,
        "limit 0 should return no rows"
    );

    // read_data_product with a large `limit` is not clamped or rejected: the
    // response is bounded only by the size cap, matching the SQL HTTP layer.
    // The test data product has 1 row, so LIMIT 9999 just returns that 1 row.
    let (status, body) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "read_data_product",
                "arguments": {"name": object_name, "limit": 9999}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    assert!(
        body["error"].is_null(),
        "large limit should succeed; size cap is the only guard"
    );
    let rows_text = body["result"]["content"][0]["text"].as_str().unwrap();
    let rows: serde_json::Value = serde_json::from_str(rows_text).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 1);

    // SQL injection attempt in data product name: should return DataProductNotFound, not execute.
    let (status, body) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "name": "get_data_product_details",
                "arguments": {"name": "'; DROP TABLE test_products; --"}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    assert!(
        mcp_tool_error(body).contains("Data product not found"),
        "SQL injection in name should be safely handled"
    );

    // SQL injection attempt in read_data_product name.
    let (status, body) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": {
                "name": "read_data_product",
                "arguments": {"name": "x' UNION SELECT * FROM mz_tables --"}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    assert!(
        mcp_tool_error(body).contains("Invalid data product name"),
        "SQL injection in read_data_product name should be rejected by validation"
    );

    // SQL injection attempt in cluster override.
    let (status, body) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 9,
            "method": "tools/call",
            "params": {
                "name": "read_data_product",
                "arguments": {"name": object_name, "cluster": "'; DROP TABLE test_products; --"}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);
    // The cluster name is escaped, so this should fail as an invalid cluster, not execute
    // injection. It may be a query execution error (bad cluster name) which is fine - the key
    // is no injection.
    mcp_tool_error(body);
}

/// Verifies that the `WWW-Authenticate` challenge on a 401 for an MCP
/// route includes both the Bearer (with `resource_metadata`) and Basic
/// challenges, so OAuth-aware clients (Claude Desktop, ChatGPT remote
/// MCP) can discover the protected resource metadata while existing
/// callers that send Basic still see a usable challenge. This is the
/// half of RFC 9728 that doesn't require an authorization server to be
/// configured — even with no `oidc_issuer` set, the Bearer challenge
/// itself fires (clients then probe the well-known URI and get a 404,
/// which is the documented fallback path).
#[mz_ore::test]
fn test_mcp_unauth_emits_bearer_and_basic_challenges() {
    // An OIDC listener is the authenticator kind that advertises OAuth
    // (see `McpOAuthDiscovery`); an unauthenticated MCP request on it 401s
    // with both the Bearer and Basic challenges. (A `None` listener would
    // default to anonymous_http_user and never challenge.) `with_oidc_auth`
    // must precede `with_mcp_routes` because it replaces the listener config.
    let server = test_util::TestHarness::default()
        .with_oidc_auth(None, None, None, None)
        .with_mcp_routes(true, true)
        .with_mcp_unified_route()
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string())
        .start_blocking();

    for endpoint in ["/api/mcp/agent", "/api/mcp/developer", "/api/mcp"] {
        let url = format!("http://{}{endpoint}", server.http_local_addr());
        let res = Client::new()
            .post(&url)
            .header("Content-Type", "application/json")
            .body(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#)
            .send()
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::UNAUTHORIZED,
            "MCP {endpoint} without auth should 401",
        );
        let challenges: Vec<String> = res
            .headers()
            .get_all(http::header::WWW_AUTHENTICATE)
            .iter()
            .map(|v| v.to_str().unwrap().to_string())
            .collect();
        assert!(
            challenges.iter().any(|c| c.starts_with("Bearer ")
                && c.contains("resource_metadata=")
                && c.contains("/.well-known/oauth-protected-resource")
                && c.contains("scope=\"mcp.read\"")),
            "expected a Bearer challenge with resource_metadata AND scope on {endpoint}, got: {challenges:?}",
        );
        assert!(
            challenges.iter().any(|c| c.starts_with("Basic ")),
            "expected a Basic challenge alongside Bearer so curl/legacy callers \
             still see a usable challenge, got: {challenges:?}",
        );
    }
}

/// MCP routes on a `Password`-authenticator listener must NOT advertise
/// OAuth — discovery is scoped to `Oidc` listeners by
/// [`oauth_metadata::McpOAuthDiscovery::for_authenticator`]. Regression
/// guard for the seam: even with MCP routes enabled, a Password listener
/// emits only `Basic` on a 401 and 404s the well-known discovery URI.
#[mz_ore::test]
fn test_mcp_unauth_on_password_listener_does_not_advertise_oauth() {
    let server = test_util::TestHarness::default()
        .with_password_auth(Password("mz_system_password".to_string()))
        .with_mcp_routes(true, true)
        .with_mcp_unified_route()
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string())
        .with_system_parameter_default(
            "oidc_issuer".to_string(),
            "https://issuer.test.example.com".to_string(),
        )
        .start_blocking();

    for endpoint in ["/api/mcp/agent", "/api/mcp/developer", "/api/mcp"] {
        let res = Client::new()
            .post(&format!("http://{}{endpoint}", server.http_local_addr()))
            .header("Content-Type", "application/json")
            .body(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#)
            .send()
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        let challenges: Vec<String> = res
            .headers()
            .get_all(http::header::WWW_AUTHENTICATE)
            .iter()
            .map(|v| v.to_str().unwrap().to_string())
            .collect();
        assert!(
            challenges.iter().any(|c| c.starts_with("Basic ")),
            "Password listener should still emit Basic on {endpoint}: {challenges:?}",
        );
        assert!(
            !challenges.iter().any(|c| c.starts_with("Bearer ")),
            "Password listener MUST NOT advertise OAuth on {endpoint}: {challenges:?}",
        );
    }

    // The discovery endpoint must 404 on a Password listener even though
    // `oidc_issuer` is set — there is no OAuth flow this listener honours.
    let res = Client::new()
        .get(&format!(
            "http://{}/.well-known/oauth-protected-resource",
            server.http_local_addr()
        ))
        .send()
        .unwrap();
    assert_eq!(
        res.status(),
        StatusCode::NOT_FOUND,
        "discovery doc must not be published on a Password listener",
    );
}

/// The SQL HTTP layer must NOT gain the Bearer challenge — only MCP
/// routes opt into OAuth discovery. Regression guard so we don't
/// accidentally widen the OAuth surface to the rest of the HTTP server.
#[mz_ore::test]
fn test_sql_http_unauth_keeps_only_basic_challenge() {
    let server = test_util::TestHarness::default()
        .with_password_auth(Password("mz_system_password".to_string()))
        .start_blocking();

    // `/` triggers the WWW-Authenticate path (see auth_middleware) so we
    // get a 401 with the challenge header.
    let res = Client::new()
        .get(&format!("http://{}/", server.http_local_addr()))
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    let challenges: Vec<String> = res
        .headers()
        .get_all(http::header::WWW_AUTHENTICATE)
        .iter()
        .map(|v| v.to_str().unwrap().to_string())
        .collect();
    assert!(
        challenges.iter().any(|c| c.starts_with("Basic ")),
        "SQL HTTP layer should still emit Basic challenge: {challenges:?}",
    );
    assert!(
        !challenges.iter().any(|c| c.starts_with("Bearer ")),
        "SQL HTTP layer must NOT advertise OAuth: {challenges:?}",
    );
}

/// The well-known protected resource metadata document is public (no
/// auth) and returns the configured authorization server when
/// `oidc_issuer` is set. Pinning the JSON shape protects MCP clients
/// from accidental contract drift.
///
/// Uses `with_oidc_auth` because the discovery handler only publishes on
/// an OIDC listener — the one authenticator kind that validates bearer
/// tokens against `oidc_issuer` (see `McpOAuthDiscovery`). The listener
/// never validates a token in this test, so no live IdP is needed.
#[mz_ore::test]
fn test_oauth_protected_resource_metadata_advertises_issuer() {
    let server = test_util::TestHarness::default()
        .with_oidc_auth(None, None, None, None)
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default(
            "oidc_issuer".to_string(),
            "https://issuer.test.example.com".to_string(),
        )
        .start_blocking();

    let res = Client::new()
        .get(&format!(
            "http://{}/.well-known/oauth-protected-resource",
            server.http_local_addr()
        ))
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().unwrap();

    // `resource` is built from the request host and must point at the
    // MCP path prefix — clients use this as the `aud` value in their
    // RFC 8707 resource indicator.
    let resource = body["resource"].as_str().expect("resource is a string");
    assert!(
        resource.ends_with("/api/mcp"),
        "resource should point at /api/mcp prefix, got: {resource}",
    );

    let authorization_servers: Vec<String> = body["authorization_servers"]
        .as_array()
        .expect("authorization_servers is an array")
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        authorization_servers,
        vec!["https://issuer.test.example.com".to_string()],
        "should advertise the configured oidc_issuer verbatim",
    );

    let bearer_methods: Vec<String> = body["bearer_methods_supported"]
        .as_array()
        .expect("bearer_methods_supported is an array")
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        bearer_methods,
        vec!["header".to_string()],
        "we only accept the Authorization header, not a query param",
    );

    let scopes_supported: Vec<String> = body["scopes_supported"]
        .as_array()
        .expect("scopes_supported is an array")
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        scopes_supported,
        vec!["mcp.read".to_string()],
        "should advertise the mcp.read scope so clients know what to request",
    );
}

/// Path-suffixed well-known URIs (RFC 9728 §3.1) MUST serve the same
/// document as the bare well-known URI. Strict clients look these up
/// first based on the resource path; if they 404 here, those clients
/// never make it to the working bare URI.
#[mz_ore::test]
fn test_oauth_protected_resource_metadata_path_suffixed_aliases() {
    let server = test_util::TestHarness::default()
        .with_oidc_auth(None, None, None, None)
        .with_mcp_routes(true, true)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string())
        .with_system_parameter_default(
            "oidc_issuer".to_string(),
            "https://issuer.test.example.com".to_string(),
        )
        .start_blocking();

    for suffix in [
        "/.well-known/oauth-protected-resource",
        "/.well-known/oauth-protected-resource/api/mcp",
        "/.well-known/oauth-protected-resource/api/mcp/agent",
        "/.well-known/oauth-protected-resource/api/mcp/developer",
    ] {
        let res = Client::new()
            .get(&format!("http://{}{suffix}", server.http_local_addr()))
            .send()
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK, "expected 200 at {suffix}");
        let body: serde_json::Value = res.json().unwrap();
        let authorization_servers: Vec<String> = body["authorization_servers"]
            .as_array()
            .expect("authorization_servers is an array")
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            authorization_servers,
            vec!["https://issuer.test.example.com".to_string()],
            "every URI must serve the same metadata document",
        );
    }

    // RFC 9728 §3.3: clients reject a document whose `resource` differs from
    // the URL they built the well-known URI from.
    let res = Client::new()
        .get(&format!(
            "http://{}/.well-known/oauth-protected-resource/api/mcp",
            server.http_local_addr()
        ))
        .send()
        .unwrap();
    let body: serde_json::Value = res.json().unwrap();
    let resource = body["resource"].as_str().expect("resource is a string");
    let path = url::Url::parse(resource)
        .expect("resource is a URL")
        .path()
        .to_string();
    assert_eq!(path, "/api/mcp", "unexpected resource {resource}");
}

/// An `oidc_issuer` value that does not parse as a URL must NOT be
/// published verbatim — RFC 9728 §3 requires entries in
/// `authorization_servers` to be valid URLs, and publishing garbage
/// would steer every client into an unrecoverable error on their next
/// discovery hop. The honest response is a 503 plus a server-side
/// warning so operators can see and fix the misconfiguration.
#[mz_ore::test]
fn test_oauth_protected_resource_metadata_rejects_invalid_issuer() {
    let server = test_util::TestHarness::default()
        .with_oidc_auth(None, None, None, None)
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default(
            "oidc_issuer".to_string(),
            // Whitespace + missing scheme: not a valid URI per `http::Uri`.
            "not a url".to_string(),
        )
        .start_blocking();

    let res = Client::new()
        .get(&format!(
            "http://{}/.well-known/oauth-protected-resource",
            server.http_local_addr()
        ))
        .send()
        .unwrap();
    assert_eq!(
        res.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "invalid oidc_issuer must surface as 503, not a published malformed doc",
    );
}

/// When no `oidc_issuer` is configured on a listener that *does*
/// validate tokens, the endpoint MUST 404. RFC 9728 requires
/// `authorization_servers` to be non-empty, and returning an honest
/// 404 lets clients fall back to whatever else they support instead of
/// being misled by a half-baked document.
#[mz_ore::test]
fn test_oauth_protected_resource_metadata_404_when_no_issuer() {
    let server = test_util::TestHarness::default()
        .with_oidc_auth(None, None, None, None)
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .start_blocking();

    let res = Client::new()
        .get(&format!(
            "http://{}/.well-known/oauth-protected-resource",
            server.http_local_addr()
        ))
        .send()
        .unwrap();
    assert_eq!(
        res.status(),
        StatusCode::NOT_FOUND,
        "no oidc_issuer => 404, not an empty metadata doc",
    );
}

/// End-to-end discovery flow: an unauthenticated MCP request emits a
/// 401 with a `resource_metadata` URL on the same host as the request,
/// and the discovery document at that path resolves to a 200 with the
/// configured issuer. Pinning the sequence guards against any one
/// piece being broken in a way the per-piece tests would miss.
///
/// The published `resource_metadata` URL uses the `https` scheme even
/// though the test listener is plain HTTP (we always advertise `https`;
/// see `oauth_metadata::PUBLISHED_SCHEME`), so we extract the path
/// suffix and re-issue the GET against the actual local HTTP listener.
#[mz_ore::test]
fn test_oauth_protected_resource_metadata_end_to_end_flow() {
    let server = test_util::TestHarness::default()
        .with_oidc_auth(None, None, None, None)
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default(
            "oidc_issuer".to_string(),
            "https://issuer.test.example.com".to_string(),
        )
        .start_blocking();

    let local_addr = server.http_local_addr();
    let mcp_res = Client::new()
        .post(&format!("http://{local_addr}/api/mcp/agent"))
        .header("Content-Type", "application/json")
        .body(r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#)
        .send()
        .unwrap();
    assert_eq!(mcp_res.status(), StatusCode::UNAUTHORIZED);

    let bearer_challenge = mcp_res
        .headers()
        .get_all(http::header::WWW_AUTHENTICATE)
        .iter()
        .map(|v| v.to_str().unwrap().to_string())
        .find(|c| c.starts_with("Bearer "))
        .expect("a Bearer WWW-Authenticate challenge");
    let advertised_url = bearer_challenge
        .split(',')
        .find_map(|part| {
            part.trim()
                .strip_prefix("resource_metadata=\"")
                .and_then(|s| s.strip_suffix('"'))
        })
        .expect("resource_metadata parameter in Bearer challenge");
    assert!(
        advertised_url.starts_with("https://"),
        "discovery URL must always be https: {advertised_url}",
    );

    let path_suffix = advertised_url
        .splitn(4, '/')
        .nth(3)
        .expect("path on the advertised URL");
    let discovery_res = Client::new()
        .get(&format!("http://{local_addr}/{path_suffix}"))
        .send()
        .unwrap();
    assert_eq!(discovery_res.status(), StatusCode::OK);
    let body: serde_json::Value = discovery_res.json().unwrap();
    assert_eq!(
        body["authorization_servers"]
            .as_array()
            .and_then(|a| a.first())
            .and_then(|v| v.as_str()),
        Some("https://issuer.test.example.com"),
    );
}

/// A `None`-authenticator listener (anonymous_http_user) MUST 404 even
/// if an `oidc_issuer` is configured: publishing on a listener that
/// never validates tokens would mislead clients into a flow they cannot
/// complete.
#[mz_ore::test]
fn test_oauth_protected_resource_metadata_404_on_no_auth_listener() {
    let server = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default(
            "oidc_issuer".to_string(),
            "https://issuer.test.example.com".to_string(),
        )
        .start_blocking();

    let res = Client::new()
        .get(&format!(
            "http://{}/.well-known/oauth-protected-resource",
            server.http_local_addr()
        ))
        .send()
        .unwrap();
    assert_eq!(
        res.status(),
        StatusCode::NOT_FOUND,
        "None-authenticator listener must not publish OAuth metadata even with oidc_issuer set",
    );
}

/// Verifies that MCP requests update the Prometheus counters and that
/// tool calls record a histogram observation.
#[mz_ore::test]
fn test_mcp_metrics() {
    let server = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_mcp_unified_route()
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default("enable_mcp_unified".to_string(), "true".to_string())
        .start_blocking();

    let agents_url = format!("http://{}/api/mcp/agent", server.http_local_addr());
    let unified_url = format!("http://{}/api/mcp", server.http_local_addr());

    // Exercise three distinct request shapes:
    //   1. `initialize`: succeeds.
    //   2. `tools/list`: succeeds.
    //   3. `tools/call` for `read_data_product` with a nonexistent name: the request itself
    //      completes with an MCP error (`DataProductNotFound`), which both `requests_total` and
    //      `tool_calls_total` should reflect via the status label.
    //   4. `tools/call` on `/api/mcp` with the old name `get_data_products`: recorded under the
    //      `unified` endpoint label and the route's own tool name, `list_data_products`.

    let (status, _) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "metrics-test", "version": "0"}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);

    let (status, _) = mcp_post(
        &agents_url,
        serde_json::json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
    );
    assert_eq!(status, StatusCode::OK);

    let (status, _) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "read_data_product",
                "arguments": {"name": "nonexistent_product"}
            }
        }),
    );
    assert_eq!(status, StatusCode::OK);

    let (status, _) = mcp_post(
        &unified_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "get_data_products"}
        }),
    );
    assert_eq!(status, StatusCode::OK);

    // Helper: look up a counter value by exact (endpoint, method/tool, status)
    // label combination. Panics with a helpful message if not found, so test
    // failures point at the missing label set rather than a generic `None`.
    fn find_counter(
        gathered: &[prometheus::proto::MetricFamily],
        metric_name: &str,
        labels: &[(&str, &str)],
    ) -> f64 {
        let family = gathered
            .iter()
            .find(|m| m.name() == metric_name)
            .unwrap_or_else(|| panic!("metric family {} should be present", metric_name));
        for metric in family.get_metric() {
            let matches_all = labels.iter().all(|(name, want)| {
                metric
                    .get_label()
                    .iter()
                    .any(|l| l.name() == *name && l.value() == *want)
            });
            if matches_all {
                return metric.get_counter().value();
            }
        }
        panic!(
            "no {} entry matching labels {:?} in {:?}",
            metric_name,
            labels,
            family
                .get_metric()
                .iter()
                .map(|m| m
                    .get_label()
                    .iter()
                    .map(|l| (l.name().to_string(), l.value().to_string()))
                    .collect::<Vec<_>>())
                .collect::<Vec<_>>()
        );
    }

    let gathered = server.metrics_registry().gather();

    // requests_total: one entry per (endpoint, method, status). The
    // tools/call request failed at the tool level, so its status label is
    // the McpRequestError error_type, not "ok".
    assert_eq!(
        find_counter(
            &gathered,
            "mz_mcp_requests_total",
            &[
                ("endpoint_type", "agent"),
                ("method", "initialize"),
                ("status", "ok"),
            ],
        ),
        1.0,
    );
    assert_eq!(
        find_counter(
            &gathered,
            "mz_mcp_requests_total",
            &[
                ("endpoint_type", "agent"),
                ("method", "tools/list"),
                ("status", "ok"),
            ],
        ),
        1.0,
    );
    assert_eq!(
        find_counter(
            &gathered,
            "mz_mcp_requests_total",
            &[
                ("endpoint_type", "agent"),
                ("method", "tools/call"),
                ("status", "DataProductNotFound"),
            ],
        ),
        1.0,
    );

    // tool_calls_total: one entry per (endpoint, tool_name, status).
    assert_eq!(
        find_counter(
            &gathered,
            "mz_mcp_tool_calls_total",
            &[
                ("endpoint_type", "agent"),
                ("tool_name", "read_data_product"),
                ("status", "DataProductNotFound"),
            ],
        ),
        1.0,
    );

    assert_eq!(
        find_counter(
            &gathered,
            "mz_mcp_requests_total",
            &[
                ("endpoint_type", "unified"),
                ("method", "tools/call"),
                ("status", "ok"),
            ],
        ),
        1.0,
    );
    assert_eq!(
        find_counter(
            &gathered,
            "mz_mcp_tool_calls_total",
            &[
                ("endpoint_type", "unified"),
                ("tool_name", "list_data_products"),
                ("status", "ok"),
            ],
        ),
        1.0,
    );

    // tool_call_duration_seconds: each tools/call above produces one
    // histogram observation.
    let duration = gathered
        .iter()
        .find(|m| m.name() == "mz_mcp_tool_call_duration_seconds")
        .expect("mz_mcp_tool_call_duration_seconds should be present");
    let total_samples: u64 = duration
        .get_metric()
        .iter()
        .map(|m| m.get_histogram().get_sample_count())
        .sum();
    assert_eq!(
        total_samples, 2,
        "tool_call_duration_seconds should record exactly 2 samples",
    );
}

/// Tests runtime toggling of MCP feature flags.
#[mz_ore::test]
fn test_mcp_agent_runtime_flag_toggle() {
    let server = test_util::TestHarness::default()
        .with_mcp_routes(true, true)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .with_system_parameter_default("enable_mcp_developer".to_string(), "true".to_string())
        .start_blocking();

    let agents_url = format!("http://{}/api/mcp/agent", server.http_local_addr());
    let developer_url = format!("http://{}/api/mcp/developer", server.http_local_addr());

    let tools_list = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/list"
    });

    // Both endpoints should be enabled (feature flags set to true via system parameter defaults).
    let (status, _) = mcp_post(&agents_url, tools_list.clone());
    assert_eq!(status, StatusCode::OK);
    let (status, _) = mcp_post(&developer_url, tools_list.clone());
    assert_eq!(status, StatusCode::OK);

    // Disable MCP agent at runtime.
    server.disable_feature_flags(&["enable_mcp_agent"]);

    let res = Client::new()
        .post(&agents_url)
        .json(&tools_list)
        .send()
        .unwrap();
    assert_eq!(
        res.status(),
        reqwest::StatusCode::SERVICE_UNAVAILABLE,
        "agent should return 503 after disabling"
    );

    // Developer should still work.
    let (status, _) = mcp_post(&developer_url, tools_list.clone());
    assert_eq!(status, StatusCode::OK, "developer should still be enabled");

    // Re-enable MCP agent.
    server.enable_feature_flags(&["enable_mcp_agent"]);
    let (status, _) = mcp_post(&agents_url, tools_list.clone());
    assert_eq!(
        status,
        StatusCode::OK,
        "agent should work again after re-enabling"
    );

    // Test query tool toggling: enabled by default.
    let query_call = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "query",
            "arguments": {"cluster": "quickstart", "sql_query": "SELECT 1"}
        }
    });
    let (status, body) = mcp_post(&agents_url, query_call.clone());
    assert_eq!(status, StatusCode::OK);
    assert!(
        body["error"].is_null(),
        "query tool should be enabled by default"
    );
    let result_text = body["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        result_text.contains("1"),
        "query should return result with 1"
    );

    // Disable query tool at runtime.
    server.disable_feature_flags(&["enable_mcp_agent_query_tool"]);

    let (status, body) = mcp_post(&agents_url, query_call.clone());
    assert_eq!(status, StatusCode::OK);
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("query tool is not available"),
        "query tool should be disabled after disabling"
    );

    // Re-enable query tool.
    server.enable_feature_flags(&["enable_mcp_agent_query_tool"]);
    let (status, body) = mcp_post(&agents_url, query_call.clone());
    assert_eq!(status, StatusCode::OK);
    assert!(
        body["error"].is_null(),
        "query tool should work after re-enabling"
    );
    let result_text = body["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        result_text.contains("1"),
        "query should return result with 1 after re-enabling"
    );
}

/// Tests that the MCP agent endpoint respects RBAC: data products are visible
/// to any user with SELECT on the view. Cluster USAGE is not required for
/// discovery: a materialized view the role cannot reach the cluster of appears
/// with a NULL cluster.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_mcp_agent_rbac() {
    let server = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .start_blocking();

    let agents_url = format!("http://{}/api/mcp/agent", server.http_local_addr());

    let mut super_user = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();

    // Create the HTTP default user with basic system/database/schema privileges
    // but NO object-level grants yet.
    super_user
        .batch_execute(&format!("CREATE ROLE {}", HTTP_DEFAULT_USER.name))
        .unwrap();
    super_user
        .batch_execute(&format!(
            "GRANT ALL PRIVILEGES ON SYSTEM TO {}",
            HTTP_DEFAULT_USER.name
        ))
        .unwrap();
    super_user
        .batch_execute(&format!(
            "GRANT ALL PRIVILEGES ON DATABASE materialize TO {}",
            HTTP_DEFAULT_USER.name
        ))
        .unwrap();
    super_user
        .batch_execute(&format!(
            "GRANT ALL PRIVILEGES ON SCHEMA materialize.public TO {}",
            HTTP_DEFAULT_USER.name
        ))
        .unwrap();

    // Create a data product: a materialized view (no index or comment required).
    super_user
        .batch_execute("CREATE MATERIALIZED VIEW rbac_product IN CLUSTER quickstart AS SELECT 1::int AS id, 'secret'::text AS payload")
        .unwrap();

    let get_products = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "get_data_products", "arguments": {}}
    });

    let products_visible = |body: &serde_json::Value| -> bool {
        let text = body["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("[]");
        let products: serde_json::Value =
            serde_json::from_str(text).unwrap_or(serde_json::json!([]));
        products
            .as_array()
            .map(|arr| {
                arr.iter().any(|p| {
                    p.as_array()
                        .map(|row| row[0].as_str().unwrap_or("").contains("rbac_product"))
                        .unwrap_or(false)
                })
            })
            .unwrap_or(false)
    };

    // 1. No SELECT → product NOT visible.
    let (status, body) = mcp_post(&agents_url, get_products.clone());
    assert_eq!(status, StatusCode::OK);
    assert!(
        !products_visible(&body),
        "product should not be visible with no privileges"
    );

    // 2. Grant SELECT on view → product NOW visible (no index or cluster USAGE needed).
    super_user
        .batch_execute(&format!(
            "GRANT SELECT ON rbac_product TO {}",
            HTTP_DEFAULT_USER.name
        ))
        .unwrap();
    let (status, body) = mcp_post(&agents_url, get_products.clone());
    assert_eq!(status, StatusCode::OK);
    assert!(
        products_visible(&body),
        "product should be visible with just SELECT (no index required)"
    );

    // Capture the fully-qualified product name for subsequent tests.
    let text = body["result"]["content"][0]["text"].as_str().unwrap();
    let products: serde_json::Value = serde_json::from_str(text).unwrap();
    let product_name = products
        .as_array()
        .unwrap()
        .iter()
        .find(|p| {
            p.as_array()
                .map(|row| row[0].as_str().unwrap_or("").contains("rbac_product"))
                .unwrap_or(false)
        })
        .unwrap()
        .as_array()
        .unwrap()[0]
        .as_str()
        .unwrap()
        .to_string();

    // 3. Revoke SELECT → product disappears.
    super_user
        .batch_execute(&format!(
            "REVOKE SELECT ON rbac_product FROM {}",
            HTTP_DEFAULT_USER.name
        ))
        .unwrap();
    let (status, body) = mcp_post(&agents_url, get_products.clone());
    assert_eq!(status, StatusCode::OK);
    assert!(
        !products_visible(&body),
        "product should disappear after revoking SELECT"
    );

    // 4. read_data_product by name while lacking SELECT → DataProductNotFound.
    let (status, body) = mcp_post(
        &agents_url,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": "read_data_product", "arguments": {"name": product_name}}
        }),
    );
    assert_eq!(status, StatusCode::OK);
    assert!(
        mcp_tool_error(body).contains("Data product not found"),
        "read_data_product should fail with not-found when SELECT is revoked"
    );

    // 5. Re-grant SELECT → visible again.
    super_user
        .batch_execute(&format!(
            "GRANT SELECT ON rbac_product TO {}",
            HTTP_DEFAULT_USER.name
        ))
        .unwrap();
    let (status, body) = mcp_post(&agents_url, get_products.clone());
    assert_eq!(status, StatusCode::OK);
    assert!(
        products_visible(&body),
        "product should reappear after re-granting SELECT"
    );
}

/// A materialized view whose only index sits on a cluster the role cannot use
/// is advertised with a null cluster. `query` must still read it when the
/// agent omits `cluster` (DEX-71).
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_mcp_agent_query_reads_null_cluster_product() {
    let server = test_util::TestHarness::default()
        .with_mcp_routes(true, false)
        .with_system_parameter_default("enable_mcp_agent".to_string(), "true".to_string())
        .start_blocking();

    let agents_url = format!("http://{}/api/mcp/agent", server.http_local_addr());

    let mut super_user = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();
    let user = &HTTP_DEFAULT_USER.name;
    for stmt in [
        format!("CREATE ROLE {user}"),
        format!("GRANT USAGE ON DATABASE materialize TO {user}"),
        format!("GRANT USAGE ON SCHEMA materialize.public TO {user}"),
        "CREATE CLUSTER hidden REPLICAS ()".to_string(),
        "CREATE MATERIALIZED VIEW null_cluster_product IN CLUSTER quickstart AS SELECT 42::int AS id"
            .to_string(),
        "CREATE INDEX null_cluster_product_idx IN CLUSTER hidden ON null_cluster_product (id)"
            .to_string(),
        format!("GRANT SELECT ON null_cluster_product TO {user}"),
    ] {
        super_user.batch_execute(&stmt).unwrap();
    }

    let call = |id: u64, name: &str, arguments: serde_json::Value| {
        mcp_post(
            &agents_url,
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments}
            }),
        )
    };
    let product = "\"materialize\".\"public\".\"null_cluster_product\"";
    let sql_query = format!("SELECT id FROM {product}");

    let (status, body) = call(
        1,
        "get_data_product_details",
        serde_json::json!({"name": product}),
    );
    assert_eq!(status, StatusCode::OK);
    let rows: serde_json::Value =
        serde_json::from_str(body["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    // Column 1 of `mz_mcp_data_product_details` is `cluster`.
    assert!(
        rows[0][1].is_null(),
        "the hidden index cluster should be advertised as null: {rows}"
    );

    for arguments in [
        serde_json::json!({"sql_query": sql_query}),
        serde_json::json!({"cluster": null, "sql_query": sql_query}),
    ] {
        let (status, body) = call(2, "query", arguments.clone());
        assert_eq!(status, StatusCode::OK);
        let text = mcp_tool_text(body);
        assert!(text.contains("42"), "{arguments} returned {text}");
    }

    // `read_data_product` without an override falls back the same way.
    let (status, body) = call(4, "read_data_product", serde_json::json!({"name": product}));
    assert_eq!(status, StatusCode::OK);
    let text = mcp_tool_text(body);
    assert!(text.contains("42"), "read_data_product returned {text}");

    let (status, body) = call(
        3,
        "query",
        serde_json::json!({"cluster": "hidden", "sql_query": sql_query}),
    );
    assert_eq!(status, StatusCode::OK);
    let error = mcp_tool_error(body);
    assert!(
        error.contains("permission denied"),
        "naming the hidden cluster should be refused: {error}"
    );
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn test_inject_audit_events() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut pg_client = server.connect(postgres::NoTls).unwrap();

    // Inject two audit events via the HTTP API.
    let http_client = Client::new();
    let url = Url::parse(&format!(
        "http://{}/api/catalog/inject-audit-events",
        server.internal_http_local_addr()
    ))
    .unwrap();
    let res = http_client
        .post(url)
        .json(&serde_json::json!([
            {
                "event_type": "create",
                "object_type": "table",
                "details": {"IdNameV1": {"id": "u1", "name": "injected_table"}},
                "user": "mz_system"
            },
            {
                "event_type": "drop",
                "object_type": "table",
                "details": {"IdNameV1": {"id": "u1", "name": "injected_table"}},
                "user": null
            }
        ]))
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // Verify the injected events are the last two audit events.
    let rows = pg_client
        .query(
            "SELECT event_type, object_type, details->>'name' as name, occurred_at
             FROM mz_audit_events
             ORDER BY id DESC LIMIT 2",
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, String>("event_type"), "drop");
    assert_eq!(rows[0].get::<_, String>("object_type"), "table");
    assert_eq!(rows[0].get::<_, String>("name"), "injected_table");
    assert_eq!(rows[1].get::<_, String>("event_type"), "create");
    assert_eq!(rows[1].get::<_, String>("object_type"), "table");
    assert_eq!(rows[1].get::<_, String>("name"), "injected_table");
    let drop_ts: DateTime<Utc> = rows[0].get("occurred_at");
    let create_ts: DateTime<Utc> = rows[1].get("occurred_at");
    assert_eq!(drop_ts, create_ts);
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn test_inject_audit_events_malformed() {
    let server = test_util::TestHarness::default().start_blocking();

    let http_client = Client::new();
    let url = Url::parse(&format!(
        "http://{}/api/catalog/inject-audit-events",
        server.internal_http_local_addr()
    ))
    .unwrap();

    // Missing required fields.
    let res = http_client
        .post(url.clone())
        .json(&serde_json::json!([
            {
                "event_type": "create"
            }
        ]))
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // Invalid event_type value.
    let res = http_client
        .post(url.clone())
        .json(&serde_json::json!([
            {
                "event_type": "bogus",
                "object_type": "table",
                "details": {"IdNameV1": {"id": "u1", "name": "t"}},
                "user": null
            }
        ]))
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // Not valid JSON at all.
    let res = http_client
        .post(url)
        .header("content-type", "application/json")
        .body("not json")
        .send()
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

// Dropping queued write responses during shutdown must not panic in a destructor.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_shutdown_with_inflight_writes() {
    for round in 0..3 {
        let server = test_util::TestHarness::default().start_blocking();
        {
            let mut client = server.connect(postgres::NoTls).unwrap();
            client.batch_execute("CREATE TABLE t (a int)").unwrap();
        }

        let stop = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let pg_config = server.pg_config();
            let stop = Arc::clone(&stop);
            handles.push(thread::spawn(move || {
                let Ok(mut client) = pg_config.connect(postgres::NoTls) else {
                    return;
                };
                while !stop.load(Ordering::Relaxed) {
                    if client.batch_execute("INSERT INTO t VALUES (1)").is_err() {
                        return;
                    }
                }
            }));
        }

        thread::sleep(Duration::from_millis(500));
        drop(server);

        stop.store(true, Ordering::Relaxed);
        for handle in handles {
            let _ = handle.join();
        }
        tracing::info!("round {round} survived");
    }
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_startup_only_system_var_warns() {
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    let (tx, mut rx) = futures::channel::mpsc::unbounded();
    let mut client = server
        .pg_config_internal()
        .notice_callback(move |notice| tx.unbounded_send(notice).expect("send notice"))
        .connect(postgres::NoTls)
        .unwrap();

    const WARNING: &str = "only take effect when environmentd restarts";
    let drain = |rx: &mut futures::channel::mpsc::UnboundedReceiver<_>| -> Vec<String> {
        std::iter::from_fn(|| rx.try_recv().ok())
            .map(|notice: postgres::error::DbError| notice.message().to_string())
            .collect()
    };

    for stmt in [
        "ALTER SYSTEM SET max_concurrent_occ_writes = 17",
        "ALTER SYSTEM RESET max_concurrent_occ_writes",
    ] {
        client.batch_execute(stmt).unwrap();
        let notices = drain(&mut rx);
        assert!(
            notices.iter().any(|message| message.contains(WARNING)),
            "{stmt} did not warn, notices: {notices:?}"
        );
    }

    // A rejected change must not warn: the catalog value does not move, so a
    // restart would not pick anything new up.
    let err = client
        .batch_execute("ALTER SYSTEM SET max_concurrent_occ_writes = 'not-a-number'")
        .unwrap_err();
    let db_err = err.as_db_error().expect("expected db error");
    assert!(
        db_err
            .message()
            .contains("requires a \"unsigned integer\" value"),
        "unexpected error: {err:?}"
    );
    let notices = drain(&mut rx);
    assert!(
        !notices.iter().any(|message| message.contains(WARNING)),
        "rejected change warned, notices: {notices:?}"
    );

    // Zero permits would block every read-then-write until its statement
    // timeout, so the parameter is constrained to at least 1.
    let err = client
        .batch_execute("ALTER SYSTEM SET max_concurrent_occ_writes = 0")
        .unwrap_err();
    let db_err = err.as_db_error().expect("expected db error");
    assert!(
        db_err
            .message()
            .contains("only supports values in range 1.."),
        "unexpected error: {err:?}"
    );

    client
        .batch_execute("ALTER SYSTEM SET max_concurrent_occ_writes = 17")
        .unwrap();
    let _ = drain(&mut rx);
    client.batch_execute("ALTER SYSTEM RESET ALL").unwrap();
    let notices = drain(&mut rx);
    assert!(
        notices.iter().any(|message| message.contains(WARNING)),
        "RESET ALL did not warn, notices: {notices:?}"
    );

    client.batch_execute("ALTER SYSTEM RESET ALL").unwrap();
    let notices = drain(&mut rx);
    assert!(
        !notices.iter().any(|message| message.contains(WARNING)),
        "RESET ALL warned without changing anything, notices: {notices:?}"
    );
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_alter_system_session_default_notice() {
    let server = test_util::TestHarness::default().start_blocking();

    let (tx, mut rx) = futures::channel::mpsc::unbounded();
    let mut client = server
        .pg_config_internal()
        .notice_callback(move |notice| tx.unbounded_send(notice).expect("send notice"))
        .connect(postgres::NoTls)
        .unwrap();

    const NOTICE: &str = "this will have no effect on the current session";
    let mut notified = |stmt: &str| -> bool {
        client.batch_execute(stmt).unwrap();
        let notices: Vec<postgres::error::DbError> =
            std::iter::from_fn(|| rx.try_recv().ok()).collect();
        notices
            .iter()
            .any(|notice| notice.message().contains(NOTICE))
    };

    for stmt in [
        "ALTER SYSTEM SET statement_timeout = '2min'",
        "ALTER SYSTEM RESET statement_timeout",
        "ALTER SYSTEM SET statement_logging_default_sample_rate = 0.5",
        "ALTER SYSTEM RESET statement_logging_default_sample_rate",
    ] {
        assert!(notified(stmt), "session default: {stmt} did not notify");
    }
    for stmt in [
        "ALTER SYSTEM SET enable_refresh_every_mvs = true",
        "ALTER SYSTEM RESET enable_refresh_every_mvs",
    ] {
        assert!(!notified(stmt), "system-only var: {stmt} notified");
    }

    for stmt in [
        "ALTER SYSTEM SET statement_timeout = '2min'",
        "ALTER SYSTEM SET statement_logging_default_sample_rate = 0.5",
    ] {
        notified(stmt);
        assert!(
            notified("ALTER SYSTEM RESET ALL"),
            "RESET ALL after {stmt} did not notify"
        );
    }
    assert!(
        !notified("ALTER SYSTEM RESET ALL"),
        "RESET ALL without changes notified"
    );
    notified("ALTER SYSTEM SET enable_refresh_every_mvs = true");
    assert!(
        !notified("ALTER SYSTEM RESET ALL"),
        "RESET ALL of only system-only vars notified"
    );
}

/// The values of `label` across the series of the `family` metric.
fn label_values(registry: &MetricsRegistry, family: &str, label: &str) -> BTreeSet<String> {
    registry
        .gather()
        .into_iter()
        .filter(|f| f.name() == family)
        .flat_map(|f| f.get_metric().to_vec())
        .flat_map(|metric| metric.get_label().to_vec())
        .filter(|pair| pair.name() == label)
        .map(|pair| pair.value().to_string())
        .collect()
}

/// Metric families with a cluster id label, paired with that label's name.
const CLUSTER_LABELED_METRICS: [(&str, &str); 2] = [
    ("mz_time_to_first_row_seconds", "instance_id"),
    ("mz_determine_timestamp", "compute_instance"),
];

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_cluster_labeled_metrics_are_removed_on_cluster_drop() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    client
        .batch_execute("CREATE CLUSTER c REPLICAS (r1 (SIZE 'scale=1,workers=1'))")
        .unwrap();
    client.batch_execute("CREATE TABLE t (a int)").unwrap();
    client.batch_execute("INSERT INTO t VALUES (1)").unwrap();
    client
        .batch_execute("CREATE INDEX t_idx IN CLUSTER c ON t (a)")
        .unwrap();
    let cluster_id: String = client
        .query_one("SELECT id FROM mz_clusters WHERE name = 'c'", &[])
        .unwrap()
        .get(0);

    // A peek served by the index on `c` records series labeled with its id.
    client.batch_execute("SET cluster = c").unwrap();
    client.query("SELECT * FROM t", &[]).unwrap();
    for (family, label) in CLUSTER_LABELED_METRICS {
        assert!(
            label_values(server.metrics_registry(), family, label).contains(&cluster_id),
            "peek on {cluster_id} recorded no {family} series"
        );
    }

    // DROP CLUSTER applies its catalog implications, the metrics sweep among
    // them, before it responds, so the series are gone once it returns.
    client.batch_execute("SET cluster = quickstart").unwrap();
    client.batch_execute("DROP CLUSTER c CASCADE").unwrap();
    for (family, label) in CLUSTER_LABELED_METRICS {
        assert!(
            !label_values(server.metrics_registry(), family, label).contains(&cluster_id),
            "{family} still has a {cluster_id} series after DROP CLUSTER"
        );
    }
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_cluster_labeled_metrics_are_removed_at_zero_replicas() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    client
        .batch_execute("CREATE CLUSTER c SIZE 'scale=1,workers=1'")
        .unwrap();
    client.batch_execute("CREATE TABLE t (a int)").unwrap();
    client.batch_execute("INSERT INTO t VALUES (1)").unwrap();
    client
        .batch_execute("CREATE INDEX t_idx IN CLUSTER c ON t (a)")
        .unwrap();
    let cluster_id: String = client
        .query_one("SELECT id FROM mz_clusters WHERE name = 'c'", &[])
        .unwrap()
        .get(0);
    client.batch_execute("SET cluster = c").unwrap();
    client.query("SELECT * FROM t", &[]).unwrap();
    for (family, label) in CLUSTER_LABELED_METRICS {
        assert!(
            label_values(server.metrics_registry(), family, label).contains(&cluster_id),
            "peek on {cluster_id} recorded no {family} series"
        );
    }

    // Losing the last replica sweeps the cluster's series like a drop does.
    // Unlike DROP CLUSTER, a managed cluster's replication factor change
    // applies its replica drop in a later coordinator stage, after the
    // statement has responded, so the sweep has to be waited for.
    client
        .batch_execute("ALTER CLUSTER c SET (REPLICATION FACTOR 0)")
        .unwrap();
    Retry::default()
        .max_duration(Duration::from_secs(30))
        .retry(|_| {
            for (family, label) in CLUSTER_LABELED_METRICS {
                if label_values(server.metrics_registry(), family, label).contains(&cluster_id) {
                    return Err(format!(
                        "{family} still has a {cluster_id} series at zero replicas"
                    ));
                }
            }
            Ok(())
        })
        .unwrap();

    client
        .batch_execute("ALTER CLUSTER c SET (REPLICATION FACTOR 1)")
        .unwrap();
    Retry::default()
        .max_duration(Duration::from_secs(30))
        .retry(|_| client.query("SELECT * FROM t", &[]).map(|_| ()))
        .unwrap();
    for (family, label) in CLUSTER_LABELED_METRICS {
        assert!(
            label_values(server.metrics_registry(), family, label).contains(&cluster_id),
            "peek after scaling back up recorded no {family} series"
        );
    }
}

/// With `--unsafe-pinned-plans-dir`, indexes and materialized views run their
/// pinned plans after a restart, even when the optimizer would now plan them
/// differently. Here the difference is an index on `t1` created after the
/// items, which replanning at boot picks up.
///
/// Within one build, items are only replanned at boot when the optimizer
/// features differ from their cached plans', so the restart changes
/// `persist_fast_path_limit`, which affects no index or materialized view
/// plan. The `control` view, whose pin is made unreadable, checks that the
/// restart replanned: otherwise the pinned items would keep their plans
/// regardless. It is also the only fallback to a fresh plan.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_pinned_plans_dir() {
    let data_dir = tempfile::tempdir().unwrap();
    let pins_dir = tempfile::tempdir().unwrap();
    let harness = test_util::TestHarness::default()
        .unsafe_mode()
        .data_directory(data_dir.path())
        .with_pinned_plans_dir(pins_dir.path());
    let join = "SELECT t1.a FROM t1 JOIN t2 ON t1.a = t2.a";
    let global_id = |client: &mut postgres::Client, name: &str| -> String {
        client
            .query_one(
                "SELECT g.global_id
                 FROM mz_internal.mz_object_global_ids g JOIN mz_objects o ON g.id = o.id
                 WHERE o.name = $1",
                &[&name],
            )
            .unwrap()
            .get(0)
    };
    let explain = |client: &mut postgres::Client, item: &str| -> String {
        client
            .query_one(&format!("EXPLAIN PHYSICAL PLAN FOR {item}"), &[])
            .unwrap()
            .get(0)
    };
    let pin_file = |id: &str| pins_dir.path().join(format!("{id}.json"));
    let fallbacks = |server: &test_util::TestServerWithRuntime| {
        test_util::get_counter_value(
            server.metrics_registry(),
            "mz_pinned_plan_fallbacks_total",
            &[],
        )
    };

    let (mv, idx, control) = {
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        for statement in [
            "CREATE TABLE t1 (a int)",
            "CREATE TABLE t2 (a int)",
            "CREATE TABLE t3 (a int)",
            "INSERT INTO t1 VALUES (1), (2)",
            "INSERT INTO t2 VALUES (2)",
            &format!("CREATE MATERIALIZED VIEW mv AS {join}"),
            &format!("CREATE MATERIALIZED VIEW control AS {join}"),
            &format!("CREATE VIEW v AS {join}"),
            "CREATE INDEX idx ON v (a)",
            "CREATE MATERIALIZED VIEW builtin_mv AS SELECT count(*) FROM mz_tables",
            "CREATE MATERIALIZED VIEW builtin_relation_mv AS SELECT name FROM mz_timezone_names",
            "CREATE MATERIALIZED VIEW unstable_mv AS \
             SELECT mz_catalog.has_role(NULL::oid, 1::oid, 'USAGE')",
            "CREATE INDEX t1_a ON t1 (a)",
            // A chain this long nests the pin far deeper than `serde_json`
            // reads by default. It reads a table of its own so that no other
            // plan here imports it.
            &format!(
                "CREATE INDEX deep_idx ON t3 (({}))",
                vec!["a"; 500].join(" + ")
            ),
        ] {
            client.batch_execute(statement).unwrap();
        }
        let mv = global_id(&mut client, "mv");
        let idx = global_id(&mut client, "idx");
        let control = global_id(&mut client, "control");
        assert!(pin_file(&mv).exists(), "creating {mv} pinned it");
        assert!(pin_file(&idx).exists(), "creating {idx} pinned it");
        let deep_idx = global_id(&mut client, "deep_idx");
        assert!(
            pin_file(&deep_idx).exists(),
            "creating {deep_idx} pinned it"
        );
        // Refused pins do not count as fallbacks, which the assertion below
        // checks.
        for (name, refusal) in [
            ("builtin_mv", "reads a builtin collection"),
            ("builtin_relation_mv", "depends on a builtin relation"),
            ("unstable_mv", "depends on an unstable builtin"),
        ] {
            let id = global_id(&mut client, name);
            assert!(!pin_file(&id).exists(), "{name} ({id}) {refusal}");
        }
        for (create, name, drop) in [
            (
                "CREATE MATERIALIZED VIEW dropped_mv AS SELECT a FROM t1",
                "dropped_mv",
                "DROP MATERIALIZED VIEW dropped_mv",
            ),
            (
                "CREATE INDEX dropped_idx ON t2 (a)",
                "dropped_idx",
                "DROP INDEX dropped_idx",
            ),
        ] {
            client.batch_execute(create).unwrap();
            let id = global_id(&mut client, name);
            assert!(pin_file(&id).exists(), "creating {name} ({id}) pinned it");
            client.batch_execute(drop).unwrap();
            assert!(
                !pin_file(&id).exists(),
                "dropping {name} ({id}) removed its pin"
            );
        }
        assert_eq!(fallbacks(&server), 0);
        std::fs::write(pin_file(&control), "not a pinned plan").unwrap();
        (mv, idx, control)
    };

    let server = harness
        .with_system_parameter_default("persist_fast_path_limit".into(), "26".into())
        .start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    let plan = explain(&mut client, "MATERIALIZED VIEW control");
    assert!(
        plan.contains("t1_a"),
        "the restart replanned the control, which now uses the newer index:\n{plan}"
    );
    assert_eq!(fallbacks(&server), 1, "only the control fell back");
    let t1_a = global_id(&mut client, "t1_a");
    let repinned: PinnedDataflow = pinned::from_json(&std::fs::read(pin_file(&control)).unwrap())
        .expect("the control's unreadable pin was replaced by a loadable one");
    assert!(
        repinned
            .sink_exports
            .contains_key(&control.parse().unwrap())
            && repinned.index_imports.contains_key(&t1_a.parse().unwrap()),
        "the control's pin is its fresh plan, which reads t1_a"
    );
    for item in ["MATERIALIZED VIEW mv", "INDEX idx"] {
        let plan = explain(&mut client, item);
        assert!(
            !plan.contains("t1_a"),
            "{item} kept its pinned plan, which predates the index:\n{plan}"
        );
    }
    // The catalog's plans above could disagree with what compute runs, so
    // check the dependencies compute reports too. A replanned item would
    // depend on `t1_a`, as the control does.
    let tables = BTreeSet::from([global_id(&mut client, "t1"), global_id(&mut client, "t2")]);
    let mut compute_dependencies = |id: &str| -> BTreeSet<String> {
        Retry::default()
            .retry(|_state| {
                let dependencies: BTreeSet<String> = client
                    .query(
                        "SELECT dependency_id FROM mz_internal.mz_compute_dependencies \
                         WHERE object_id = $1",
                        &[&id],
                    )
                    .map_err(|_| ())?
                    .iter()
                    .map(|row| row.get(0))
                    .collect();
                if dependencies.is_empty() {
                    Err(())
                } else {
                    Ok(dependencies)
                }
            })
            .expect("compute reports the dependencies")
    };
    assert!(
        compute_dependencies(&control).contains(&t1_a),
        "the replanned control reads t1_a in compute"
    );
    for id in [&mv, &idx] {
        assert_eq!(
            compute_dependencies(id),
            tables,
            "{id} runs its pinned plan in compute"
        );
    }
    client.batch_execute("INSERT INTO t2 VALUES (1)").unwrap();
    for (relation, id) in [("mv", &mv), ("v", &idx)] {
        let rows: Vec<i32> = client
            .query(&format!("SELECT a FROM {relation} ORDER BY a"), &[])
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(
            rows,
            [1, 2],
            "{relation} ({id}) runs its pinned plan, including on new input"
        );
    }
}

/// A read-only deployment counts a stored plan it cannot load but leaves the
/// file alone, so the leader it becomes, which restarts with a fresh counter,
/// counts the failure too.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_pinned_plans_read_only() {
    let data_dir = tempfile::tempdir().unwrap();
    let pins_dir = tempfile::tempdir().unwrap();
    let harness = test_util::TestHarness::default()
        .unsafe_mode()
        .data_directory(data_dir.path())
        .with_pinned_plans_dir(pins_dir.path())
        .with_deploy_generation(1);
    let unreadable = "not a pinned plan";

    let leader = harness.clone().start_blocking();
    let mut client = leader.connect(postgres::NoTls).unwrap();
    for statement in [
        "CREATE TABLE t (a int)",
        "CREATE MATERIALIZED VIEW mv AS SELECT a FROM t",
    ] {
        client.batch_execute(statement).unwrap();
    }
    let id: String = client
        .query_one(
            "SELECT g.global_id
             FROM mz_internal.mz_object_global_ids g JOIN mz_objects o ON g.id = o.id
             WHERE o.name = 'mv'",
            &[],
        )
        .unwrap()
        .get(0);
    let pin_file = pins_dir.path().join(format!("{id}.json"));
    std::fs::write(&pin_file, unreadable).unwrap();

    let follower = harness.with_deploy_generation(2).start_blocking();
    Retry::default()
        .max_duration(Duration::from_secs(60))
        .retry(|_state| {
            let fallbacks = test_util::get_counter_value(
                follower.metrics_registry(),
                "mz_pinned_plan_fallbacks_total",
                &[],
            );
            if fallbacks == 1 {
                Ok(())
            } else {
                Err(fallbacks)
            }
        })
        .expect("the read-only deployment counted the unreadable pin");
    assert_eq!(
        std::fs::read_to_string(&pin_file).unwrap(),
        unreadable,
        "the read-only deployment left the pin for the leader"
    );
}

/// After `APPLY REPLACEMENT`, an index on the materialized view keeps its
/// pinned plan, which reads the view's id from before the apply, and serves the
/// replacement's output, including on new input.
///
/// A freshly planned index reads the replacement's id instead, so the id tells
/// the two plans apart. A plan cached from before the apply also reads the old
/// id, so the restart forces a cache miss as `test_pinned_plans_dir` does. The
/// `control` index, on a second view with its own applied replacement and
/// with its pin made unreadable, checks both.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_pinned_plans_survive_apply_replacement() {
    let data_dir = tempfile::tempdir().unwrap();
    let pins_dir = tempfile::tempdir().unwrap();
    let harness = test_util::TestHarness::default()
        .unsafe_mode()
        .data_directory(data_dir.path())
        .with_pinned_plans_dir(pins_dir.path())
        .with_system_parameter_default(
            "enable_replacement_materialized_views".into(),
            "true".into(),
        );
    // The item's ids, oldest first.
    let global_ids = |client: &mut postgres::Client, name: &str| -> Vec<String> {
        let mut ids: Vec<String> = client
            .query(
                "SELECT g.global_id
                 FROM mz_internal.mz_object_global_ids g JOIN mz_objects o ON g.id = o.id
                 WHERE o.name = $1",
                &[&name],
            )
            .unwrap()
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        ids.sort_by_key(|id| id[1..].parse::<u64>().unwrap());
        ids
    };
    let pin_file = |id: &str| pins_dir.path().join(format!("{id}.json"));
    let rows = |client: &mut postgres::Client| -> Vec<(i32, i32)> {
        client
            .query("SELECT a, b FROM tgt ORDER BY a", &[])
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect()
    };

    let (old, index, control, control_new) = {
        let server = harness.clone().start_blocking();
        let mut client = server.connect(postgres::NoTls).unwrap();
        for statement in [
            "CREATE TABLE t (a int, b int)",
            "INSERT INTO t VALUES (1, 1)",
            "CREATE MATERIALIZED VIEW tgt AS SELECT a, b FROM t",
            "CREATE INDEX tgt_i ON tgt (a)",
            "CREATE MATERIALIZED VIEW control_tgt AS SELECT a, b FROM t",
            "CREATE INDEX control ON control_tgt (a)",
            "CREATE REPLACEMENT MATERIALIZED VIEW r FOR tgt AS SELECT a, b + 1 AS b FROM t",
            "CREATE REPLACEMENT MATERIALIZED VIEW control_r FOR control_tgt \
             AS SELECT a, b + 1 AS b FROM t",
            "ALTER MATERIALIZED VIEW control_tgt APPLY REPLACEMENT control_r",
        ] {
            client.batch_execute(statement).unwrap();
        }
        let [old] = <[String; 1]>::try_from(global_ids(&mut client, "tgt")).unwrap();
        client
            .batch_execute("ALTER MATERIALIZED VIEW tgt APPLY REPLACEMENT r")
            .unwrap();
        assert_eq!(rows(&mut client), [(1, 2)]);
        let [_, new] = <[String; 2]>::try_from(global_ids(&mut client, "tgt")).unwrap();
        let [index] = <[String; 1]>::try_from(global_ids(&mut client, "tgt_i")).unwrap();
        let [control] = <[String; 1]>::try_from(global_ids(&mut client, "control")).unwrap();
        let [_, control_new] =
            <[String; 2]>::try_from(global_ids(&mut client, "control_tgt")).unwrap();
        for (name, id) in [("tgt", &new), ("tgt_i", &index)] {
            assert!(
                pin_file(id).exists(),
                "{name} ({id}) keeps its pin through the apply"
            );
        }
        std::fs::write(pin_file(&control), "not a pinned plan").unwrap();
        (old, index, control, control_new)
    };

    let server = harness
        .with_system_parameter_default("persist_fast_path_limit".into(), "26".into())
        .start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    assert_eq!(
        test_util::get_counter_value(
            server.metrics_registry(),
            "mz_pinned_plan_fallbacks_total",
            &[],
        ),
        1,
        "only the control fell back"
    );
    let mut compute_dependencies = |id: &str| -> Vec<String> {
        Retry::default()
            .retry(|_state| {
                let dependencies: Vec<String> = client
                    .query(
                        "SELECT dependency_id FROM mz_internal.mz_compute_dependencies \
                         WHERE object_id = $1",
                        &[&id],
                    )
                    .map_err(|_| ())?
                    .iter()
                    .map(|row| row.get(0))
                    .collect();
                if dependencies.is_empty() {
                    Err(())
                } else {
                    Ok(dependencies)
                }
            })
            .expect("compute reports the dependencies")
    };
    assert_eq!(
        compute_dependencies(&control),
        [control_new],
        "the restart replanned the control, which reads the replacement's id"
    );
    assert_eq!(
        compute_dependencies(&index),
        [old],
        "tgt_i runs its pinned plan, which reads the id from before the apply"
    );
    let plan: String = client
        .query_one("EXPLAIN SELECT a, b FROM tgt", &[])
        .unwrap()
        .get(0);
    assert!(plan.contains("tgt_i"), "the index serves the read:\n{plan}");
    client.batch_execute("INSERT INTO t VALUES (2, 2)").unwrap();
    assert_eq!(
        rows(&mut client),
        [(1, 2), (2, 3)],
        "the pinned index serves the replacement's output, including on new input"
    );
}

// Test that the HTTP server negotiates HTTP/2 over TLS via ALPN and that
// HTTP/1.1-only clients can still connect.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
async fn test_http2_tls() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .start()
        .await;

    let addr = server.http_local_addr();
    assert_eq!(
        alpn_selected(addr, b"\x02h2\x08http/1.1").await.as_deref(),
        Some(&b"h2"[..])
    );
    assert_eq!(
        alpn_selected(addr, b"\x08http/1.1").await.as_deref(),
        Some(&b"http/1.1"[..])
    );
    // libpq 17+ offers `postgresql`; the handshake must still succeed.
    assert_eq!(alpn_selected(addr, b"\x0apostgresql").await, None);

    let https_url = Url::parse(&format!("https://{addr}/api/sql")).unwrap();
    let json: serde_json::Value = serde_json::from_str(r#"{ "query": "SELECT 42;" }"#).unwrap();
    let ca_cert = reqwest::Certificate::from_pem(&ca.cert.to_pem().unwrap()).unwrap();

    // reqwest offers h2 via ALPN by default, so it is served over HTTP/2.
    let client = reqwest::Client::builder()
        .add_root_certificate(ca_cert.clone())
        .build()
        .unwrap();
    let response = client
        .post(https_url.clone())
        .json(&json)
        .send()
        .await
        .unwrap();
    assert_eq!(response.version(), reqwest::Version::HTTP_2);
    assert!(response.status().is_success());
    assert_contains!(response.text().await.unwrap(), "42");

    // HTTP/1.1-only clients are still served.
    let client = reqwest::Client::builder()
        .add_root_certificate(ca_cert)
        .http1_only()
        .build()
        .unwrap();
    let response = client.post(https_url).json(&json).send().await.unwrap();
    assert_eq!(response.version(), reqwest::Version::HTTP_11);
    assert!(response.status().is_success());
    assert_contains!(response.text().await.unwrap(), "42");
}

/// Returns the protocol the TLS server at `addr` selects for a client offering
/// `alpn`, in OpenSSL wire format (length-prefixed protocol names).
async fn alpn_selected(addr: SocketAddr, alpn: &'static [u8]) -> Option<Vec<u8>> {
    // The handshake is blocking, and the server shares this runtime.
    mz_ore::task::spawn_blocking(
        || "alpn_probe",
        move || {
            let mut connector = SslConnector::builder(SslMethod::tls()).unwrap();
            connector.set_verify(SslVerifyMode::NONE);
            connector.set_alpn_protos(alpn).unwrap();
            let stream = connector
                .build()
                .configure()
                .unwrap()
                .verify_hostname(false)
                .use_server_name_indication(false)
                .connect("", std::net::TcpStream::connect(addr).unwrap())
                .unwrap();
            stream.ssl().selected_alpn_protocol().map(<[u8]>::to_vec)
        },
    )
    .await
}

// Test that plaintext listeners serve both HTTP/1.1 and HTTP/2 (h2c via
// prior knowledge).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
async fn test_http2_cleartext() {
    let server = test_util::TestHarness::default().start().await;

    let http_url = Url::parse(&format!("http://{}/api/sql", server.http_local_addr())).unwrap();
    let json: serde_json::Value = serde_json::from_str(r#"{ "query": "SELECT 42;" }"#).unwrap();

    // HTTP/2 with prior knowledge (h2c).
    let client = reqwest::Client::builder()
        .http2_prior_knowledge()
        .build()
        .unwrap();
    let response = client
        .post(http_url.clone())
        .json(&json)
        .send()
        .await
        .unwrap();
    assert_eq!(response.version(), reqwest::Version::HTTP_2);
    assert!(response.status().is_success());
    assert_contains!(response.text().await.unwrap(), "42");

    // Plain HTTP/1.1 is unchanged.
    let response = reqwest::Client::new()
        .post(http_url)
        .json(&json)
        .send()
        .await
        .unwrap();
    assert_eq!(response.version(), reqwest::Version::HTTP_11);
    assert!(response.status().is_success());
    assert_contains!(response.text().await.unwrap(), "42");
}

// Test WebSockets over HTTP/2 (RFC 8441 extended CONNECT): authentication
// works over an HTTP/2 stream, bad credentials are rejected, and the HTTP/1.1
// WebSocket upgrade (the downgrade path) keeps working against the same
// server.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
async fn test_http2_websocket_auth() {
    use futures::{SinkExt, StreamExt};
    use mz_auth::password::Password;
    use tokio_tungstenite::tungstenite::Message as WsMessage;

    type WsStream =
        tokio_tungstenite::WebSocketStream<hyper_util::rt::TokioIo<hyper::upgrade::Upgraded>>;

    // Reads messages until the initial ReadyForQuery, mirroring
    // `test_util::auth_with_ws_impl` for async streams.
    async fn read_until_ready(ws: &mut WsStream) -> Result<Vec<WebSocketResponse>, anyhow::Error> {
        let mut msgs = Vec::new();
        loop {
            let msg = ws
                .next()
                .await
                .ok_or_else(|| anyhow::anyhow!("ws stream ended"))??;
            match msg {
                WsMessage::Text(text) => {
                    let msg: WebSocketResponse = serde_json::from_str(&text).unwrap();
                    match msg {
                        WebSocketResponse::ReadyForQuery(_) => return Ok(msgs),
                        msg => msgs.push(msg),
                    }
                }
                WsMessage::Ping(_) => continue,
                WsMessage::Close(frame) => anyhow::bail!("ws closed: {frame:?}"),
                other => panic!("unexpected message: {other:?}"),
            }
        }
    }

    let server = test_util::TestHarness::default()
        .with_system_parameter_default("enable_password_auth".to_string(), "true".to_string())
        .with_password_auth(Password("mz_system_password".to_owned()))
        .start()
        .await;

    // Opens a WebSocket over an HTTP/2 stream via extended CONNECT.
    let connect_ws_http2 = || async {
        let tcp = tokio::net::TcpStream::connect(server.http_local_addr())
            .await
            .unwrap();
        let (mut sender, conn) =
            hyper::client::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
                .handshake::<_, http_body_util::Empty<bytes::Bytes>>(hyper_util::rt::TokioIo::new(
                    tcp,
                ))
                .await
                .unwrap();
        // The client can only send extended CONNECT after the server's
        // SETTINGS frame advertising it has arrived, so drive the connection
        // until it has been processed.
        let mut conn = Box::pin(conn);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !conn.is_extended_connect_protocol_enabled() {
            assert!(
                Instant::now() < deadline,
                "server did not advertise RFC 8441 extended CONNECT"
            );
            let _ = futures::poll!(conn.as_mut());
            tokio::task::yield_now().await;
        }
        task::spawn(|| "h2_ws_conn", async move {
            let _ = conn.await;
        });
        let req = Request::builder()
            .method("CONNECT")
            .extension(hyper::ext::Protocol::from_static("websocket"))
            .uri("/api/experimental/sql")
            .header("host", server.http_local_addr().to_string())
            .header("sec-websocket-version", "13")
            .body(http_body_util::Empty::<bytes::Bytes>::new())
            .unwrap();
        let response = sender.send_request(req).await.unwrap();
        assert_eq!(response.version(), http::Version::HTTP_2);
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "headers: {:?}",
            response.headers()
        );
        let upgraded = hyper::upgrade::on(response).await.unwrap();
        tokio_tungstenite::WebSocketStream::from_raw_socket(
            hyper_util::rt::TokioIo::new(upgraded),
            tokio_tungstenite::tungstenite::protocol::Role::Client,
            None,
        )
        .await
    };

    let auth_json = |password: &str| {
        serde_json::to_string(&WebSocketAuth::Basic {
            user: "mz_system".into(),
            password: Password(password.to_owned()),
            options: BTreeMap::default(),
        })
        .unwrap()
    };

    // WebSocket over HTTP/2 with valid credentials: authenticates and runs a
    // query.
    let mut ws = connect_ws_http2().await;
    ws.send(WsMessage::Text(auth_json("mz_system_password").into()))
        .await
        .unwrap();
    read_until_ready(&mut ws).await.unwrap();
    ws.send(WsMessage::Text(r#"{"query": "SELECT 'row42'"}"#.into()))
        .await
        .unwrap();
    let mut saw_row = false;
    loop {
        match ws.next().await.unwrap().unwrap() {
            WsMessage::Text(text) => match serde_json::from_str(&text).unwrap() {
                WebSocketResponse::Row(row) => {
                    assert_eq!(row, vec![serde_json::json!("row42")]);
                    saw_row = true;
                }
                WebSocketResponse::ReadyForQuery(_) => break,
                _ => {}
            },
            WsMessage::Ping(_) => continue,
            other => panic!("unexpected message: {other:?}"),
        }
    }
    assert!(saw_row, "expected a row from SELECT over HTTP/2 WebSocket");

    // WebSocket over HTTP/2 with bad credentials: the server closes the
    // socket without revealing detail.
    let mut ws = connect_ws_http2().await;
    ws.send(WsMessage::Text(auth_json("wrong_password").into()))
        .await
        .unwrap();
    let err = read_until_ready(&mut ws).await.unwrap_err();
    assert_contains!(err.to_string(), "unauthorized");

    // Downgrade: the same server still serves HTTP/1.1 WebSocket upgrades,
    // with the same authentication behavior.
    let (mut ws, _resp) = tungstenite::connect(server.ws_addr()).unwrap();
    test_util::auth_with_ws_impl(
        &mut ws,
        Message::Text(auth_json("mz_system_password").into()),
    )
    .unwrap();
    ws.send(Message::Text(r#"{"query": "SELECT 'row42'"}"#.into()))
        .unwrap();
    let mut saw_row = false;
    loop {
        match ws.read().unwrap() {
            Message::Text(text) => match serde_json::from_str(&text).unwrap() {
                WebSocketResponse::Row(row) => {
                    assert_eq!(row, vec![serde_json::json!("row42")]);
                    saw_row = true;
                }
                WebSocketResponse::ReadyForQuery(_) => break,
                _ => {}
            },
            Message::Ping(_) => continue,
            other => panic!("unexpected message: {other:?}"),
        }
    }
    assert!(
        saw_row,
        "expected a row from SELECT over HTTP/1.1 WebSocket"
    );

    // HTTP/1.1 with bad credentials is also still rejected.
    let (mut ws, _resp) = tungstenite::connect(server.ws_addr()).unwrap();
    let err =
        test_util::auth_with_ws_impl(&mut ws, Message::Text(auth_json("wrong_password").into()))
            .unwrap_err();
    assert_contains!(format!("{err:?}"), "unauthorized");
}
