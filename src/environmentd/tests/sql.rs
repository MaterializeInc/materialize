// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Integration tests for SQL functionality.
//!
//! Nearly all tests for SQL behavior should be sqllogictest or testdrive
//! scripts. The tests here are simply too complicated to be easily expressed
//! in testdrive, e.g., because they depend on the current time.

#![recursion_limit = "256"]

use std::collections::BTreeMap;
use std::io::Read;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axum::response::{IntoResponse, Response};
use axum::{Json, Router, routing};
use chrono::{DateTime, Utc};
use http::StatusCode;
use mz_adapter::{TimestampContext, TimestampExplanation};
use mz_catalog::builtin::BUILTINS;
use mz_environmentd::test_util::{
    self, KAFKA_ADDRS, MzTimestamp, PostgresErrorExt, TestServerWithRuntime, get_explain_timestamp,
    get_explain_timestamp_determination, try_get_explain_timestamp,
};
use mz_ore::collections::CollectionExt;
use mz_ore::error::ErrorExt;
use mz_ore::now::{EpochMillis, NOW_ZERO, NowFn};
use mz_ore::result::ResultExt;
use mz_ore::retry::Retry;
use mz_ore::task::{self, AbortOnDropHandle};
use mz_ore::{assert_contains, assert_err, assert_ok};
use mz_pgrepr::UInt4;
use mz_repr::Timestamp;
use mz_sql::session::user::{INTERNAL_USER_NAME_TO_DEFAULT_CLUSTER, SUPPORT_USER, SYSTEM_USER};
use mz_storage_types::sources::Timeline;
use postgres::Row;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka_sys::RDKafkaErrorCode;
use regex::Regex;
use serde_json::json;
use timely::order::PartialOrder;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_postgres::error::{DbError, SqlState};
use tracing::{debug, info};

struct CatalogVisibilityGate {
    failpoint: &'static str,
    gate: Arc<(Mutex<bool>, std::sync::Condvar)>,
    expired: Arc<AtomicBool>,
}

impl CatalogVisibilityGate {
    fn install(failpoint: &'static str) -> (Self, oneshot::Receiver<()>) {
        let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let expired = Arc::new(AtomicBool::new(false));
        let release = Self {
            failpoint,
            gate: Arc::clone(&gate),
            expired: Arc::clone(&expired),
        };
        let (parked_tx, parked_rx) = oneshot::channel();
        fail::cfg_callback(failpoint, {
            let parked_tx = Mutex::new(Some(parked_tx));
            move || {
                let (released, wake) = &*gate;
                let released = released.lock().unwrap();
                let tx = parked_tx.lock().unwrap().take();
                if let Some(tx) = tx {
                    let _ = tx.send(());
                }
                let (mut released, timeout) = wake
                    .wait_timeout_while(released, Duration::from_secs(10), |released| !*released)
                    .unwrap();
                if timeout.timed_out() && !*released {
                    expired.store(true, Ordering::SeqCst);
                    *released = true;
                    wake.notify_all();
                }
            }
        })
        .unwrap();
        (release, parked_rx)
    }

    fn release(self) {
        // Check expiry and release under the same lock so expiry cannot turn a
        // blocked operation into an apparent success between the two.
        let (released, wake) = &*self.gate;
        let mut released = released.lock().unwrap();
        let expired = self.expired.load(Ordering::SeqCst);
        *released = true;
        wake.notify_all();
        drop(released);
        assert!(!expired, "{} pause expired", self.failpoint);
    }
}

impl Drop for CatalogVisibilityGate {
    fn drop(&mut self) {
        let (released, wake) = &*self.gate;
        *released.lock().unwrap() = true;
        wake.notify_all();
        fail::remove(self.failpoint);
    }
}

// The optimizer failpoint is process-global. Run each replay test in its own
// process, as nextest does. The gate blocks only the spawn_blocking optimizer.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_view_replay_replace_renamed_target() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let creator = server.connect().await.unwrap();
        let ddl = server.connect().await.unwrap();
        batch_execute(&ddl, Sql::new("CREATE VIEW v AS SELECT 1 AS a"))
            .await
            .unwrap();

        let (release, parked) = CatalogVisibilityGate::install("catalog_view_optimize_ready");
        let create = task::spawn(|| "replace view replay", async move {
            batch_execute(
                &creator,
                Sql::new("CREATE OR REPLACE VIEW v AS SELECT 2 AS a"),
            )
            .await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            batch_execute(&ddl, Sql::new("ALTER VIEW v RENAME TO w"))
                .await
                .unwrap();
            assert!(!create.is_finished());
        })
        .await
        .expect("rename must commit while view optimization is blocked");
        release.release();
        create.await.unwrap();

        let row = query_one(&ddl, Sql::new("SELECT v.a, w.a FROM v, w"), &[])
            .await
            .unwrap();
        assert_eq!(row.get::<_, i32>(0), 2);
        assert_eq!(row.get::<_, i32>(1), 1);
    })
    .await
    .expect("view replacement replay timed out");
}

// This failpoint is process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_view_replay_recreated_dependency() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let creator = server.connect().await.unwrap();
        let ddl = server.connect().await.unwrap();
        for sql in ["CREATE TABLE t (a int)", "INSERT INTO t VALUES (1)"] {
            batch_execute(&ddl, Sql::new(sql)).await.unwrap();
        }

        let (release, parked) = CatalogVisibilityGate::install("catalog_view_optimize_ready");
        let create = task::spawn(|| "view dependency replay", async move {
            batch_execute(&creator, Sql::new("CREATE VIEW v AS SELECT * FROM t")).await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            for sql in [
                "ALTER TABLE t RENAME TO old_t",
                "CREATE TABLE t (a text, b int)",
                "INSERT INTO t VALUES ('current', 42)",
            ] {
                batch_execute(&ddl, Sql::new(sql)).await.unwrap();
            }
            assert!(!create.is_finished());
        })
        .await
        .expect("dependency replacement must commit while view optimization is blocked");
        release.release();
        create.await.unwrap();

        // RESTRICT also detects a stale dependency on the still-live old ID.
        batch_execute(&ddl, Sql::new("DROP TABLE old_t RESTRICT"))
            .await
            .unwrap();
        let row = query_one(&ddl, Sql::new("SELECT * FROM v"), &[])
            .await
            .unwrap();
        assert_eq!(row.len(), 2);
        assert_eq!(row.columns()[0].name(), "a");
        assert_eq!(row.columns()[1].name(), "b");
        assert_eq!(row.get::<_, String>(0), "current");
        assert_eq!(row.get::<_, i32>(1), 42);
    })
    .await
    .expect("view dependency replay timed out");
}

// This failpoint is process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_view_cancel_during_optimization() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let creator = server.connect().await.unwrap();
        let cancel = server.connect().await.unwrap();
        let pid: i32 = query_one(&creator, Sql::new("SELECT pg_backend_pid()"), &[])
            .await
            .unwrap()
            .get(0);

        let (release, parked) = CatalogVisibilityGate::install("catalog_view_optimize_ready");
        let create = task::spawn(|| "cancel view optimization", async move {
            let result = batch_execute(&creator, Sql::new("CREATE VIEW v AS SELECT 1 AS a")).await;
            (creator, result)
        })
        .abort_on_drop();
        let creator = tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            // SQL cancellation acknowledges handling of the request. A wire
            // cancel could arrive late and cancel the subsequent DDL instead.
            assert!(
                query_one(
                    &cancel,
                    Sql::new("SELECT pg_cancel_backend($1::int4)"),
                    &[&pid],
                )
                .await
                .unwrap()
                .get::<_, bool>(0)
            );
            let (creator, result) = create.await;
            let PostgresError::Postgres(error) = result.unwrap_err() else {
                panic!("expected a PostgreSQL cancellation error");
            };
            assert_eq!(error.unwrap_db_error().code(), &SqlState::QUERY_CANCELED);
            creator
        })
        .await
        .expect("cancellation must complete before releasing the optimizer");
        release.release();

        assert_eq!(
            query_one(
                &cancel,
                Sql::new("SELECT count(*) FROM mz_views WHERE name = 'v'"),
                &[],
            )
            .await
            .unwrap()
            .get::<_, i64>(0),
            0
        );
        // Reuse both the session and the name without OR REPLACE or IF NOT EXISTS.
        batch_execute(&creator, Sql::new("CREATE VIEW v AS SELECT 2 AS a"))
            .await
            .unwrap();
        assert_eq!(
            query_one(&creator, Sql::new("SELECT a FROM v"), &[])
                .await
                .unwrap()
                .get::<_, i32>(0),
            2
        );
    })
    .await
    .expect("view optimization cancellation timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_temporary_ddl_session_lifecycle() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let a = server.connect().await.unwrap();
        let b = server.connect().await.unwrap();

        // Each kind must work before its session has a temporary namespace.
        batch_execute(&a, Sql::new("CREATE TEMP TABLE temp_t (a int)"))
            .await
            .unwrap();
        let adapter = server.inner.adapter_client();
        let catalog = adapter.catalog_snapshot_expensive().await;
        let owner = catalog
            .entries()
            .find(|entry| entry.name().item == "temp_t")
            .unwrap()
            .conn_id()
            .unwrap()
            .clone();
        drop(catalog);
        batch_execute(&b, Sql::new("CREATE TEMP VIEW temp_v AS SELECT 20 AS a"))
            .await
            .unwrap();
        for sql in [
            "INSERT INTO temp_t VALUES (1)",
            "CREATE TEMP VIEW temp_v AS SELECT a FROM temp_t",
            "CREATE TEMP TABLE IF NOT EXISTS temp_t (different text)",
            "CREATE TEMP VIEW IF NOT EXISTS temp_v AS SELECT 99 AS a",
        ] {
            batch_execute(&a, Sql::new(sql)).await.unwrap();
        }
        for sql in [
            "CREATE TEMP TABLE temp_t (a int)",
            "INSERT INTO temp_t VALUES (2)",
        ] {
            batch_execute(&b, Sql::new(sql)).await.unwrap();
        }
        for (client, table_value, view_value) in [(&a, 1, 1), (&b, 2, 20)] {
            let row = query_one(
                client,
                Sql::new("SELECT temp_t.a, temp_v.a FROM temp_t, temp_v"),
                &[],
            )
            .await
            .unwrap();
            assert_eq!(row.get::<_, i32>(0), table_value);
            assert_eq!(row.get::<_, i32>(1), view_value);
        }
        batch_execute(
            &a,
            Sql::new("CREATE OR REPLACE TEMP VIEW temp_v AS SELECT a + 10 AS a FROM temp_t"),
        )
        .await
        .unwrap();
        assert_eq!(
            query_one(&a, Sql::new("SELECT a FROM temp_v"), &[])
                .await
                .unwrap()
                .get::<_, i32>(0),
            11
        );
        for sql in [
            "CREATE VIEW persistent_v AS SELECT * FROM temp_t",
            "CREATE VIEW persistent_v AS SELECT * FROM temp_v",
        ] {
            let PostgresError::Postgres(error) =
                batch_execute(&a, Sql::new(sql)).await.unwrap_err()
            else {
                panic!("expected a PostgreSQL temporary-dependency error");
            };
            let error = error.unwrap_db_error();
            assert_contains!(
                error.message(),
                "non-temporary items cannot depend on temporary item"
            );
        }

        let catalog = adapter.catalog_snapshot_expensive().await;
        assert_eq!(
            catalog
                .entries()
                .filter(|entry| entry.item().is_temporary())
                .count(),
            4
        );
        assert!(
            !catalog
                .entries()
                .any(|entry| entry.name().item == "persistent_v")
        );
        drop(catalog);

        batch_execute(&a, Sql::new("DISCARD ALL")).await.unwrap();
        let catalog = adapter.catalog_snapshot_expensive().await;
        assert_eq!(catalog.state().get_temp_items(&owner).count(), 0);
        assert_eq!(
            catalog
                .entries()
                .filter(|entry| entry.item().is_temporary())
                .count(),
            2
        );
        drop(catalog);
        let row = query_one(
            &b,
            Sql::new("SELECT temp_t.a, temp_v.a FROM temp_t, temp_v"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(row.get::<_, i32>(0), 2);
        assert_eq!(row.get::<_, i32>(1), 20);
        for sql in [
            "CREATE TEMP TABLE temp_t (a int)",
            "CREATE TEMP VIEW temp_v AS SELECT * FROM temp_t",
            "DISCARD ALL",
        ] {
            batch_execute(&a, Sql::new(sql)).await.unwrap();
        }
        batch_execute(&b, Sql::new("DISCARD ALL")).await.unwrap();
        let catalog = adapter.catalog_snapshot_expensive().await;
        assert_eq!(catalog.state().get_temp_items(&owner).count(), 0);
        assert!(!catalog.entries().any(|entry| entry.item().is_temporary()));
    })
    .await
    .expect("temporary DDL lifecycle timed out");
}

// This failpoint is process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_temporary_view_cancel_during_optimization() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let creator = server.connect().await.unwrap();
        let cancel = server.connect().await.unwrap();
        batch_execute(&creator, Sql::new("CREATE TEMP TABLE temp_t (a int)"))
            .await
            .unwrap();
        let pid: i32 = query_one(&creator, Sql::new("SELECT pg_backend_pid()"), &[])
            .await
            .unwrap()
            .get(0);
        let adapter = server.inner.adapter_client();
        let catalog = adapter.catalog_snapshot_expensive().await;
        let owner = catalog
            .entries()
            .find(|entry| entry.name().item == "temp_t")
            .unwrap()
            .conn_id()
            .unwrap()
            .clone();
        drop(catalog);

        let (release, parked) = CatalogVisibilityGate::install("catalog_view_optimize_ready");
        let create = task::spawn(|| "cancel temporary view optimization", async move {
            let result = batch_execute(
                &creator,
                Sql::new("CREATE TEMP VIEW temp_v AS SELECT * FROM temp_t"),
            )
            .await;
            (creator, result)
        })
        .abort_on_drop();
        let creator = tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            // Await SQL cancellation and the statement's error before cleanup.
            assert!(
                query_one(
                    &cancel,
                    Sql::new("SELECT pg_cancel_backend($1::int4)"),
                    &[&pid],
                )
                .await
                .unwrap()
                .get::<_, bool>(0)
            );
            let (creator, result) = create.await;
            let PostgresError::Postgres(error) = result.unwrap_err() else {
                panic!("expected a PostgreSQL cancellation error");
            };
            assert_eq!(error.unwrap_db_error().code(), &SqlState::QUERY_CANCELED);
            let catalog = adapter.catalog_snapshot_expensive().await;
            assert_eq!(catalog.state().get_temp_items(&owner).count(), 1);
            assert!(!catalog.entries().any(|entry| entry.name().item == "temp_v"));
            drop(catalog);
            batch_execute(&creator, Sql::new("DISCARD ALL"))
                .await
                .unwrap();
            let catalog = adapter.catalog_snapshot_expensive().await;
            assert_eq!(catalog.state().get_temp_items(&owner).count(), 0);
            assert!(!catalog.entries().any(|entry| entry.item().is_temporary()));
            creator
        })
        .await
        .expect("cancellation and cleanup must finish while optimization is blocked");
        release.release();

        for sql in [
            "CREATE TEMP TABLE temp_t (a int)",
            "INSERT INTO temp_t VALUES (42)",
            "CREATE TEMP VIEW temp_v AS SELECT * FROM temp_t",
        ] {
            batch_execute(&creator, Sql::new(sql)).await.unwrap();
        }
        assert_eq!(
            query_one(&creator, Sql::new("SELECT a FROM temp_v"), &[])
                .await
                .unwrap()
                .get::<_, i32>(0),
            42
        );
        assert_eq!(
            adapter
                .catalog_snapshot_expensive()
                .await
                .state()
                .get_temp_items(&owner)
                .count(),
            2
        );
        batch_execute(&creator, Sql::new("DISCARD ALL"))
            .await
            .unwrap();
        let catalog = adapter.catalog_snapshot_expensive().await;
        assert_eq!(catalog.state().get_temp_items(&owner).count(), 0);
        assert!(!catalog.entries().any(|entry| entry.item().is_temporary()));
    })
    .await
    .expect("temporary view optimization cancellation timed out");
}

// This failpoint is process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_temporary_view_disconnect_during_optimization() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let (creator, connection) = server.connect().with_handle().await.unwrap();
        for sql in [
            "SET statement_timeout = 0",
            "CREATE TEMP TABLE temp_t (a int)",
        ] {
            batch_execute(&creator, Sql::new(sql)).await.unwrap();
        }
        let adapter = server.inner.adapter_client();
        let catalog = adapter.catalog_snapshot_expensive().await;
        let owner = catalog
            .entries()
            .find(|entry| entry.name().item == "temp_t")
            .unwrap()
            .conn_id()
            .unwrap()
            .clone();
        drop(catalog);

        let (release, parked) = CatalogVisibilityGate::install("catalog_view_optimize_ready");
        let create = task::spawn(|| "disconnected temporary view", async move {
            batch_execute(
                &creator,
                Sql::new("CREATE TEMP VIEW temp_v AS SELECT * FROM temp_t"),
            )
            .await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            connection.abort_and_wait().await;
            assert!(create.await.is_err());
            // Disable statement timeout above so only socket closure can cause cleanup.
            Retry::default()
                .max_duration(Duration::from_secs(4))
                .retry_async(|_| async {
                    let catalog = adapter.catalog_snapshot_expensive().await;
                    if !catalog.state().has_temporary_namespace(&owner)
                        && catalog.state().get_temp_items(&owner).count() == 0
                    {
                        Ok(())
                    } else {
                        Err(())
                    }
                })
                .await
                .expect("disconnect must clean up without waiting for optimization");
        })
        .await
        .expect("disconnect cleanup timed out while optimization was blocked");
        release.release();

        let client = server.connect().await.unwrap();
        for sql in [
            "CREATE TEMP TABLE temp_t (a int)",
            "INSERT INTO temp_t VALUES (42)",
            "CREATE TEMP VIEW temp_v AS SELECT * FROM temp_t",
        ] {
            batch_execute(&client, Sql::new(sql)).await.unwrap();
        }
        assert_eq!(
            query_one(&client, Sql::new("SELECT a FROM temp_v"), &[])
                .await
                .unwrap()
                .get::<_, i32>(0),
            42
        );
        batch_execute(&client, Sql::new("DISCARD ALL"))
            .await
            .unwrap();
        let catalog = adapter.catalog_snapshot_expensive().await;
        assert!(!catalog.entries().any(|entry| entry.item().is_temporary()));
    })
    .await
    .expect("temporary view disconnect test timed out");
}

// This failpoint is process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_view_replay_revoked_privilege() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default()
            .with_system_parameter_default("enable_rbac_checks".into(), "true".into())
            .start()
            .await;
        let ddl = server.connect().internal().await.unwrap();
        for sql in [
            "CREATE ROLE view_creator",
            "CREATE SCHEMA view_schema",
            "GRANT USAGE ON DATABASE materialize TO view_creator",
            "GRANT USAGE, CREATE ON SCHEMA view_schema TO view_creator",
        ] {
            batch_execute(&ddl, Sql::new(sql)).await.unwrap();
        }
        let creator = server.connect().user("view_creator").await.unwrap();
        let (release, parked) = CatalogVisibilityGate::install("catalog_view_optimize_ready");
        let create = task::spawn(|| "view privilege replay", async move {
            batch_execute(&creator, Sql::new("CREATE VIEW view_schema.v AS SELECT 1")).await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            batch_execute(
                &ddl,
                Sql::new("REVOKE CREATE ON SCHEMA view_schema FROM view_creator"),
            )
            .await
            .unwrap();
            assert!(!create.is_finished());
        })
        .await
        .expect("revocation must commit while view optimization is blocked");
        release.release();
        let PostgresError::Postgres(error) = create.await.unwrap_err() else {
            panic!("expected a PostgreSQL privilege error");
        };
        assert_eq!(
            error.unwrap_db_error().code(),
            &SqlState::INSUFFICIENT_PRIVILEGE
        );
        assert_eq!(
            query_one(
                &ddl,
                Sql::new("SELECT count(*) FROM mz_views WHERE name = 'v'"),
                &[],
            )
            .await
            .unwrap()
            .get::<_, i64>(0),
            0
        );
    })
    .await
    .expect("view privilege replay timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_materialized_view_replay_recreated_dependency() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let creator = server.connect().await.unwrap();
        let ddl = server.connect().await.unwrap();
        for sql in ["CREATE TABLE t (a int)", "INSERT INTO t VALUES (1)"] {
            batch_execute(&ddl, Sql::new(sql)).await.unwrap();
        }

        let (release, parked) = CatalogVisibilityGate::install("catalog_materialized_view_ready");
        let create = task::spawn(|| "materialized view dependency replay", async move {
            batch_execute(
                &creator,
                Sql::new("CREATE MATERIALIZED VIEW v AS SELECT * FROM t"),
            )
            .await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            for sql in [
                "ALTER TABLE t RENAME TO old_t",
                "CREATE TABLE t (a text, b int)",
                "INSERT INTO t VALUES ('current', 42)",
            ] {
                batch_execute(&ddl, Sql::new(sql)).await.unwrap();
            }
            assert!(!create.is_finished());
        })
        .await
        .expect(
            "dependency replacement must commit while materialized view optimization is blocked",
        );
        release.release();
        create.await.unwrap();

        // RESTRICT also detects a stale dependency on the still-live old ID.
        batch_execute(&ddl, Sql::new("DROP TABLE old_t RESTRICT"))
            .await
            .unwrap();
        let row = query_one(&ddl, Sql::new("SELECT * FROM v"), &[])
            .await
            .unwrap();
        assert_eq!(row.len(), 2);
        assert_eq!(row.columns()[0].name(), "a");
        assert_eq!(row.columns()[1].name(), "b");
        assert_eq!(row.get::<_, String>(0), "current");
        assert_eq!(row.get::<_, i32>(1), 42);
    })
    .await
    .expect("materialized view dependency replay timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_materialized_view_replay_replace_renamed_target() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let creator = server.connect().await.unwrap();
        let ddl = server.connect().await.unwrap();
        batch_execute(
            &ddl,
            Sql::new("CREATE MATERIALIZED VIEW v AS SELECT 1 AS a"),
        )
        .await
        .unwrap();

        let (release, parked) = CatalogVisibilityGate::install("catalog_materialized_view_ready");
        let create = task::spawn(|| "replace materialized view replay", async move {
            batch_execute(
                &creator,
                Sql::new("CREATE OR REPLACE MATERIALIZED VIEW v AS SELECT 2 AS a"),
            )
            .await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            batch_execute(&ddl, Sql::new("ALTER MATERIALIZED VIEW v RENAME TO w"))
                .await
                .unwrap();
            assert!(!create.is_finished());
        })
        .await
        .expect("rename must commit while materialized view optimization is blocked");
        release.release();
        create.await.unwrap();

        let row = query_one(&ddl, Sql::new("SELECT v.a, w.a FROM v, w"), &[])
            .await
            .unwrap();
        assert_eq!(row.get::<_, i32>(0), 2);
        assert_eq!(row.get::<_, i32>(1), 1);
    })
    .await
    .expect("view replacement replay timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_materialized_view_replay_revoked_privilege() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default()
            .with_system_parameter_default("enable_rbac_checks".into(), "true".into())
            .start()
            .await;
        let ddl = server.connect().internal().await.unwrap();
        for sql in [
            "CREATE ROLE view_creator",
            "CREATE CLUSTER replay_cluster SIZE 'scale=1,workers=1'",
            "GRANT CREATE ON CLUSTER replay_cluster TO view_creator",
            "CREATE SCHEMA view_schema",
            "GRANT USAGE ON DATABASE materialize TO view_creator",
            "GRANT USAGE, CREATE ON SCHEMA view_schema TO view_creator",
        ] {
            batch_execute(&ddl, Sql::new(sql)).await.unwrap();
        }
        let creator = server.connect().user("view_creator").await.unwrap();
        let (release, parked) = CatalogVisibilityGate::install("catalog_materialized_view_ready");
        let create = task::spawn(|| "view privilege replay", async move {
            batch_execute(
                &creator,
                Sql::new(
                    "CREATE MATERIALIZED VIEW view_schema.v IN CLUSTER replay_cluster AS SELECT 1",
                ),
            )
            .await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            batch_execute(
                &ddl,
                Sql::new("REVOKE CREATE ON SCHEMA view_schema FROM view_creator"),
            )
            .await
            .unwrap();
            assert!(!create.is_finished());
        })
        .await
        .expect("revocation must commit while view optimization is blocked");
        release.release();
        let PostgresError::Postgres(error) = create.await.unwrap_err() else {
            panic!("expected a PostgreSQL privilege error");
        };
        assert_eq!(
            error.unwrap_db_error().code(),
            &SqlState::INSUFFICIENT_PRIVILEGE
        );
        assert_eq!(
            query_one(
                &ddl,
                Sql::new("SELECT count(*) FROM mz_materialized_views WHERE name = 'v'"),
                &[],
            )
            .await
            .unwrap()
            .get::<_, i64>(0),
            0
        );
    })
    .await
    .expect("view privilege replay timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
async fn test_ddl_progress_before_other_session_sync() {
    use mz_adapter::session::{EndTransactionAction, SessionConfig};
    use mz_auth::{Authenticated, AuthenticatorKind};

    let server = test_util::TestHarness::default().start().await;
    let adapter = server.inner.adapter_client();
    let other = server.connect().await.unwrap();
    other
        .batch_execute("CREATE ROLE pending_sync_role")
        .await
        .unwrap();
    let session = adapter.new_session(
        SessionConfig {
            conn_id: adapter.new_conn_id().unwrap(),
            uuid: uuid::Uuid::new_v4(),
            user: "materialize".into(),
            client_ip: Some(Ipv4Addr::LOCALHOST.into()),
            external_metadata_rx: None,
            helm_chart_version: None,
            authenticator_kind: AuthenticatorKind::None,
            groups: None,
        },
        Authenticated,
    );
    let mut session = adapter.startup(session).await.unwrap();
    session.start_transaction(Some(1)).unwrap();
    let sql = "ALTER ROLE pending_sync_role SET cluster TO 'quickstart'";
    let stmt = mz_sql::parse::parse(sql).unwrap().pop().unwrap().ast;
    session.declare("".into(), stmt, sql.into()).await.unwrap();
    session
        .execute("".into(), futures::future::pending(), None)
        .await
        .unwrap();

    assert!(matches!(
        session.session().transaction(),
        mz_adapter::session::TransactionStatus::Started(_)
    ));
    // The first session has received its DDL response but has not sent Sync.
    tokio::time::timeout(
        Duration::from_secs(10),
        other.batch_execute("CREATE VIEW before_sync AS SELECT 1"),
    )
    .await
    .expect("another session's DDL must not wait for Sync")
    .unwrap();
    session
        .end_transaction(EndTransactionAction::Commit)
        .await
        .unwrap();
    assert_eq!(
        other
            .query_one("SELECT * FROM before_sync", &[])
            .await
            .unwrap()
            .get::<_, i32>(0),
        1
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_implicit_ddl_commit_during_source_preparation() {
    use mz_adapter::session::{EndTransactionAction, SessionConfig};
    use mz_auth::{Authenticated, AuthenticatorKind};
    use mz_postgres_util::{Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default()
            .with_system_parameter_default("enable_load_generator_counter".into(), "true".into())
            .with_system_parameter_default("enable_create_table_from_source".into(), "true".into())
            .with_system_parameter_default("force_source_table_syntax".into(), "false".into())
            .start()
            .await;
        let adapter = server.inner.adapter_client();
        let ddl = server.connect().internal().await.unwrap();
        let session = adapter.new_session(
            SessionConfig {
                conn_id: adapter.new_conn_id().unwrap(),
                uuid: uuid::Uuid::new_v4(),
                user: "materialize".into(),
                client_ip: Some(Ipv4Addr::LOCALHOST.into()),
                external_metadata_rx: None,
                helm_chart_version: None,
                authenticator_kind: AuthenticatorKind::None,
                groups: None,
            },
            Authenticated,
        );
        let mut session = adapter.startup(session).await.unwrap();
        session.start_transaction(Some(2)).unwrap();
        for sql in [
            "CREATE SOURCE implicit_source FROM LOAD GENERATOR COUNTER",
            "ALTER SOURCE implicit_source RENAME TO committed_source",
        ] {
            let stmt = mz_sql::parse::parse(sql).unwrap().pop().unwrap().ast;
            session.declare("".into(), stmt, sql.into()).await.unwrap();
            session
                .execute("".into(), futures::future::pending(), None)
                .await
                .unwrap();
        }
        assert!(session.session().transaction().is_implicit());
        assert!(session.session().transaction().is_ddl());
        // Changing the reference policy invalidates preparation without changing
        // this single-output source's definition or requiring an external service.
        batch_execute(
            &ddl,
            Sql::new("ALTER SYSTEM SET force_source_table_syntax = true"),
        )
        .await
        .unwrap();
        let (release, parked) = CatalogVisibilityGate::install("catalog_purification_ready");
        let commit = task::spawn(|| "implicit source commit", async move {
            session.end_transaction(EndTransactionAction::Commit).await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            // This reply proves the initial COMMIT handler, including its cleanup,
            // returned while the continuation remains parked.
            query_one(&ddl, Sql::new("SELECT 1"), &[]).await.unwrap();
            assert!(!commit.is_finished());
        })
        .await
        .expect("implicit commit must prepare off the coordinator");
        release.release();
        assert!(matches!(
            commit.await.unwrap(),
            mz_adapter::ExecuteResponse::TransactionCommitted { .. }
        ));
        assert_eq!(
            query_one(
                &ddl,
                Sql::new("SELECT count(*) FROM mz_sources WHERE name = 'committed_source'",),
                &[]
            )
            .await
            .unwrap()
            .get::<_, i64>(0),
            1
        );
    })
    .await
    .expect("implicit DDL commit timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_initial_storage_error_waits_for_current_catalog_visibility() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute};
    use std::sync::atomic::AtomicUsize;

    struct RemoveRetirementHook;
    impl Drop for RemoveRetirementHook {
        fn drop(&mut self) {
            fail::remove("ddl_statement_retiring");
        }
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default()
            .with_system_parameter_default("enable_load_generator_counter".into(), "true".into())
            .start()
            .await;
        let ddl = server.connect().await.expect("DDL connection");
        let creator = server.connect().await.expect("creator connection");
        batch_execute(&ddl, Sql::new("CREATE SCHEMA preparation_schema"))
            .await
            .expect("create destination schema");
        let (preparation, prepared) = CatalogVisibilityGate::install("catalog_purification_ready");
        let create =
            task::spawn(|| "storage error visibility", async move {
                batch_execute(&creator, Sql::new(
                "CREATE SOURCE preparation_schema.blocked_source FROM LOAD GENERATOR COUNTER",
            )).await
            })
            .abort_on_drop();
        prepared.await.expect("initial preparation completed");
        let retirements = Arc::new(AtomicUsize::new(0));
        let _hook = RemoveRetirementHook;
        fail::cfg_callback("ddl_statement_retiring", {
            let retirements = Arc::clone(&retirements);
            move || {
                retirements.fetch_add(1, Ordering::SeqCst);
            }
        })
        .expect("observe terminal responses");
        let (visibility, parked) =
            CatalogVisibilityGate::install("group_commit_before_apply_write");
        let drop_schema = task::spawn(
            || "drop storage destination behind visibility",
            async move { batch_execute(&ddl, Sql::new("DROP SCHEMA preparation_schema")).await },
        )
        .abort_on_drop();
        parked.await.expect("builtin writer parked");
        while retirements.load(Ordering::SeqCst) < 1 {
            assert!(
                !drop_schema.is_finished(),
                "DROP must await builtin visibility"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        preparation.release();
        while retirements.load(Ordering::SeqCst) < 2 {
            assert!(
                !create.is_finished(),
                "preparation error bypassed terminal visibility retirement"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(100), async {
                while !create.is_finished() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .is_err(),
            "catalog-dependent preparation error must await the observed schema drop"
        );
        assert!(
            !drop_schema.is_finished(),
            "DROP must still await builtin visibility"
        );
        visibility.release();
        drop_schema.await.expect("drop schema");
        let PostgresError::Postgres(error) = create.await.expect_err("destination was dropped")
        else {
            panic!("expected PostgreSQL catalog error");
        };
        let error = error.unwrap_db_error();
        assert_contains!(error.message(), "preparation_schema");
    })
    .await
    .expect("storage error visibility timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_source_cancel_during_initial_preparation() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(60), async {
        let server = test_util::TestHarness::default()
            .with_system_parameter_default("enable_load_generator_counter".into(), "true".into())
            .start()
            .await;
        let ddl = server.connect().await.unwrap();
        for explicit in [false, true] {
            let creator = server.connect().await.unwrap();
            let pid: i32 = query_one(&creator, Sql::new("SELECT pg_backend_pid()"), &[])
                .await
                .unwrap()
                .get(0);
            if explicit {
                batch_execute(&creator, Sql::new("BEGIN")).await.unwrap();
            }
            let (release, parked) = CatalogVisibilityGate::install("catalog_purification_ready");
            let create = task::spawn(|| "cancel source preparation", async move {
                let result = batch_execute(
                    &creator,
                    Sql::new("CREATE SOURCE canceled_source FROM LOAD GENERATOR COUNTER"),
                )
                .await;
                (creator, result)
            })
            .abort_on_drop();
            tokio::time::timeout(Duration::from_secs(5), async {
                parked.await.unwrap();
                assert!(
                    query_one(
                        &ddl,
                        Sql::new("SELECT pg_cancel_backend($1::int4)"),
                        &[&pid]
                    )
                    .await
                    .unwrap()
                    .get::<_, bool>(0)
                );
            })
            .await
            .expect("source preparation must park before cancellation");
            release.release();
            let (creator, result) = create.await;
            let PostgresError::Postgres(error) = result.unwrap_err() else {
                panic!("expected a PostgreSQL cancellation error");
            };
            assert_eq!(error.unwrap_db_error().code(), &SqlState::QUERY_CANCELED);
            if explicit {
                let PostgresError::Postgres(error) = batch_execute(&creator, Sql::new("SELECT 1"))
                    .await
                    .unwrap_err()
                else {
                    panic!("expected an aborted PostgreSQL transaction");
                };
                assert_eq!(
                    error.unwrap_db_error().code(),
                    &SqlState::IN_FAILED_SQL_TRANSACTION
                );
                batch_execute(&creator, Sql::new("COMMIT")).await.unwrap();
            }
            assert_eq!(
                query_one(
                    &ddl,
                    Sql::new("SELECT count(*) FROM mz_sources WHERE name = 'canceled_source'",),
                    &[]
                )
                .await
                .unwrap()
                .get::<_, i64>(0),
                0
            );
            batch_execute(&creator, Sql::new("DISCARD ALL"))
                .await
                .unwrap();
            batch_execute(
                &creator,
                Sql::new("CREATE SOURCE canceled_source FROM LOAD GENERATOR COUNTER"),
            )
            .await
            .unwrap();
            batch_execute(&creator, Sql::new("DROP SOURCE canceled_source CASCADE"))
                .await
                .unwrap();
        }
    })
    .await
    .expect("source cancellation timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_materialized_view_cancel_during_preparation() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default()
            .with_system_parameter_default("enable_refresh_every_mvs".into(), "true".into()).start().await;
        let creator = server.connect().await.unwrap();
        let ddl = server.connect().await.unwrap();
        batch_execute(&ddl, Sql::new("CREATE TABLE cancel_input (a int)"))
            .await.unwrap();
        let pid: i32 = query_one(&creator, Sql::new("SELECT pg_backend_pid()"), &[])
            .await.unwrap().get(0);
        let (release, parked) = CatalogVisibilityGate::install("catalog_materialized_view_ready");
        let create = task::spawn(|| "cancel materialized view preparation", async move {
            let result = batch_execute(&creator, Sql::new(
                "CREATE MATERIALIZED VIEW canceled_mv WITH (REFRESH AT CREATION) AS SELECT a FROM cancel_input",
            )).await;
            (creator, result)
        }).abort_on_drop();
        let creator = tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            assert!(query_one(&ddl, Sql::new("SELECT pg_cancel_backend($1::int4)"), &[&pid])
                .await.unwrap().get::<_, bool>(0));
            let (creator, result) = create.await;
            let PostgresError::Postgres(error) = result.unwrap_err() else {
                panic!("expected a PostgreSQL cancellation error");
            };
            assert_eq!(error.unwrap_db_error().code(), &SqlState::QUERY_CANCELED);
            let row = query_one(&ddl, Sql::new(
                "SELECT count(*) FROM mz_materialized_views WHERE name = 'canceled_mv'",
            ), &[]).await.unwrap();
            assert_eq!(row.get::<_, i64>(0), 0);
            batch_execute(&creator, Sql::new("DISCARD ALL")).await.unwrap();
            creator
        }).await.expect("cancellation must complete while optimization is parked");
        release.release();
        batch_execute(&creator, Sql::new("CREATE MATERIALIZED VIEW canceled_mv AS SELECT 42 AS a"))
            .await.unwrap();
        assert_eq!(query_one(&creator, Sql::new("SELECT a FROM canceled_mv"), &[])
            .await.unwrap().get::<_, i32>(0), 42);
        batch_execute(&ddl, Sql::new("DROP TABLE cancel_input RESTRICT")).await.unwrap();
    }).await.expect("materialized view cancellation timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_materialized_view_replay_keeps_refresh_at_creation() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let now = Arc::new(Mutex::new(1000));
        let clock = Arc::clone(&now);
        let started = std::time::Instant::now();
        let server = test_util::TestHarness::default()
            .with_system_parameter_default("enable_refresh_every_mvs".into(), "true".into())
            // User commits wait for wall time to catch up with DDL timestamps.
            .with_now(NowFn::from(move || {
                *clock.lock().unwrap() + u64::try_from(started.elapsed().as_millis()).unwrap()
            }))
            .with_system_parameter_default("enable_logical_compaction_window".into(), "true".into())
            .start().await;
        let creator = server.connect().await.unwrap();
        let ddl = server.connect().await.unwrap();
        batch_execute(&ddl, Sql::new("CREATE TABLE refresh_input (a int)"))
            .await.unwrap();
        let (release, parked) = CatalogVisibilityGate::install("catalog_materialized_view_ready");
        let create = task::spawn(|| "frozen refresh replay", async move {
            batch_execute(&creator, Sql::new(
                "CREATE MATERIALIZED VIEW frozen_mv WITH (REFRESH AT CREATION) AS SELECT a FROM refresh_input",
            )).await
        }).abort_on_drop();
        tokio::time::timeout(Duration::from_secs(7), async {
            parked.await.unwrap();
            let explanation = get_explain_timestamp_determination("refresh_input", &ddl).await.unwrap();
            let before = explanation.determination.timestamp_context.timestamp_or_default();
            let advanced = u64::from(before) + 1_000_000;
            *now.lock().unwrap() = advanced;
            for sql in [
                "ALTER TABLE refresh_input RENAME TO old_refresh_input",
                "CREATE TABLE refresh_input (a int) WITH (RETAIN HISTORY FOR '1s')",
                "INSERT INTO refresh_input VALUES (42)",
            ] {
                batch_execute(&ddl, Sql::new(sql)).await.unwrap();
            }
            Retry::default().max_duration(Duration::from_secs(5))
                .retry_async(|_| async {
                    let explanation = get_explain_timestamp_determination("refresh_input", &ddl).await?;
                    let since = explanation.sources.into_element().read_frontier.into_element();
                    if since <= before {
                        anyhow::bail!("replacement input has not compacted beyond the frozen refresh time");
                    }
                    Ok(())
                }).await.unwrap();
            assert!(!create.is_finished());
        }).await.expect("replacement and compaction must finish while optimization is parked");
        release.release();
        let PostgresError::Postgres(error) = create.await.unwrap_err() else {
            panic!("expected a PostgreSQL refresh-readability error");
        };
        let error = error.unwrap_db_error();
        assert_eq!(error.code(), &SqlState::DATA_EXCEPTION);
        assert_contains!(error.message(), "not all the inputs are readable");
        let row = query_one(&ddl, Sql::new(
            "SELECT count(*) FROM mz_materialized_views WHERE name = 'frozen_mv'",
        ), &[]).await.unwrap();
        assert_eq!(row.get::<_, i64>(0), 0);
        batch_execute(&ddl, Sql::new("DROP TABLE old_refresh_input RESTRICT")).await.unwrap();
    }).await.expect("frozen refresh replay timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_materialized_view_replay_rechecks_quota() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let creator = server.connect().await.unwrap();
        let ddl = server.connect().internal().await.unwrap();
        let (release, parked) = CatalogVisibilityGate::install("catalog_materialized_view_ready");
        let create = task::spawn(|| "materialized view quota replay", async move {
            batch_execute(
                &creator,
                Sql::new("CREATE MATERIALIZED VIEW quota_mv AS SELECT 1 AS a"),
            )
            .await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            batch_execute(
                &ddl,
                Sql::new("ALTER SYSTEM SET max_materialized_views = 0"),
            )
            .await
            .unwrap();
            assert!(!create.is_finished());
        })
        .await
        .expect("quota change must commit while optimization is parked");
        release.release();
        let PostgresError::Postgres(error) = create.await.unwrap_err() else {
            panic!("expected a PostgreSQL resource-limit error");
        };
        assert_eq!(
            error.unwrap_db_error().code(),
            &SqlState::INSUFFICIENT_RESOURCES
        );
        let row = query_one(
            &ddl,
            Sql::new("SELECT count(*) FROM mz_materialized_views WHERE name = 'quota_mv'"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(row.get::<_, i64>(0), 0);
    })
    .await
    .expect("materialized view quota replay timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_materialized_view_committed_publication() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "enable_replacement_materialized_views".into(),
            "true".into(),
        )
        .with_system_parameter_default("enable_refresh_every_mvs".into(), "true".into())
        .start()
        .await;
    let client = server.connect().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        for (sql, observation) in [
            ("CREATE TABLE publication_input (a int)", None),
            ("INSERT INTO publication_input VALUES (1)", None),
            (
                "CREATE MATERIALIZED VIEW refresh_publication WITH (REFRESH AT CREATION) AS SELECT a FROM publication_input",
                Some(("SELECT a FROM refresh_publication", 1)),
            ),
            ("CREATE MATERIALIZED VIEW publication_mv AS SELECT a FROM publication_input", None),
            (
                "CREATE REPLACEMENT MATERIALIZED VIEW replacement_mv FOR publication_mv AS SELECT a + 10 AS a FROM publication_input",
                Some(("SELECT a FROM publication_mv", 1)),
            ),
            (
                "ALTER MATERIALIZED VIEW publication_mv APPLY REPLACEMENT replacement_mv",
                Some(("SELECT a FROM publication_mv", 11)),
            ),
            (
                "CREATE MATERIALIZED VIEW IF NOT EXISTS publication_mv AS SELECT 99 AS a",
                Some(("SELECT a FROM publication_mv", 11)),
            ),
            (
                "BEGIN; CREATE MATERIALIZED VIEW deferred_publication AS SELECT 7 AS a; COMMIT",
                Some(("SELECT a FROM deferred_publication", 7)),
            ),
            (
                "EXPLAIN PLAN FOR CREATE MATERIALIZED VIEW explain_only_publication AS SELECT 1 AS a",
                Some(("SELECT count(*)::int FROM mz_materialized_views WHERE name = 'explain_only_publication'", 0)),
            ),
            ("EXPLAIN PLAN FOR MATERIALIZED VIEW publication_mv", None),
            ("DROP MATERIALIZED VIEW publication_mv, refresh_publication, deferred_publication", None),
        ] {
            batch_execute(&client, Sql::new(sql)).await.expect(sql);
            if let Some((query, expected)) = observation {
                let row = query_one(&client, Sql::new(query), &[]).await.expect(query);
                assert_eq!(row.get::<_, i32>(0), expected, "{sql}");
            }
        }
    }).await.expect("materialized view committed publication timed out");
}

async fn unfulfilled_controller_watch_ids(
    http: &reqwest::Client,
    url: &str,
) -> std::collections::BTreeSet<String> {
    let state: serde_json::Value = http
        .get(url)
        .header("x-materialize-user", "mz_system")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    state["controller"]["unfulfilled_watch_sets"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect()
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_cancel_replacement_unregisters_controller_watch() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};
    use std::collections::BTreeSet;

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "enable_replacement_materialized_views".into(),
            "true".into(),
        )
        .start()
        .await;
    tokio::time::timeout(Duration::from_secs(30), async {
        let client = server.connect().await.unwrap();
        for sql in [
            "CREATE CLUSTER watch_cluster REPLICAS ()",
            "CREATE TABLE watch_input (a int)",
            "CREATE MATERIALIZED VIEW watch_target IN CLUSTER watch_cluster AS SELECT * FROM watch_input",
            "CREATE REPLACEMENT MATERIALIZED VIEW watch_replacement FOR watch_target IN CLUSTER watch_cluster AS SELECT * FROM watch_input",
        ] {
            batch_execute(&client, Sql::new(sql)).await.expect(sql);
        }

        let http = reqwest::Client::new();
        let url = format!("http://{}/api/coordinator/dump", server.internal_http_local_addr());
        let watch_ids = || unfulfilled_controller_watch_ids(&http, &url);
        let baseline = watch_ids().await;
        let cancel = client.cancel_token();
        let apply = task::spawn(|| "cancel replacement watch", async move {
            let result = batch_execute(&client, Sql::new(
                "ALTER MATERIALIZED VIEW watch_target APPLY REPLACEMENT watch_replacement"
            )).await;
            (client, result)
        }).abort_on_drop();

        // With no replicas, neither materialized view can advance its frontier.
        let registered = loop {
            let current = watch_ids().await;
            let added: BTreeSet<_> = current.difference(&baseline).cloned().collect();
            if !added.is_empty() { break added; }
            assert!(!apply.is_finished(), "replacement must wait for frontier progress");
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        cancel.cancel_query(postgres::NoTls).await.unwrap();
        let (client, result) = apply.await;
        let PostgresError::Postgres(error) = result.unwrap_err() else {
            panic!("expected a PostgreSQL cancellation error");
        };
        assert_eq!(error.unwrap_db_error().code(), &SqlState::QUERY_CANCELED);
        assert!(watch_ids().await.is_disjoint(&registered), "canceled watches must leave the controller without frontier progress");
        assert_eq!(query_one(&client, Sql::new("SELECT 1"), &[]).await.unwrap().get::<_, i32>(0), 1);
    }).await.expect("replacement watch cancellation timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_rotation_reauthorizes_after_read_before_overwrite() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};
    use std::sync::atomic::AtomicUsize;

    struct RemoveHooks;
    impl Drop for RemoveHooks {
        fn drop(&mut self) {
            for name in [
                "catalog_rotation_read_complete",
                "catalog_rotation_read_ready",
                "catalog_secret_write_complete",
            ] {
                fail::remove(name);
            }
        }
    }
    let directory = tempfile::tempdir().expect("secret fixture directory");
    let server = test_util::TestHarness::default()
        .data_directory(directory.path())
        .with_system_parameter_default("enable_rbac_checks".into(), "true".into())
        .start()
        .await;
    tokio::time::timeout(Duration::from_secs(30), async {
        let ddl = server
            .connect()
            .internal()
            .await
            .expect("connect DDL client");
        for sql in [
            "CREATE ROLE key_owner",
            "CREATE ROLE next_owner",
            "GRANT USAGE ON DATABASE materialize TO key_owner",
            "GRANT USAGE ON SCHEMA public TO key_owner",
            "CREATE CONNECTION rotation_admission TO SSH TUNNEL (HOST 'localhost', USER 'mz')",
            "ALTER CONNECTION rotation_admission OWNER TO key_owner",
        ] {
            batch_execute(&ddl, Sql::new(sql)).await.expect(sql);
        }
        let id: String = query_one(
            &ddl,
            Sql::new("SELECT id FROM mz_connections WHERE name = 'rotation_admission'"),
            &[],
        )
        .await
        .expect("connection ID")
        .get(0);
        let path = directory.path().join("secrets").join(id);
        let original = mz_ore::secure::Zeroizing::new(
            tokio::fs::read(&path).await.expect("original key bytes"),
        );
        let client = server
            .connect()
            .user("key_owner")
            .await
            .expect("connect owner");
        let _hooks = RemoveHooks;
        let read_done = Arc::new(AtomicBool::new(false));
        let writes = Arc::new(AtomicUsize::new(0));
        fail::cfg("catalog_rotation_read_ready", "return").expect("hold read completion");
        fail::cfg_callback("catalog_rotation_read_complete", {
            let done = Arc::clone(&read_done);
            move || {
                done.store(true, Ordering::SeqCst);
            }
        })
        .expect("observe read");
        fail::cfg_callback("catalog_secret_write_complete", {
            let writes = Arc::clone(&writes);
            move || {
                writes.fetch_add(1, Ordering::SeqCst);
            }
        })
        .expect("observe writes");
        let rotation = task::spawn(|| "rotation authorization", async move {
            batch_execute(
                &client,
                Sql::new("ALTER CONNECTION rotation_admission ROTATE KEYS"),
            )
            .await
        })
        .abort_on_drop();
        while !read_done.load(Ordering::SeqCst) {
            assert!(
                !rotation.is_finished(),
                "rotation ended before read completion"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        batch_execute(
            &ddl,
            Sql::new("ALTER CONNECTION rotation_admission OWNER TO next_owner"),
        )
        .await
        .expect("transfer ownership before overwrite");
        fail::remove("catalog_rotation_read_ready");
        let PostgresError::Postgres(error) =
            rotation.await.expect_err("ownership must be rechecked")
        else {
            panic!("expected PostgreSQL authorization error");
        };
        assert_eq!(
            error.unwrap_db_error().code(),
            &SqlState::INSUFFICIENT_PRIVILEGE
        );
        assert_eq!(
            writes.load(Ordering::SeqCst),
            0,
            "unauthorized rotation must not write"
        );
        let stored = mz_ore::secure::Zeroizing::new(
            tokio::fs::read(&path).await.expect("unchanged key bytes"),
        );
        assert!(
            stored.as_slice() == original.as_slice(),
            "rejected rotation must preserve external keys"
        );
    })
    .await
    .expect("rotation authorization timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_secret_cleans_up_after_publication_authorization_failure() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};
    use std::sync::atomic::AtomicUsize;

    struct RemoveHooks;
    impl Drop for RemoveHooks {
        fn drop(&mut self) {
            fail::remove("catalog_secret_write_complete");
            fail::remove("catalog_secret_write_ready");
        }
    }

    let directory = tempfile::tempdir().expect("secret fixture directory");
    let server = test_util::TestHarness::default()
        .data_directory(directory.path())
        .with_system_parameter_default("enable_rbac_checks".into(), "true".into())
        .start()
        .await;
    tokio::time::timeout(Duration::from_secs(30), async {
        let ddl = server
            .connect()
            .internal()
            .await
            .expect("connect DDL client");
        for sql in [
            "CREATE ROLE secret_creator",
            "CREATE SCHEMA secret_destination",
            "GRANT USAGE ON DATABASE materialize TO secret_creator",
            "GRANT USAGE, CREATE ON SCHEMA secret_destination TO secret_creator",
        ] {
            batch_execute(&ddl, Sql::new(sql)).await.expect(sql);
        }
        let client = server
            .connect()
            .user("secret_creator")
            .await
            .expect("connect creator");
        let _hooks = RemoveHooks;
        let writes = Arc::new(AtomicUsize::new(0));
        fail::cfg("catalog_secret_write_ready", "return").expect("hold completed write");
        fail::cfg_callback("catalog_secret_write_complete", {
            let writes = Arc::clone(&writes);
            move || {
                writes.fetch_add(1, Ordering::SeqCst);
            }
        })
        .expect("count external write completions");
        let create =
            task::spawn(|| "secret publication authorization", async move {
                batch_execute(&client, Sql::new(
                "CREATE SECRET secret_destination.pending_secret AS 'cleanup-fixture-value'",
            )).await
            })
            .abort_on_drop();
        while writes.load(Ordering::SeqCst) == 0 {
            assert!(
                !create.is_finished(),
                "CREATE ended before external write completion"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let secret_dir = directory.path().join("secrets");
        let mut entries = tokio::fs::read_dir(&secret_dir)
            .await
            .expect("list external secrets");
        let stored = entries
            .next_entry()
            .await
            .expect("read external entry")
            .expect("external write precedes publication")
            .path();
        assert_eq!(
            tokio::fs::read(&stored).await.expect("stored value"),
            b"cleanup-fixture-value"
        );
        batch_execute(
            &ddl,
            Sql::new("REVOKE CREATE ON SCHEMA secret_destination FROM secret_creator"),
        )
        .await
        .expect("revoke publication privilege");
        fail::remove("catalog_secret_write_ready");
        let PostgresError::Postgres(error) =
            create.await.expect_err("current CREATE privilege required")
        else {
            panic!("expected PostgreSQL authorization error");
        };
        assert_eq!(
            error.unwrap_db_error().code(),
            &SqlState::INSUFFICIENT_PRIVILEGE
        );
        assert_eq!(
            writes.load(Ordering::SeqCst),
            1,
            "publication rejection must not repeat the write"
        );
        assert_eq!(
            tokio::fs::metadata(&stored)
                .await
                .expect_err("unpublished secret removed")
                .kind(),
            std::io::ErrorKind::NotFound
        );
        assert_eq!(
            query_one(
                &ddl,
                Sql::new("SELECT count(*) FROM mz_secrets WHERE name = 'pending_secret'",),
                &[]
            )
            .await
            .expect("catalog lookup")
            .get::<_, i64>(0),
            0
        );
    })
    .await
    .expect("secret publication cleanup timed out");
}

struct ReplacementCompletionGate(Arc<AtomicBool>);

impl ReplacementCompletionGate {
    fn install() -> Self {
        let completed = Arc::new(AtomicBool::new(false));
        fail::cfg("catalog_replacement_frontier_ready", "return")
            .expect("pause completed frontier");
        fail::cfg_callback("catalog_replacement_frontier_complete", {
            let completed = Arc::clone(&completed);
            move || completed.store(true, Ordering::SeqCst)
        })
        .expect("observe real frontier completion");
        Self(completed)
    }

    async fn wait(&self) {
        while !self.0.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

impl Drop for ReplacementCompletionGate {
    fn drop(&mut self) {
        fail::remove("catalog_replacement_frontier_ready");
        fail::remove("catalog_replacement_frontier_complete");
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_replacement_cancel_or_disconnect_after_frontier_completion() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "enable_replacement_materialized_views".into(),
            "true".into(),
        )
        .start()
        .await;
    struct RemoveCancellationHook;
    impl Drop for RemoveCancellationHook {
        fn drop(&mut self) {
            fail::remove("catalog_connection_cancel_signaled");
        }
    }
    for disconnect in [false, true] {
        tokio::time::timeout(Duration::from_secs(30), async {
            let ddl = server.connect().await.expect("connect DDL client");
            let (client, connection) = server.connect().with_handle().await.expect("connect APPLY client");
            let mut connection = Some(connection.abort_on_drop());
            for sql in ["SET statement_timeout = 0", "CREATE TEMP TABLE handoff_marker (a int)"] {
                batch_execute(&client, Sql::new(sql)).await.expect(sql);
            }
            let adapter = server.inner.adapter_client();
            let catalog = adapter.catalog_snapshot_expensive().await;
            let owner = catalog.entries().find(|entry| entry.name().item == "handoff_marker")
                .expect("session marker exists").conn_id().expect("temporary marker owner").clone();
            drop(catalog);
            for sql in [
                "CREATE TABLE handoff_input (a int)",
                "INSERT INTO handoff_input VALUES (1)",
                "CREATE MATERIALIZED VIEW handoff_target AS SELECT a FROM handoff_input",
                "CREATE REPLACEMENT MATERIALIZED VIEW handoff_replacement FOR handoff_target AS SELECT a + 10 AS a FROM handoff_input",
            ] {
                batch_execute(&ddl, Sql::new(sql)).await.expect(sql);
            }
            let identities = "SELECT array_agg(id::text ORDER BY name) FROM mz_materialized_views WHERE name IN ('handoff_target', 'handoff_replacement')";
            let before: Vec<String> = query_one(&ddl, Sql::new(identities), &[])
                .await.expect("original identities").get(0);
            let pid: i32 = query_one(&client, Sql::new("SELECT pg_backend_pid()"), &[])
                .await.expect("APPLY PID").get(0);
            let gate = ReplacementCompletionGate::install();
            let apply = task::spawn(|| "cancel completed replacement", async move {
                let result = batch_execute(&client, Sql::new(
                    "ALTER MATERIALIZED VIEW handoff_target APPLY REPLACEMENT handoff_replacement",
                )).await;
                (client, result)
            }).abort_on_drop();
            gate.wait().await;
            let client = if disconnect {
                let _cancellation_hook = RemoveCancellationHook;
                let canceled = Arc::new(AtomicBool::new(false));
                fail::cfg_callback("catalog_connection_cancel_signaled", {
                    let canceled = Arc::clone(&canceled);
                    move || canceled.store(true, Ordering::SeqCst)
                }).expect("observe socket-triggered cancellation");
                connection.take().expect("connection task").abort_and_wait().await;
                let (_, result) = apply.await;
                assert!(result.is_err(), "closed socket cannot return APPLY success");
                while !canceled.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                // Pgwire needs the execution context back before it can terminate.
                drop(gate);
                loop {
                    let catalog = adapter.catalog_snapshot_expensive().await;
                    if !catalog.state().has_temporary_namespace(&owner)
                        && catalog.state().get_temp_items(&owner).count() == 0 { break; }
                    drop(catalog);
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                server.connect().await.expect("new connection after abandoned APPLY")
            } else {
                assert!(query_one(&ddl, Sql::new("SELECT pg_cancel_backend($1::int4)"), &[&pid])
                    .await.expect("acknowledged cancellation").get::<_, bool>(0));
                assert!(!apply.is_finished(), "completed command remains parked before acceptance");
                drop(gate);
                let (client, result) = apply.await;
                let PostgresError::Postgres(error) = result.expect_err("completed witness cannot bypass cancellation") else {
                    panic!("expected PostgreSQL cancellation error");
                };
                assert_eq!(error.unwrap_db_error().code(), &SqlState::QUERY_CANCELED);
                client
            };
            let after: Vec<String> = query_one(&ddl, Sql::new(identities), &[])
                .await.expect("identities after cancellation").get(0);
            assert_eq!(before, after, "cancellation must not apply the replacement");
            assert_eq!(query_one(&client, Sql::new("SELECT a FROM handoff_target"), &[])
                .await.expect("reuse canceled connection").get::<_, i32>(0), 1);
            batch_execute(&client, Sql::new(
                "ALTER MATERIALIZED VIEW handoff_target APPLY REPLACEMENT handoff_replacement",
            )).await.expect("fresh APPLY succeeds");
            assert_eq!(query_one(&client, Sql::new("SELECT a FROM handoff_target"), &[])
                .await.expect("replacement result").get::<_, i32>(0), 11);
            batch_execute(&ddl, Sql::new("DROP TABLE handoff_input CASCADE"))
                .await.expect("remove pair fixture");
            batch_execute(&client, Sql::new("DROP TABLE IF EXISTS handoff_marker"))
                .await.expect("remove session marker");
        }).await.expect("replacement completion cancellation timed out");
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_replacement_completed_witness_rebinds_to_stalled_pair() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "enable_replacement_materialized_views".into(),
            "true".into(),
        )
        .with_system_parameter_default("enable_alter_swap".into(), "true".into())
        .start()
        .await;
    tokio::time::timeout(Duration::from_secs(60), async {
        let ddl = server.connect().await.expect("connect DDL client");
        for sql in [
            "CREATE CLUSTER handoff_stalled REPLICAS ()",
            "CREATE SCHEMA handoff_left",
            "CREATE SCHEMA handoff_right",
            "CREATE TABLE handoff_input (a int)",
            "INSERT INTO handoff_input VALUES (1)",
            "CREATE MATERIALIZED VIEW handoff_left.target AS SELECT a FROM handoff_input",
            "CREATE REPLACEMENT MATERIALIZED VIEW handoff_left.replacement FOR handoff_left.target AS SELECT a + 10 AS a FROM handoff_input",
            "CREATE MATERIALIZED VIEW handoff_right.target IN CLUSTER handoff_stalled AS SELECT a + 20 AS a FROM handoff_input",
            "CREATE REPLACEMENT MATERIALIZED VIEW handoff_right.replacement FOR handoff_right.target IN CLUSTER handoff_stalled AS SELECT a + 30 AS a FROM handoff_input",
        ] {
            batch_execute(&ddl, Sql::new(sql)).await.expect(sql);
        }
        let http = reqwest::Client::new();
        let url = format!("http://{}/api/coordinator/dump", server.internal_http_local_addr());
        let watch_ids = || unfulfilled_controller_watch_ids(&http, &url);
        let baseline = watch_ids().await;
        let client = server.connect().await.expect("connect APPLY client");
        let gate = ReplacementCompletionGate::install();
        let apply = task::spawn(|| "rebind completed replacement", async move {
            batch_execute(&client, Sql::new(
                "ALTER MATERIALIZED VIEW handoff_left.target APPLY REPLACEMENT handoff_left.replacement",
            )).await
        }).abort_on_drop();
        gate.wait().await;
        batch_execute(&ddl, Sql::new("ALTER SCHEMA handoff_left SWAP WITH handoff_right"))
            .await.expect("swap after true completion");
        drop(gate);
        loop {
            if !watch_ids().await.is_subset(&baseline) { break; }
            assert!(!apply.is_finished(), "old completed witness cannot apply the stalled rebound pair");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!apply.is_finished(), "rebound pair must wait for its own progress");
        assert_eq!(query_one(&ddl, Sql::new(
            "SELECT count(*) FROM mz_materialized_views m JOIN mz_schemas s ON m.schema_id = s.id WHERE s.name IN ('handoff_left', 'handoff_right')",
        ), &[]).await.expect("both pairs still exist").get::<_, i64>(0), 4);
        batch_execute(&ddl, Sql::new(
            "CREATE CLUSTER REPLICA handoff_stalled.r1 SIZE 'scale=1,workers=1'",
        )).await.expect("allow rebound frontier progress");
        apply.await.expect("rebound APPLY succeeds");
        assert_eq!(query_one(&ddl, Sql::new("SELECT a FROM handoff_left.target"), &[])
            .await.expect("rebound target result").get::<_, i32>(0), 31);
        assert_eq!(query_one(&ddl, Sql::new("SELECT a FROM handoff_right.target"), &[])
            .await.expect("original target unchanged").get::<_, i32>(0), 1);
        assert_eq!(query_one(&ddl, Sql::new(
            "SELECT count(*) FROM mz_materialized_views m JOIN mz_schemas s ON m.schema_id = s.id WHERE s.name = 'handoff_right'",
        ), &[]).await.expect("original pair preserved").get::<_, i64>(0), 2);
        assert_eq!(watch_ids().await, baseline, "replacement watches must be cleaned up");
    }).await.expect("completed replacement rebinding timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_replacement_drop_replays_without_frontier_progress() {
    use mz_adapter::session::SessionConfig;
    use mz_auth::{Authenticated, AuthenticatorKind};
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};
    use std::collections::BTreeSet;

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "enable_replacement_materialized_views".into(),
            "true".into(),
        )
        .start()
        .await;
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut ddl = server.connect().await.unwrap();
        for sql in [
            "CREATE CLUSTER replay_cluster REPLICAS ()",
            "CREATE TABLE replay_input (a int)",
        ] {
            batch_execute(&ddl, Sql::new(sql)).await.expect(sql);
        }
        // A fresh HTTP observer starts a session and waits for catalog visibility.
        // Start this observer before the gate and send dumps directly to the coordinator.
        let adapter = server.inner.adapter_client();
        let session = adapter.new_session(
            SessionConfig {
                conn_id: adapter.new_conn_id().expect("observer connection ID"),
                uuid: uuid::Uuid::new_v4(),
                user: "materialize".into(),
                client_ip: Some(Ipv4Addr::LOCALHOST.into()),
                external_metadata_rx: None,
                helm_chart_version: None,
                authenticator_kind: AuthenticatorKind::None,
                groups: None,
            },
            Authenticated,
        );
        let observer = adapter.startup(session).await.expect("observer startup");
        let watch_ids = || async {
            let state = observer.dump_coordinator_state().await.expect("coordinator dump");
            state["controller"]["unfulfilled_watch_sets"]
                .as_object()
                .expect("controller watch sets")
                .keys()
                .cloned()
                .collect::<BTreeSet<_>>()
        };
        for (if_exists, drop_target) in [(false, true), (true, true), (true, false)] {
            for sql in [
                "CREATE MATERIALIZED VIEW replay_target IN CLUSTER replay_cluster AS SELECT * FROM replay_input",
                "CREATE REPLACEMENT MATERIALIZED VIEW replay_replacement FOR replay_target IN CLUSTER replay_cluster AS SELECT * FROM replay_input",
            ] {
                batch_execute(&ddl, Sql::new(sql)).await.expect(sql);
            }
            let client = server.connect().await.unwrap();
            let baseline = watch_ids().await;
            let apply = task::spawn(|| "replacement drop replay", async move {
                let sql = if if_exists {
                    "ALTER MATERIALIZED VIEW IF EXISTS replay_target APPLY REPLACEMENT replay_replacement"
                } else {
                    "ALTER MATERIALIZED VIEW replay_target APPLY REPLACEMENT replay_replacement"
                };
                let result = batch_execute(&client, Sql::new(sql)).await;
                (client, result)
            }).abort_on_drop();
            let registered = loop {
                let current = watch_ids().await;
                let added: BTreeSet<_> = current.difference(&baseline).cloned().collect();
                if !added.is_empty() { break added; }
                assert!(!apply.is_finished(), "replacement must wait without replicas");
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            let drop = if drop_target {
                "DROP MATERIALIZED VIEW replay_target CASCADE"
            } else {
                "DROP MATERIALIZED VIEW replay_replacement"
            };
            let (release, parked) = CatalogVisibilityGate::install("group_commit_before_apply_write");
            let drop = task::spawn(|| "drop replacement operand behind visibility", async move {
                let result = batch_execute(&ddl, Sql::new(drop)).await;
                (ddl, result)
            }).abort_on_drop();
            tokio::time::timeout(Duration::from_secs(5), async {
                parked.await.expect("builtin writer parked");
                while !watch_ids().await.is_disjoint(&registered) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.expect("drop must publish and unregister the obsolete watch before visibility");
            assert!(tokio::time::timeout(Duration::from_millis(100), async {
                while !apply.is_finished() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.is_err(), "APPLY success and errors must wait for the observed catalog's builtin visibility");
            assert!(!drop.is_finished(), "DROP response must wait for builtin visibility");
            release.release();
            let (returned_ddl, result) = drop.await;
            ddl = returned_ddl;
            result.expect("drop operand");
            let (client, result) = tokio::time::timeout(Duration::from_secs(5), apply)
                .await.expect("catalog drop must wake the stalled APPLY");
            if if_exists && drop_target {
                result.expect("missing IF EXISTS target is a no-op");
            } else {
                let PostgresError::Postgres(error) = result.expect_err("missing replacement operand") else {
                    panic!("expected a PostgreSQL error");
                };
                let error = error.unwrap_db_error();
                let missing = if drop_target { "replay_target" } else { "replay_replacement" };
                assert_eq!(error.message(), format!("unknown catalog item '{missing}'"));
            }
            assert!(watch_ids().await.is_disjoint(&registered), "obsolete watches must be uninstalled");
            assert_eq!(query_one(&client, Sql::new("SELECT 1"), &[]).await.unwrap().get::<_, i32>(0), 1);
            batch_execute(&ddl, Sql::new("DROP MATERIALIZED VIEW IF EXISTS replay_target CASCADE")).await.unwrap();
        }
    }).await.expect("replacement drop replay timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_replacement_rebinds_both_names_after_schema_swap() {
    use mz_postgres_util::{Sql, batch_execute, query_one};
    use std::collections::BTreeSet;

    let server = test_util::TestHarness::default()
        .with_system_parameter_default("enable_alter_swap".into(), "true".into())
        .with_system_parameter_default(
            "enable_replacement_materialized_views".into(),
            "true".into(),
        )
        .start()
        .await;
    tokio::time::timeout(Duration::from_secs(60), async {
        let ddl = server.connect().await.unwrap();
        for sql in [
            "CREATE CLUSTER rebind_cluster REPLICAS ()",
            "CREATE SCHEMA replacement_left",
            "CREATE SCHEMA replacement_right",
            "CREATE TABLE rebind_input (a int)",
            "CREATE MATERIALIZED VIEW replacement_left.target IN CLUSTER rebind_cluster AS SELECT * FROM rebind_input",
            "CREATE REPLACEMENT MATERIALIZED VIEW replacement_left.replacement FOR replacement_left.target IN CLUSTER rebind_cluster AS SELECT * FROM rebind_input",
            "CREATE MATERIALIZED VIEW replacement_right.target IN CLUSTER rebind_cluster AS SELECT * FROM rebind_input",
            "CREATE REPLACEMENT MATERIALIZED VIEW replacement_right.replacement FOR replacement_right.target IN CLUSTER rebind_cluster AS SELECT * FROM rebind_input",
        ] {
            batch_execute(&ddl, Sql::new(sql)).await.expect(sql);
        }
        let http = reqwest::Client::new();
        let url = format!("http://{}/api/coordinator/dump", server.internal_http_local_addr());
        let watch_ids = || unfulfilled_controller_watch_ids(&http, &url);
        let baseline = watch_ids().await;
        let client = server.connect().await.unwrap();
        let apply = task::spawn(|| "replacement name replay", async move {
            batch_execute(&client, Sql::new(
                "ALTER MATERIALIZED VIEW IF EXISTS replacement_left.target APPLY REPLACEMENT replacement_left.replacement"
            )).await
        }).abort_on_drop();
        let original = loop {
            let added: BTreeSet<_> = watch_ids().await.difference(&baseline).cloned().collect();
            if !added.is_empty() { break added; }
            assert!(!apply.is_finished());
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        batch_execute(&ddl, Sql::new("ALTER SCHEMA replacement_left SWAP WITH replacement_right")).await.unwrap();
        loop {
            let current = watch_ids().await;
            if current.is_disjoint(&original) && !current.is_subset(&baseline) { break; }
            assert!(!apply.is_finished(), "a different valid pair must restart preparation");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        batch_execute(&ddl, Sql::new("DROP SCHEMA replacement_right CASCADE")).await.unwrap();
        assert_eq!(query_one(&ddl, Sql::new(
            "SELECT count(*) FROM mz_materialized_views m JOIN mz_schemas s ON m.schema_id = s.id WHERE s.name = 'replacement_left'"
        ), &[]).await.unwrap().get::<_, i64>(0), 2);
        batch_execute(&ddl, Sql::new("DROP MATERIALIZED VIEW replacement_left.target CASCADE")).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), apply).await
            .expect("rebound target drop must wake APPLY")
            .expect("IF EXISTS must use the current target name, not the dropped original identity");
        assert_eq!(watch_ids().await, baseline);
    }).await.expect("replacement name replay timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_replacement_replay_rechecks_both_owners_while_stalled() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};
    use std::collections::BTreeSet;

    let server = test_util::TestHarness::default()
        .with_system_parameter_default("enable_rbac_checks".into(), "true".into())
        .with_system_parameter_default(
            "enable_replacement_materialized_views".into(),
            "true".into(),
        )
        .start()
        .await;
    tokio::time::timeout(Duration::from_secs(60), async {
        let ddl = server.connect().internal().await.unwrap();
        for sql in [
            "CREATE ROLE replacement_owner",
            "CREATE ROLE replacement_other",
            "GRANT USAGE ON DATABASE materialize TO replacement_owner",
            "GRANT USAGE ON SCHEMA public TO replacement_owner",
            "CREATE CLUSTER owner_cluster REPLICAS ()",
            "CREATE TABLE owner_input (a int)",
            "CREATE MATERIALIZED VIEW owner_target IN CLUSTER owner_cluster AS SELECT * FROM owner_input",
            "CREATE REPLACEMENT MATERIALIZED VIEW owner_replacement FOR owner_target IN CLUSTER owner_cluster AS SELECT * FROM owner_input",
        ] {
            batch_execute(&ddl, Sql::new(sql)).await.expect(sql);
        }
        let http = reqwest::Client::new();
        let url = format!("http://{}/api/coordinator/dump", server.internal_http_local_addr());
        let watch_ids = || unfulfilled_controller_watch_ids(&http, &url);
        for revoke in [
            "ALTER MATERIALIZED VIEW owner_target OWNER TO replacement_other",
            "ALTER MATERIALIZED VIEW owner_replacement OWNER TO replacement_other",
        ] {
            for sql in [
                "ALTER MATERIALIZED VIEW owner_target OWNER TO replacement_owner",
                "ALTER MATERIALIZED VIEW owner_replacement OWNER TO replacement_owner",
            ] {
                batch_execute(&ddl, Sql::new(sql)).await.expect(sql);
            }
            let baseline = watch_ids().await;
            let client = server.connect().user("replacement_owner").await.unwrap();
            let apply = task::spawn(|| "replacement ownership replay", async move {
                batch_execute(&client, Sql::new(
                    "ALTER MATERIALIZED VIEW owner_target APPLY REPLACEMENT owner_replacement"
                )).await
            }).abort_on_drop();
            let registered = loop {
                let added: BTreeSet<_> = watch_ids().await.difference(&baseline).cloned().collect();
                if !added.is_empty() { break added; }
                assert!(!apply.is_finished(), "authorized APPLY must wait without replicas");
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            batch_execute(&ddl, Sql::new(revoke)).await.expect(revoke);
            let result = tokio::time::timeout(Duration::from_secs(5), apply).await
                .expect("ownership loss must wake stalled APPLY");
            let PostgresError::Postgres(error) = result.expect_err("ownership is required for both operands") else {
                panic!("expected a PostgreSQL authorization error");
            };
            assert_eq!(error.unwrap_db_error().code(), &SqlState::INSUFFICIENT_PRIVILEGE);
            assert!(watch_ids().await.is_disjoint(&registered));
            assert_eq!(query_one(&ddl, Sql::new(
                "SELECT count(*) FROM mz_materialized_views WHERE name IN ('owner_target', 'owner_replacement')"
            ), &[]).await.unwrap().get::<_, i64>(0), 2);
        }
    }).await.expect("replacement ownership replay timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_alter_secret_authorizes_before_external_overwrite() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    let directory = tempfile::tempdir().expect("secret fixture directory");
    let server = test_util::TestHarness::default()
        .data_directory(directory.path())
        .with_system_parameter_default("enable_rbac_checks".into(), "true".into())
        .start()
        .await;
    tokio::time::timeout(Duration::from_secs(30), async {
        let ddl = server
            .connect()
            .internal()
            .await
            .expect("connect DDL client");
        for sql in [
            "CREATE ROLE secret_writer",
            "CREATE ROLE secret_other",
            "GRANT USAGE ON DATABASE materialize TO secret_writer",
            "GRANT USAGE ON SCHEMA public TO secret_writer",
            "CREATE SECRET effect_secret AS 'initial-value'",
            "ALTER SECRET effect_secret OWNER TO secret_writer",
        ] {
            batch_execute(&ddl, Sql::new(sql)).await.expect(sql);
        }
        let id: String = query_one(
            &ddl,
            Sql::new("SELECT id::text FROM mz_secrets WHERE name = 'effect_secret'"),
            &[],
        )
        .await
        .expect("secret identity")
        .get(0);
        let path = directory.path().join("secrets").join(id);
        assert_eq!(
            tokio::fs::read(&path).await.expect("created payload"),
            b"initial-value"
        );
        let writer = server
            .connect()
            .user("secret_writer")
            .await
            .expect("connect owner");
        batch_execute(
            &writer,
            Sql::new("ALTER SECRET effect_secret AS 'updated-value'"),
        )
        .await
        .expect("authorized overwrite");
        assert_eq!(
            tokio::fs::read(&path).await.expect("overwritten payload"),
            b"updated-value"
        );
        batch_execute(
            &ddl,
            Sql::new("ALTER SECRET effect_secret OWNER TO secret_other"),
        )
        .await
        .expect("revoke ownership");
        let result = batch_execute(
            &writer,
            Sql::new("ALTER SECRET effect_secret AS 'forbidden-value'"),
        )
        .await;
        let PostgresError::Postgres(error) = result.expect_err("current ownership is required")
        else {
            panic!("expected PostgreSQL authorization error");
        };
        assert_eq!(
            error.unwrap_db_error().code(),
            &SqlState::INSUFFICIENT_PRIVILEGE
        );
        assert_eq!(
            tokio::fs::read(&path)
                .await
                .expect("payload after rejection"),
            b"updated-value"
        );
        batch_execute(&ddl, Sql::new("ALTER SECRET effect_secret AS NULL"))
            .await
            .expect_err("invalid contents must not reach the store");
        assert_eq!(
            tokio::fs::read(&path)
                .await
                .expect("payload after invalid value"),
            b"updated-value"
        );
    })
    .await
    .expect("secret overwrite admission timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_webhook_preparation_is_cancelable_without_blocking_ddl() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    struct RemoveHook;
    impl Drop for RemoveHook {
        fn drop(&mut self) {
            fail::remove("catalog_webhook_preparation_ready");
            fail::remove("catalog_webhook_preparation_complete");
        }
    }

    let server = test_util::TestHarness::default().start().await;
    let _hook = RemoveHook;
    let prepared = Arc::new(AtomicBool::new(false));
    fail::cfg("catalog_webhook_preparation_ready", "return").expect("park webhook preparation");
    fail::cfg_callback("catalog_webhook_preparation_complete", {
        let prepared = Arc::clone(&prepared);
        move || {
            prepared.store(true, Ordering::SeqCst);
        }
    })
    .expect("install webhook preparation gate");
    tokio::time::timeout(Duration::from_secs(30), async {
        let client = server.connect().await.expect("connect webhook client");
        let other = server.connect().await.expect("connect independent client");
        batch_execute(&client, Sql::new("CREATE CLUSTER webhook_test REPLICAS ()"))
            .await
            .expect("create webhook cluster");
        let cancel = client.cancel_token();
        let create = task::spawn(|| "cancel webhook preparation", async move {
            let result = batch_execute(
                &client,
                Sql::new(
                    "CREATE SOURCE pending_webhook IN CLUSTER webhook_test \
                 FROM WEBHOOK BODY FORMAT BYTES \
                 CHECK (WITH (HEADERS) headers->'signature' = 'test')",
                ),
            )
            .await;
            (client, result)
        })
        .abort_on_drop();
        while !prepared.load(Ordering::SeqCst) {
            if create.is_finished() {
                let (_, result) = create.await;
                panic!("webhook ended before reaching preparation gate: {result:?}");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        batch_execute(
            &other,
            Sql::new("CREATE TABLE independent_webhook_work (a int)"),
        )
        .await
        .expect("independent DDL must progress while CHECK is parked");
        assert!(!create.is_finished(), "CHECK must still be parked");
        cancel
            .cancel_query(postgres::NoTls)
            .await
            .expect("cancel webhook creation");
        let (client, result) = create.await;
        let PostgresError::Postgres(error) = result.expect_err("webhook must be canceled") else {
            panic!("expected PostgreSQL cancellation error");
        };
        assert_eq!(error.unwrap_db_error().code(), &SqlState::QUERY_CANCELED);
        let row = query_one(
            &client,
            Sql::new("SELECT count(*) FROM mz_catalog.mz_sources WHERE name = 'pending_webhook'"),
            &[],
        )
        .await
        .expect("reuse canceled connection");
        assert_eq!(
            row.get::<_, i64>(0),
            0,
            "canceled webhook must not be published"
        );
    })
    .await
    .expect("webhook preparation cancellation timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_semantic_view_index_execution_routes() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        for sql in [
            "CREATE VIEW routed_view AS SELECT 1 AS a",
            "CREATE INDEX routed_index ON routed_view (a)",
            "BEGIN; CREATE VIEW deferred_view AS SELECT 2 AS a; COMMIT",
            "BEGIN; CREATE INDEX deferred_index ON deferred_view (a); COMMIT",
            "EXPLAIN LOCALLY OPTIMIZED PLAN FOR CREATE VIEW explain_only_view AS SELECT 3 AS a",
            "EXPLAIN PLAN FOR CREATE INDEX explain_only_index ON routed_view (a)",
            "EXPLAIN LOCALLY OPTIMIZED PLAN FOR CREATE OR REPLACE VIEW routed_view AS SELECT 9 AS a",
            "EXPLAIN LOCALLY OPTIMIZED PLAN FOR REPLAN VIEW routed_view",
            "EXPLAIN PLAN FOR REPLAN INDEX routed_index",
        ] {
            batch_execute(&client, Sql::new(sql)).await.unwrap();
        }
        let row = query_one(
            &client,
            Sql::new("SELECT routed_view.a, deferred_view.a FROM routed_view, deferred_view"),
            &[],
        ).await.unwrap();
        assert_eq!(row.get::<_, i32>(0), 1);
        assert_eq!(row.get::<_, i32>(1), 2);
        let row = query_one(
            &client,
            Sql::new("SELECT (SELECT count(*) FROM mz_indexes WHERE name IN ('routed_index', 'deferred_index')), (SELECT count(*) FROM mz_views WHERE name = 'explain_only_view'), (SELECT count(*) FROM mz_indexes WHERE name = 'explain_only_index')"),
            &[],
        ).await.unwrap();
        assert_eq!(row.get::<_, i64>(0), 2);
        assert_eq!(row.get::<_, i64>(1), 0);
        assert_eq!(row.get::<_, i64>(2), 0);
    }).await.expect("semantic view/index routing timed out");
}

// These failpoints are process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_view_reuses_prepared_expression() {
    use std::sync::atomic::AtomicUsize;

    use mz_postgres_util::{Sql, batch_execute, query_one};

    struct RemoveHooks;
    impl Drop for RemoveHooks {
        fn drop(&mut self) {
            fail::remove("catalog_view_optimize_ready");
            fail::remove("catalog_view_reoptimization");
            fail::remove("catalog_view_expression_cached");
        }
    }

    let server = test_util::TestHarness::default()
        .with_system_parameter_default("enable_expression_cache".into(), "true".into())
        .start()
        .await;
    let client = server.connect().await.unwrap();
    let _hooks = RemoveHooks;
    let prepared = Arc::new(AtomicUsize::new(0));
    let fallback = Arc::new(AtomicUsize::new(0));
    let cached = Arc::new(AtomicUsize::new(0));
    for (name, count) in [
        ("catalog_view_optimize_ready", Arc::clone(&prepared)),
        ("catalog_view_reoptimization", Arc::clone(&fallback)),
        ("catalog_view_expression_cached", Arc::clone(&cached)),
    ] {
        fail::cfg_callback(name, move || {
            count.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        for (sql, cache_writes) in [
            ("CREATE VIEW reused AS SELECT 1 AS a", 1),
            ("CREATE OR REPLACE VIEW reused AS SELECT 2 AS a", 1),
            ("CREATE VIEW IF NOT EXISTS reused AS SELECT 3 AS a", 1),
            ("CREATE VIEW IF NOT EXISTS new_view AS SELECT 4 AS a", 1),
            ("CREATE TEMP VIEW temp_reused AS SELECT 1 AS a", 0),
            ("CREATE OR REPLACE TEMP VIEW temp_reused AS SELECT 2 AS a", 0),
            ("CREATE TEMP VIEW IF NOT EXISTS temp_reused AS SELECT 3 AS a", 0),
            ("CREATE TEMP VIEW IF NOT EXISTS temp_new AS SELECT 4 AS a", 0),
        ] {
            prepared.store(0, Ordering::SeqCst);
            cached.store(0, Ordering::SeqCst);
            batch_execute(&client, Sql::new(sql)).await.unwrap();
            assert_eq!(prepared.load(Ordering::SeqCst), 1, "{sql}");
            assert_eq!(cached.load(Ordering::SeqCst), cache_writes, "{sql}");
            assert_eq!(
                fallback.load(Ordering::SeqCst),
                0,
                "catalog application must reuse the accepted expression: {sql}"
            );
        }
        let row = query_one(
            &client,
            Sql::new("SELECT reused.a, new_view.a, temp_reused.a, temp_new.a FROM reused, new_view, temp_reused, temp_new"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(row.get::<_, i32>(0), 2);
        assert_eq!(row.get::<_, i32>(1), 4);
        assert_eq!(row.get::<_, i32>(2), 2);
        assert_eq!(row.get::<_, i32>(3), 4);
    })
    .await
    .expect("prepared view expression reuse timed out");
}

fn ddl_phase_count(server: &test_util::TestServer, phase: &str) -> u64 {
    server
        .metrics_registry
        .gather()
        .iter()
        .filter(|family| family.name() == "mz_catalog_transact_phase_seconds")
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .any(|label| label.name() == "phase" && label.value() == phase)
        })
        .map(|metric| metric.get_histogram().get_sample_count())
        .sum()
}

fn index_preparation_counts(server: &test_util::TestServer) -> [u64; 3] {
    [
        "index_preparation",
        "index_repreparation",
        "index_notice_refresh",
    ]
    .map(|phase| ddl_phase_count(server, phase))
}

struct IndexPreparationCount(Arc<std::sync::atomic::AtomicUsize>);

impl IndexPreparationCount {
    fn install() -> Self {
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        fail::cfg_callback("catalog_index_optimize_ready", {
            let count = Arc::clone(&count);
            move || {
                count.fetch_add(1, Ordering::SeqCst);
                // Releasing the gate must leave the counter installed for retries.
                let _ = fail::eval("test_index_preparation_gate", |_| ());
            }
        })
        .unwrap();
        Self(count)
    }

    fn get(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Drop for IndexPreparationCount {
    fn drop(&mut self) {
        fail::remove("catalog_index_optimize_ready");
    }
}

struct MetricSinkPreparationCount(Arc<std::sync::atomic::AtomicUsize>);

impl MetricSinkPreparationCount {
    fn install() -> Self {
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        fail::cfg_callback("catalog_metric_sink_optimize_ready", {
            let count = Arc::clone(&count);
            move || {
                // A competing sink must be able to finish before the first is released.
                if count.fetch_add(1, Ordering::SeqCst) == 0 {
                    let _ = fail::eval("test_metric_sink_preparation_gate", |_| ());
                }
            }
        })
        .unwrap();
        Self(count)
    }

    fn get(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Drop for MetricSinkPreparationCount {
    fn drop(&mut self) {
        fail::remove("catalog_metric_sink_optimize_ready");
    }
}

// These failpoints are process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_metric_sink_reuses_preparation_after_unrelated_ddl() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default()
            .with_system_parameter_default("enable_metric_sink".into(), "true".into())
            .start()
            .await;
        let creator = server.connect().await.unwrap();
        let ddl = server.connect().await.unwrap();
        batch_execute(
            &ddl,
            Sql::new(
                "CREATE TABLE metrics (metric_name text, metric_type text,
                     labels map[text=>text], value double precision, help text)",
            ),
        )
        .await
        .unwrap();
        let prepared = MetricSinkPreparationCount::install();
        let (release, parked) = CatalogVisibilityGate::install("test_metric_sink_preparation_gate");
        let create = task::spawn(|| "metric sink preparation reuse", async move {
            batch_execute(
                &creator,
                Sql::new(
                    "CREATE METRIC SINK replay_sink IN CLUSTER quickstart FROM metrics
                     WITH (PREFIX = 'mz_metric_sink_replay_')",
                ),
            )
            .await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            batch_execute(&ddl, Sql::new("CREATE VIEW unrelated AS SELECT 42 AS a"))
                .await
                .unwrap();
            assert_eq!(
                query_one(&ddl, Sql::new("SELECT a FROM unrelated"), &[])
                    .await
                    .unwrap()
                    .get::<_, i32>(0),
                42
            );
            let catalog = server
                .inner
                .adapter_client()
                .catalog_snapshot_expensive()
                .await;
            assert!(catalog.entries().all(|e| e.name().item != "replay_sink"));
            assert!(!create.is_finished());
        })
        .await
        .expect("unrelated DDL and query must finish while metric sink preparation is paused");
        release.release();
        create.await.unwrap();
        assert_eq!(prepared.get(), 1, "unrelated DDL must reuse preparation");
        let catalog = server
            .inner
            .adapter_client()
            .catalog_snapshot_expensive()
            .await;
        let sink = catalog
            .entries()
            .find(|e| e.name().item == "replay_sink")
            .expect("successful sink must be published");
        assert!(sink.item().physical_plan().is_some());
    })
    .await
    .expect("metric sink preparation reuse timed out");
}

// These failpoints are process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_metric_sink_replay_rejects_overlapping_prefix() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default()
            .with_system_parameter_default("enable_metric_sink".into(), "true".into())
            .start()
            .await;
        let creator = server.connect().await.unwrap();
        let ddl = server.connect().await.unwrap();
        batch_execute(
            &ddl,
            Sql::new(
                "CREATE TABLE metrics (metric_name text, metric_type text,
                     labels map[text=>text], value double precision, help text)",
            ),
        )
        .await
        .unwrap();
        let prepared = MetricSinkPreparationCount::install();
        let (release, parked) = CatalogVisibilityGate::install("test_metric_sink_preparation_gate");
        let create = task::spawn(|| "metric sink prefix replay", async move {
            batch_execute(
                &creator,
                Sql::new(
                    "CREATE METRIC SINK first_sink IN CLUSTER quickstart FROM metrics
                     WITH (PREFIX = 'mz_metric_sink_replay_')",
                ),
            )
            .await
        })
        .abort_on_drop();
        let winner_id = tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            batch_execute(
                &ddl,
                Sql::new(
                    "CREATE METRIC SINK winner_sink IN CLUSTER quickstart FROM metrics
                     WITH (PREFIX = 'mz_metric_sink_replay_nested_')",
                ),
            )
            .await
            .unwrap();
            let catalog = server
                .inner
                .adapter_client()
                .catalog_snapshot_expensive()
                .await;
            assert!(catalog.entries().all(|e| e.name().item != "first_sink"));
            assert!(!create.is_finished());
            catalog
                .entries()
                .find(|e| e.name().item == "winner_sink")
                .expect("competing sink must commit before releasing preparation")
                .latest_global_id()
        })
        .await
        .expect("competing sink must not be blocked by the first preparation");
        release.release();
        let PostgresError::Postgres(error) = create.await.unwrap_err() else {
            panic!("expected a PostgreSQL prefix conflict error");
        };
        let error = error.unwrap_db_error();
        assert_contains!(error.message(), "conflicts with prefix");
        assert_contains!(error.message(), "winner_sink");
        assert_eq!(
            prepared.get(),
            2,
            "prefix conflict must reject before reoptimization"
        );
        let catalog = server
            .inner
            .adapter_client()
            .catalog_snapshot_expensive()
            .await;
        assert!(catalog.entries().all(|e| e.name().item != "first_sink"));
        assert_eq!(
            catalog
                .entries()
                .find(|e| e.name().item == "winner_sink")
                .unwrap()
                .latest_global_id(),
            winner_id
        );
    })
    .await
    .expect("metric sink prefix replay timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_role_command_preserves_rbac_warning() {
    use mz_postgres_util::{Sql, batch_execute};

    let server = test_util::TestHarness::default()
        .with_system_parameter_default("enable_rbac_checks".into(), "false".into())
        .start()
        .await;
    let notices = Arc::new(Mutex::new(Vec::new()));
    let client = server
        .connect()
        .notice_callback({
            let notices = Arc::clone(&notices);
            move |notice| {
                notices
                    .lock()
                    .expect("notice lock")
                    .push(notice.message().to_string())
            }
        })
        .await
        .expect("connect role client");
    batch_execute(&client, Sql::new("SET enable_session_rbac_checks = false"))
        .await
        .expect("disable session RBAC");
    for duplicate in [false, true] {
        notices.lock().expect("notice lock").clear();
        let result = batch_execute(&client, Sql::new("CREATE ROLE notice_role")).await;
        assert_eq!(
            result.is_err(),
            duplicate,
            "only the duplicate creation fails"
        );
        assert_eq!(
            notices
                .lock()
                .expect("notice lock")
                .iter()
                .filter(|notice| notice.starts_with("RBAC is disabled"))
                .count(),
            1
        );
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_cluster_status_publication_and_cleanup() {
    use mz_postgres_util::{Sql, batch_execute};

    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.expect("connect DDL client");
    let http = reqwest::Client::new();
    for sql in [
        "CREATE CLUSTER drop_status_cluster REPLICAS (r1 (SIZE 'scale=1,workers=1'), r2 (SIZE 'scale=1,workers=1'))",
        "CREATE CLUSTER REPLICA drop_status_cluster.r3 (SIZE 'scale=1,workers=1')",
        "CREATE CLUSTER REPLICA IF NOT EXISTS drop_status_cluster.r3 (SIZE 'scale=1,workers=1')",
        "ALTER CLUSTER REPLICA drop_status_cluster.r3 RENAME TO r4",
        "DROP CLUSTER REPLICA drop_status_cluster.r4",
        "DROP CLUSTER REPLICA drop_status_cluster.r1",
        "DROP CLUSTER REPLICA IF EXISTS drop_status_cluster.r1",
        "DROP CLUSTER drop_status_cluster",
        "CREATE CLUSTER drop_status_cluster REPLICAS (r1 (SIZE 'scale=1,workers=1'))",
        "DROP CLUSTER drop_status_cluster",
        "DROP CLUSTER IF EXISTS drop_status_cluster",
    ] {
        batch_execute(&client, Sql::new(sql))
            .await
            .expect("cluster status cleanup preserves coordinator consistency");
        let consistency: serde_json::Value = http
            .get(format!(
                "http://{}/api/coordinator/check",
                server.internal_http_local_addr()
            ))
            .header("x-materialize-user", "mz_system")
            .send()
            .await
            .expect("request consistency check")
            .error_for_status()
            .expect("consistency endpoint succeeds")
            .json()
            .await
            .expect("decode consistency result");
        assert_eq!(
            consistency,
            serde_json::Value::String(String::new()),
            "coordinator state after {sql}"
        );
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_cluster_planning_notices_survive_failure() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute};

    let server = test_util::TestHarness::default().start().await;
    let notices = Arc::new(Mutex::new(Vec::new()));
    let client = server
        .connect()
        .notice_callback({
            let notices = Arc::clone(&notices);
            move |notice| {
                notices
                    .lock()
                    .expect("notice lock")
                    .push(notice.message().to_string())
            }
        })
        .await
        .expect("connect cluster client");
    batch_execute(
        &client,
        Sql::new("CREATE CLUSTER notice_cluster REPLICAS (r1 (SIZE 'scale=1,workers=1'))"),
    )
    .await
    .expect("create unmanaged cluster");
    for (sql, expected_error) in [
        (
            "CREATE CLUSTER notice_cluster SIZE 'scale=1,workers=1', DISK = true",
            "already exists",
        ),
        (
            "CREATE CLUSTER REPLICA notice_cluster.r1 (SIZE 'scale=1,workers=1', DISK = true)",
            "cannot create multiple replicas named 'r1' on cluster 'notice_cluster'",
        ),
    ] {
        notices.lock().expect("notice lock").clear();
        let error = batch_execute(&client, Sql::new(sql))
            .await
            .expect_err("duplicate must fail");
        let PostgresError::Postgres(error) = error else {
            panic!("expected PostgreSQL error, got {error:?}");
        };
        let error = error.unwrap_db_error();
        assert_contains!(error.message(), expected_error);
        assert_eq!(
            notices
                .lock()
                .expect("notice lock")
                .iter()
                .filter(
                    |notice| notice.as_str() == "the DISK option is deprecated and has no effect"
                )
                .count(),
            1
        );
    }
    notices.lock().expect("notice lock").clear();
    batch_execute(
        &client,
        Sql::new("CREATE CLUSTER notice_success SIZE 'scale=1,workers=1', DISK = true"),
    )
    .await
    .expect("create despite deprecated option");
    assert_eq!(
        notices
            .lock()
            .expect("notice lock")
            .iter()
            .filter(|notice| notice.as_str() == "the DISK option is deprecated and has no effect")
            .count(),
        1
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_membership_preserves_notices_on_failure() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute};

    let server = test_util::TestHarness::default().start().await;
    let notices = Arc::new(Mutex::new(Vec::new()));
    let client = server
        .connect()
        .notice_callback({
            let notices = Arc::clone(&notices);
            move |notice| {
                notices
                    .lock()
                    .expect("notice lock")
                    .push(notice.message().to_string())
            }
        })
        .await
        .expect("connect membership client");
    for sql in [
        "CREATE ROLE membership_parent",
        "CREATE ROLE membership_child",
        "CREATE ROLE membership_other",
        "GRANT membership_parent TO membership_child",
    ] {
        batch_execute(&client, Sql::new(sql))
            .await
            .expect("set up membership");
    }
    for (sql, notice, error_text) in [
        (
            "GRANT membership_parent, membership_child TO membership_child",
            "role \"membership_child\" is already a member of role \"membership_parent\"",
            "member",
        ),
        (
            "REVOKE membership_parent FROM membership_other, mz_system",
            "role \"membership_other\" is not a member of role \"membership_parent\"",
            "reserved",
        ),
    ] {
        notices.lock().expect("notice lock").clear();
        let error = batch_execute(&client, Sql::new(sql))
            .await
            .expect_err("membership change must fail");
        let PostgresError::Postgres(error) = error else {
            panic!("expected PostgreSQL error");
        };
        let error = error.unwrap_db_error();
        assert_contains!(error.message(), error_text);
        assert_eq!(
            notices
                .lock()
                .expect("notice lock")
                .iter()
                .filter(|value| *value == notice)
                .count(),
            1
        );
    }
    notices.lock().expect("notice lock").clear();
    batch_execute(
        &client,
        Sql::new("GRANT membership_parent TO membership_child"),
    )
    .await
    .expect("original membership remains a no-op");
    assert_eq!(
        notices
            .lock()
            .expect("notice lock")
            .iter()
            .filter(|notice| notice.contains("already a member"))
            .count(),
        1
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_drop_preserves_notice_delivery() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute};

    let server = test_util::TestHarness::default().start().await;
    let notices = Arc::new(Mutex::new(Vec::new()));
    let client = server
        .connect()
        .notice_callback({
            let notices = Arc::clone(&notices);
            move |notice| {
                notices
                    .lock()
                    .expect("notice lock")
                    .push(notice.message().to_string())
            }
        })
        .await
        .expect("connect drop client");
    for sql in ["CREATE TABLE t (a int)", "CREATE VIEW v AS SELECT * FROM t"] {
        batch_execute(&client, Sql::new(sql))
            .await
            .expect("create dependency graph");
    }
    notices.lock().expect("notice lock").clear();
    let error = batch_execute(
        &client,
        Sql::new("DROP TABLE IF EXISTS missing_table, t RESTRICT"),
    )
    .await
    .expect_err("the dependent view must prevent DROP");
    let PostgresError::Postgres(error) = error else {
        panic!("expected a PostgreSQL dependency error");
    };
    let error = error.unwrap_db_error();
    assert_eq!(error.code(), &SqlState::INTERNAL_ERROR);
    assert_contains!(error.message(), "cannot drop table");
    assert_contains!(error.message(), "still depended upon by view");
    assert_eq!(
        notices
            .lock()
            .expect("notice lock")
            .iter()
            .filter(|notice| notice.contains("missing_table") && notice.contains("does not exist"))
            .count(),
        1,
        "a final planning error must deliver its missing-object notice exactly once"
    );
    batch_execute(&client, Sql::new("SELECT * FROM v"))
        .await
        .expect("failed DROP preserves dependency graph");

    for sql in [
        "CREATE DATABASE notice_database",
        "SET DATABASE = notice_database",
        "CREATE TABLE t (a int)",
    ] {
        batch_execute(&client, Sql::new(sql))
            .await
            .expect("create active database fixture");
    }
    notices.lock().expect("notice lock").clear();
    batch_execute(&client, Sql::new("DROP DATABASE notice_database CASCADE"))
        .await
        .expect("drop active database");
    let notices = notices.lock().expect("notice lock");
    let drop_notices: Vec<_> = notices
        .iter()
        .filter(|notice| {
            notice.starts_with("drop cascades to") || notice.starts_with("active database")
        })
        .collect();
    assert_eq!(drop_notices.len(), 2, "deliver each DROP notice once");
    assert!(drop_notices[0].starts_with("drop cascades to"));
    assert!(drop_notices[1].contains("notice_database"));
    assert!(drop_notices[1].starts_with("active database"));
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_relation_drop_retains_subscribe_reader_category() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let subscriber = server.connect().await.expect("connect subscriber");
        let notices = Arc::new(Mutex::new(Vec::new()));
        let ddl = server
            .connect()
            .notice_callback({
                let notices = Arc::clone(&notices);
                move |notice| {
                    notices
                        .lock()
                        .expect("notice lock")
                        .push(notice.message().to_string())
                }
            })
            .await
            .expect("connect drop client");
        for sql in [
            "CREATE TABLE t (a int)",
            "CREATE INDEX i ON t (a)",
            "INSERT INTO t VALUES (1)",
        ] {
            batch_execute(&ddl, Sql::new(sql))
                .await
                .expect("create indexed input");
        }
        batch_execute(
            &subscriber,
            Sql::new("BEGIN; DECLARE c CURSOR FOR SUBSCRIBE t"),
        )
        .await
        .expect("declare subscribe cursor");
        query_one(&subscriber, Sql::new("FETCH 1 c"), &[])
            .await
            .expect("snapshot row confirms the transient reader is installed");
        notices.lock().expect("notice lock").clear();
        batch_execute(&ddl, Sql::new("DROP TABLE t CASCADE"))
            .await
            .expect("drop input and its index");
        let notices = notices.lock().expect("notice lock");
        assert_eq!(
            notices
                .iter()
                .filter(|notice| notice.contains("transient dataflows"))
                .count(),
            1
        );
        let readers = notices
            .iter()
            .find(|notice| notice.contains("transient dataflows"))
            .expect("dropping the active input reports its index reader");
        assert_contains!(readers, "1 in-progress SUBSCRIBE statement");
        assert!(!readers.contains("SELECT statement"), "{readers}");
    })
    .await
    .expect("subscribe reader classification timed out");
}

// These failpoints are process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_index_replay_dropped_import() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let creator = server.connect().await.unwrap();
        let ddl = server.connect().await.unwrap();
        for sql in [
            "CREATE TABLE t (a int)",
            "INSERT INTO t VALUES (42)",
            "CREATE INDEX oldreader ON t (a)",
            "CREATE INDEX newindex ON t (a)",
        ] {
            batch_execute(&ddl, Sql::new(sql)).await.unwrap();
        }
        let adapter = server.inner.adapter_client();
        let catalog = adapter.catalog_snapshot_expensive().await;
        let old_id = catalog
            .entries()
            .find(|entry| entry.name().item == "oldreader")
            .unwrap()
            .latest_global_id();
        let index = catalog
            .entries()
            .find(|entry| entry.name().item == "newindex")
            .unwrap();
        assert!(
            index
                .item()
                .physical_plan()
                .unwrap()
                .index_imports
                .contains_key(&old_id)
        );
        drop(catalog);
        batch_execute(&ddl, Sql::new("DROP INDEX newindex"))
            .await
            .unwrap();

        let before = index_preparation_counts(&server);
        let prepared = IndexPreparationCount::install();
        let (release, parked) = CatalogVisibilityGate::install("test_index_preparation_gate");
        let create = task::spawn(|| "index import replay", async move {
            batch_execute(&creator, Sql::new("CREATE INDEX newindex ON t (a)")).await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            batch_execute(&ddl, Sql::new("DROP INDEX oldreader"))
                .await
                .unwrap();
            assert!(!create.is_finished());
        })
        .await
        .expect("import drop must commit while index optimization is blocked");
        release.release();
        create.await.unwrap();
        assert_eq!(
            index_preparation_counts(&server),
            [before[0] + 1, before[1] + 1, before[2]]
        );
        assert_eq!(
            prepared.get(),
            2,
            "a dropped import requires fresh preparation"
        );

        let catalog = adapter.catalog_snapshot_expensive().await;
        let index = catalog
            .entries()
            .find(|entry| entry.name().item == "newindex")
            .unwrap();
        let new_id = index.latest_global_id().to_string();
        let cluster_id = index.item().cluster_id().unwrap().to_string();
        assert!(
            index
                .item()
                .physical_plan()
                .unwrap()
                .index_imports
                .is_empty()
        );
        drop(catalog);

        // Controller state is synchronous with publication, unlike compute introspection.
        let state: serde_json::Value = reqwest::Client::new()
            .get(format!(
                "http://{}/api/coordinator/dump",
                server.internal_http_local_addr()
            ))
            .header("x-materialize-user", "mz_system")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let collection = state["controller"]["compute"]["instances"][&cluster_id]["collections"]
            [&new_id]
            .as_str()
            .expect("published index must have a controller collection");
        assert_contains!(collection, "compute_dependencies: {}");
        assert_eq!(
            query_one(&ddl, Sql::new("SELECT a FROM t"), &[])
                .await
                .unwrap()
                .get::<_, i32>(0),
            42
        );
    })
    .await
    .expect("index import replay timed out");
}

// These failpoints are process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_index_reuses_preparation_after_unrelated_ddl() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let creator = server.connect().await.unwrap();
        let ddl = server.connect().await.unwrap();
        batch_execute(&ddl, Sql::new("CREATE TABLE t (a int)"))
            .await
            .unwrap();
        let before = index_preparation_counts(&server);
        let prepared = IndexPreparationCount::install();
        let (release, parked) = CatalogVisibilityGate::install("test_index_preparation_gate");
        let create = task::spawn(|| "index preparation reuse", async move {
            batch_execute(&creator, Sql::new("CREATE INDEX newindex ON t (a)")).await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            for sql in [
                "CREATE VIEW unrelated AS SELECT 1 AS a",
                "ALTER VIEW unrelated RENAME TO renamed",
            ] {
                batch_execute(&ddl, Sql::new(sql)).await.unwrap();
            }
            assert!(!create.is_finished());
        })
        .await
        .expect("unrelated DDL must commit while index optimization is blocked");
        release.release();
        create.await.unwrap();
        assert_eq!(
            index_preparation_counts(&server),
            [before[0] + 1, before[1], before[2]]
        );
        assert_eq!(
            prepared.get(),
            1,
            "unrelated DDL must not invalidate preparation"
        );
        assert_eq!(
            query_one(
                &ddl,
                Sql::new("SELECT count(*) FROM mz_indexes WHERE name = 'newindex'"),
                &[],
            )
            .await
            .unwrap()
            .get::<_, i64>(0),
            1
        );
    })
    .await
    .expect("index preparation reuse timed out");
}

// These failpoints are process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_index_replay_refreshes_renamed_index_notice() {
    use std::sync::atomic::AtomicUsize;

    use mz_postgres_util::{Sql, batch_execute, query_one};

    struct RemoveHooks;
    impl Drop for RemoveHooks {
        fn drop(&mut self) {
            fail::remove("catalog_index_expression_cached");
        }
    }

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default()
            .with_system_parameter_default("enable_mz_notices".into(), "true".into())
            .with_system_parameter_default("enable_expression_cache".into(), "true".into())
            .start()
            .await;
        let ddl = server.connect().await.unwrap();
        let observer = server.connect().internal().await.unwrap();
        for sql in ["CREATE TABLE t (a int)", "CREATE INDEX old_idx ON t (a)"] {
            batch_execute(&ddl, Sql::new(sql)).await.unwrap();
        }
        let notices = Arc::new(Mutex::new(Vec::new()));
        let creator = server
            .connect()
            .notice_callback({
                let notices = Arc::clone(&notices);
                move |notice| {
                    notices.lock().unwrap().push(notice.message().to_string());
                }
            })
            .await
            .unwrap();
        let _hooks = RemoveHooks;
        let cached = Arc::new(AtomicUsize::new(0));
        fail::cfg_callback("catalog_index_expression_cached", {
            let cached = Arc::clone(&cached);
            move || {
                cached.fetch_add(1, Ordering::SeqCst);
            }
        })
        .unwrap();
        let before = index_preparation_counts(&server);
        let prepared = IndexPreparationCount::install();
        let (release, parked) = CatalogVisibilityGate::install("test_index_preparation_gate");
        let create = task::spawn(|| "index notice replay", async move {
            batch_execute(&creator, Sql::new("CREATE INDEX new_idx ON t (a)")).await
        })
        .abort_on_drop();
        tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            batch_execute(&ddl, Sql::new("ALTER INDEX old_idx RENAME TO renamed_idx"))
                .await
                .unwrap();
            assert!(!create.is_finished());
        })
        .await
        .expect("index rename must commit while index optimization is blocked");
        release.release();
        create.await.unwrap();
        assert_eq!(
            index_preparation_counts(&server),
            [before[0] + 1, before[1], before[2] + 1]
        );
        assert_eq!(
            prepared.get(),
            1,
            "renaming an index must reuse preparation"
        );
        assert_eq!(
            cached.load(Ordering::SeqCst),
            2,
            "the stale attempt and refreshed notice must both be cached before responding"
        );

        let catalog = server
            .inner
            .adapter_client()
            .catalog_snapshot_expensive()
            .await;
        let global_id = catalog
            .entries()
            .find(|entry| entry.name().item == "new_idx")
            .unwrap()
            .latest_global_id()
            .to_string();
        drop(catalog);
        let message: String = query_one(
            &observer,
            Sql::new("SELECT message FROM mz_internal.mz_optimizer_notices WHERE object_id = $1"),
            &[&global_id],
        )
        .await
        .unwrap()
        .get(0);
        assert_contains!(message.as_str(), "renamed_idx");
        assert!(!message.contains("old_idx"), "{message}");
        let notices = notices.lock().unwrap();
        assert!(
            notices
                .iter()
                .any(|message| message.contains("renamed_idx")),
            "{notices:?}"
        );
        assert!(
            notices.iter().all(|message| !message.contains("old_idx")),
            "{notices:?}"
        );
    })
    .await
    .expect("index notice replay timed out");
}

// This failpoint is process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_create_index_cancel_during_optimization() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default().start().await;
        let creator = server.connect().await.unwrap();
        let cancel = server.connect().await.unwrap();
        batch_execute(&creator, Sql::new("CREATE TABLE t (a int)"))
            .await
            .unwrap();
        let pid: i32 = query_one(&creator, Sql::new("SELECT pg_backend_pid()"), &[])
            .await
            .unwrap()
            .get(0);

        let (release, parked) = CatalogVisibilityGate::install("catalog_index_optimize_ready");
        let create = task::spawn(|| "cancel index optimization", async move {
            let result = batch_execute(&creator, Sql::new("CREATE INDEX newindex ON t (a)")).await;
            (creator, result)
        })
        .abort_on_drop();
        let creator = tokio::time::timeout(Duration::from_secs(5), async {
            parked.await.unwrap();
            assert!(
                query_one(
                    &cancel,
                    Sql::new("SELECT pg_cancel_backend($1::int4)"),
                    &[&pid],
                )
                .await
                .unwrap()
                .get::<_, bool>(0)
            );
            let (creator, result) = create.await;
            let PostgresError::Postgres(error) = result.unwrap_err() else {
                panic!("expected a PostgreSQL cancellation error");
            };
            assert_eq!(error.unwrap_db_error().code(), &SqlState::QUERY_CANCELED);
            creator
        })
        .await
        .expect("cancellation must complete before releasing the optimizer");
        assert_eq!(ddl_phase_count(&server, "index_preparation"), 1);
        assert_eq!(ddl_phase_count(&server, "index_preparation_canceled"), 1);
        release.release();

        assert_eq!(
            query_one(
                &cancel,
                Sql::new("SELECT count(*) FROM mz_indexes WHERE name = 'newindex'"),
                &[],
            )
            .await
            .unwrap()
            .get::<_, i64>(0),
            0
        );
        batch_execute(&creator, Sql::new("CREATE INDEX newindex ON t (a)"))
            .await
            .unwrap();
        assert_eq!(
            query_one(
                &creator,
                Sql::new("SELECT count(*) FROM mz_indexes WHERE name = 'newindex'"),
                &[],
            )
            .await
            .unwrap()
            .get::<_, i64>(0),
            1
        );
    })
    .await
    .expect("index optimization cancellation timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
async fn test_index_publication_and_notice_visibility() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    tokio::time::timeout(Duration::from_secs(30), async {
        let server = test_util::TestHarness::default()
            .with_system_parameter_default("enable_mz_notices".into(), "true".into())
            .start()
            .await;
        let client = server.connect().await.unwrap();
        let observer = server.connect().internal().await.unwrap();
        for sql in [
            "CREATE TABLE notice_table (a int)",
            "CREATE INDEX notice_index ON notice_table (a)",
            "CREATE INDEX duplicate_notice_index ON notice_table (a)",
        ] {
            batch_execute(&client, Sql::new(sql)).await.unwrap();
        }
        let catalog = server
            .inner
            .adapter_client()
            .catalog_snapshot_expensive()
            .await;
        let index = catalog
            .entries()
            .find(|entry| entry.name().item == "duplicate_notice_index")
            .unwrap();
        let global_id = index.latest_global_id().to_string();
        assert!(index.item().optimized_plan().is_some());
        assert!(index.item().physical_plan().is_some());
        assert!(index.item().dataflow_metainfo().is_some());
        drop(catalog);
        let notice_query =
            "SELECT count(*) FROM mz_internal.mz_optimizer_notices WHERE object_id = $1";
        assert_eq!(
            query_one(&observer, Sql::new(notice_query), &[&global_id])
                .await
                .unwrap()
                .get::<_, i64>(0),
            1
        );
        let PostgresError::Postgres(error) =
            batch_execute(&client, Sql::new("DROP INDEX notice_index"))
                .await
                .unwrap_err()
        else {
            panic!("expected an installed index reader to prevent the drop");
        };
        assert_eq!(
            error.unwrap_db_error().code(),
            &SqlState::DEPENDENT_OBJECTS_STILL_EXIST
        );
        batch_execute(
            &client,
            Sql::new("CREATE INDEX IF NOT EXISTS duplicate_notice_index ON notice_table (a)"),
        )
        .await
        .unwrap();
        assert_eq!(
            query_one(&observer, Sql::new(notice_query), &[&global_id])
                .await
                .unwrap()
                .get::<_, i64>(0),
            1
        );
        batch_execute(&client, Sql::new("DROP INDEX duplicate_notice_index"))
            .await
            .unwrap();
        assert_eq!(
            query_one(&observer, Sql::new(notice_query), &[&global_id])
                .await
                .unwrap()
                .get::<_, i64>(0),
            0
        );
        batch_execute(&client, Sql::new("DROP INDEX notice_index"))
            .await
            .unwrap();
    })
    .await
    .expect("index publication test timed out");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
async fn test_timeline_holds_across_catalog_changes() {
    use mz_postgres_util::{Sql, batch_execute, query_one};

    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.unwrap();
    for sql in [
        "CREATE TABLE holds_table (a int)",
        "INSERT INTO holds_table VALUES (1)",
        "CREATE CLUSTER holds_cluster SIZE 'scale=1,workers=1'",
        "CREATE INDEX holds_index IN CLUSTER holds_cluster ON holds_table (a)",
        "SET cluster = holds_cluster",
        "CREATE VIEW holds_view AS SELECT * FROM holds_table",
    ] {
        batch_execute(&client, Sql::new(sql)).await.unwrap();
    }
    assert_eq!(
        query_one(&client, Sql::new("SELECT a FROM holds_view"), &[])
            .await
            .unwrap()
            .get::<_, i32>(0),
        1
    );
    for sql in ["DROP VIEW holds_view", "INSERT INTO holds_table VALUES (2)"] {
        batch_execute(&client, Sql::new(sql)).await.unwrap();
    }
    assert_eq!(
        query_one(&client, Sql::new("SELECT sum(a) FROM holds_table"), &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        3
    );
    for sql in ["DROP CLUSTER holds_cluster CASCADE", "RESET cluster"] {
        batch_execute(&client, Sql::new(sql)).await.unwrap();
    }
    assert_eq!(
        query_one(&client, Sql::new("SELECT sum(a) FROM holds_table"), &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        3
    );
    for sql in [
        "CREATE VIEW holds_view AS SELECT * FROM holds_table",
        "DROP TABLE holds_table CASCADE",
        "CREATE TABLE holds_table (a int)",
        "INSERT INTO holds_table VALUES (4)",
    ] {
        batch_execute(&client, Sql::new(sql)).await.unwrap();
    }
    assert_eq!(
        query_one(&client, Sql::new("SELECT a FROM holds_table"), &[])
            .await
            .unwrap()
            .get::<_, i32>(0),
        4
    );
}

// This failpoint is process-global. Run this test in its own process (as nextest does).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
#[allow(clippy::disallowed_methods)]
async fn test_ddl_catalog_visibility_and_liveness() {
    use std::future::IntoFuture;

    use mz_adapter::session::{EndTransactionAction, SessionConfig, TransactionOps};
    use mz_auth::{Authenticated, AuthenticatorKind};

    const FAILPOINT: &str = "group_commit_before_apply_write";
    const READ: &str = "SELECT (SELECT count(*) FROM mz_views \
                       WHERE name = 'visibility_view') FROM visibility_view";

    async fn pending_ddl(adapter: &mz_adapter::Client, sql: &str) -> mz_adapter::SessionClient {
        let session = adapter.new_session(
            SessionConfig {
                conn_id: adapter.new_conn_id().unwrap(),
                uuid: uuid::Uuid::new_v4(),
                user: "materialize".into(),
                client_ip: Some(Ipv4Addr::LOCALHOST.into()),
                external_metadata_rx: None,
                helm_chart_version: None,
                authenticator_kind: AuthenticatorKind::None,
                groups: None,
            },
            Authenticated,
        );
        let mut session = adapter.startup(session).await.unwrap();
        for sql in ["BEGIN", sql] {
            session.start_transaction(Some(1)).unwrap();
            let stmt = mz_sql::parse::parse(sql).unwrap().pop().unwrap().ast;
            session.declare("".into(), stmt, sql.into()).await.unwrap();
            session
                .execute("".into(), futures::future::pending(), None)
                .await
                .unwrap();
        }
        assert!(matches!(
            &session.session().transaction().inner().unwrap().ops,
            TransactionOps::SingleStatement { .. }
        ));
        session
    }

    async fn until(mut condition: impl FnMut() -> bool) {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    let server = test_util::TestHarness::default().start().await;
    let adapter = server.inner.adapter_client();
    let (writer, writer_connection) = server.connect().with_handle().await.unwrap();
    let _writer_connection = writer_connection.abort_on_drop();
    let (reader, reader_connection) = server.connect().with_handle().await.unwrap();
    let _reader_connection = reader_connection.abort_on_drop();
    reader.query_one("SELECT 1", &[]).await.unwrap();

    // COMMIT submits these saved statements directly to the coordinator. Sending
    // fresh SQL after publication would wait at the frontend snapshot barrier
    // and would not exercise coordinator progress during the visibility wait.
    let mut second = pending_ddl(adapter, "CREATE VIEW visibility_second AS SELECT 1").await;
    let mut noop = pending_ddl(
        adapter,
        "CREATE VIEW IF NOT EXISTS visibility_view AS SELECT 2",
    )
    .await;
    let mut duplicate = pending_ddl(adapter, "CREATE VIEW visibility_view AS SELECT 3").await;
    // Declaration resolves secret references. Replace this secret with the view
    // only after the statement is staged, so commit must resolve it again.
    writer
        .batch_execute("CREATE SECRET visibility_view AS 'password'")
        .await
        .unwrap();
    let mut early_error = pending_ddl(
        adapter,
        "CREATE CONNECTION visibility_connection TO CONFLUENT SCHEMA REGISTRY \
         (URL 'https://example.com', USERNAME 'user', \
          PASSWORD SECRET visibility_view) WITH (VALIDATE = false)",
    )
    .await;
    writer
        .batch_execute("DROP SECRET visibility_view")
        .await
        .unwrap();
    let staged = adapter
        .metrics()
        .catalog_transact_phase_seconds
        .with_label_values(&["stage_builtin"]);
    let arrival_misses = adapter
        .metrics()
        .catalog_snapshot_cache
        .with_label_values(&["statement_arrival_logging", "miss"]);
    let active_sessions = adapter
        .metrics()
        .active_sessions
        .with_label_values(&["user"]);
    let stage_before = staged.get_sample_count();
    let (release, parked_rx) = CatalogVisibilityGate::install(FAILPOINT);

    let mut create = task::spawn(|| "visibility_create", async move {
        writer
            .batch_execute("CREATE VIEW visibility_view AS SELECT 1")
            .await
    })
    .abort_on_drop();

    tokio::time::timeout(Duration::from_secs(30), async {
        parked_rx.await.unwrap();
        // The first paused write may be a keepalive. The FIFO group committer
        // also blocks every later builtin write. Staging, not the callback alone,
        // establishes that the catalog mutation has happened before the reads.
        until(|| staged.get_sample_count() > stage_before).await;
        let first_stage = staged.get_sample_count();
        let mut noop_commit = Box::pin(noop.end_transaction(EndTransactionAction::Commit));
        let mut dup_commit = Box::pin(duplicate.end_transaction(EndTransactionAction::Commit));
        assert!(futures::poll!(&mut noop_commit).is_pending());
        assert!(futures::poll!(&mut dup_commit).is_pending());
        // Resolution sees the published view where a secret is required, before
        // entering command commit. Its error still observes this catalog revision.
        let mut early_commit = Box::pin(early_error.end_transaction(EndTransactionAction::Commit));
        assert!(futures::poll!(&mut early_commit).is_pending());
        // Submit the second mutation after the no-op and error on the same FIFO
        // command channel, so response waits must not prevent its publication.
        let mut second_commit = Box::pin(second.end_transaction(EndTransactionAction::Commit));
        assert!(futures::poll!(&mut second_commit).is_pending());
        until(|| staged.get_sample_count() > first_stage).await;
        assert!(
            !create.is_finished(),
            "CREATE responded before oracle apply"
        );

        let misses_before = arrival_misses.get();
        let mut read = task::spawn(|| "visibility_read", async move {
            reader.query_one(READ, &[]).await
        })
        .abort_on_drop();
        until(|| arrival_misses.get() > misses_before).await;

        let sessions_before = active_sessions.get();
        let connect = server.connect().with_handle().into_future();
        let mut startup_read = task::spawn(|| "visibility_startup_read", async move {
            let (client, connection) = connect.await.unwrap();
            let _connection = connection.abort_on_drop();
            client.query_one(READ, &[]).await
        })
        .abort_on_drop();
        until(|| active_sessions.get() > sessions_before).await;

        // All requests have crossed their admission points while apply_write is
        // held. This interval checks non-completion, not race synchronization.
        tokio::select! {
            result = &mut create => panic!("CREATE responded before apply: {result:?}"),
            result = &mut second_commit => panic!("second DDL responded before apply: {result:?}"),
            result = &mut noop_commit => panic!("IF NOT EXISTS responded before apply: {result:?}"),
            result = &mut dup_commit => panic!("duplicate responded before apply: {result:?}"),
            result = &mut early_commit => panic!("resolution error responded before apply: {result:?}"),
            result = &mut read => panic!("snapshot read completed before apply: {result:?}"),
            result = &mut startup_read => panic!("startup read completed before apply: {result:?}"),
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
        release.release();
        create.await.unwrap();
        second_commit.await.unwrap();
        noop_commit.await.unwrap();
        let early_error = early_commit.await.unwrap_err();
        assert_contains!(early_error.to_string(), "not a secret");
        let error = dup_commit.await.unwrap_err();
        assert_contains!(error.to_string(), "already exists");
        assert_eq!(read.await.unwrap().get::<_, i64>(0), 1);
        assert_eq!(startup_read.await.unwrap().get::<_, i64>(0), 1);
    })
    .await
    .expect("DDL visibility or coordinator progress check timed out");
}

// These failpoints are process-global. Run this test in its own process.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
#[allow(clippy::disallowed_methods)]
async fn test_ddl_registration_visibility_and_cancellation() {
    use futures::StreamExt;
    use mz_adapter::session::{EndTransactionAction, SessionConfig};
    use mz_adapter::{AdapterError, ExecuteResponse, PeekResponseUnary};
    use mz_auth::{Authenticated, AuthenticatorKind};

    let server = test_util::TestHarness::default().start().await;
    let adapter = server.inner.adapter_client();
    let (writer, connection) = server.connect().with_handle().await.unwrap();
    let _connection = connection.abort_on_drop();
    for sql in [
        "CREATE TABLE registration_input (a int)",
        "INSERT INTO registration_input VALUES (7)",
        "CREATE DEFAULT INDEX ON registration_input",
    ] {
        writer.batch_execute(sql).await.unwrap();
    }
    let session = adapter.new_session(
        SessionConfig {
            conn_id: adapter.new_conn_id().unwrap(),
            uuid: uuid::Uuid::new_v4(),
            user: "materialize".into(),
            client_ip: Some(Ipv4Addr::LOCALHOST.into()),
            external_metadata_rx: None,
            helm_chart_version: None,
            authenticator_kind: AuthenticatorKind::None,
            groups: None,
        },
        Authenticated,
    );
    let mut reader = adapter.startup(session).await.unwrap();
    reader.start_transaction(Some(2)).unwrap();
    for portal in ["old_snapshot", "next_statement"] {
        let sql = "SELECT a FROM registration_input";
        let stmt = mz_sql::parse::parse(sql).unwrap().pop().unwrap().ast;
        reader
            .declare(portal.into(), stmt, sql.into())
            .await
            .unwrap();
    }

    let staged = adapter
        .metrics()
        .catalog_transact_phase_seconds
        .with_label_values(&["stage_builtin"]);
    let peek_hits = adapter
        .metrics()
        .catalog_snapshot_cache
        .with_label_values(&["try_peek", "hit"]);
    let retained_hits = adapter
        .metrics()
        .catalog_snapshot_cache
        .with_label_values(&["visibility_after_cancel", "hit"]);
    let retained_misses = adapter
        .metrics()
        .catalog_snapshot_cache
        .with_label_values(&["visibility_after_cancel", "miss"]);

    tokio::time::timeout(Duration::from_secs(30), async {
        let (optimize, optimizing) = CatalogVisibilityGate::install("peek_before_optimize");
        let mut old_read = task::spawn(|| "visibility_old_snapshot", async move {
            let (response, _) = reader
                .execute("old_snapshot".into(), futures::future::pending(), None)
                .await
                .unwrap();
            let ExecuteResponse::SendingRowsStreaming { mut rows, .. } = response else {
                panic!("indexed read did not register a streaming peek: {response:?}");
            };
            let mut values = Vec::new();
            while let Some(response) = rows.next().await {
                let PeekResponseUnary::Rows(mut batch) = response else {
                    panic!("old-snapshot peek failed: {response:?}");
                };
                while let Some(row) = batch.next() {
                    values.push(row.unpack_first().unwrap_int32());
                }
            }
            assert_eq!(values, vec![7]);
            reader
        })
        .abort_on_drop();
        optimizing.await.unwrap();

        let stage_before = staged.get_sample_count();
        let (apply, applying) = CatalogVisibilityGate::install("group_commit_before_apply_write");
        let create = task::spawn(|| "visibility_registration_create", async move {
            writer
                .batch_execute("CREATE VIEW registration_unrelated AS SELECT 1")
                .await
        })
        .abort_on_drop();
        applying.await.unwrap();
        // A keepalive can reach the apply gate first. Staging establishes the
        // revision change that forces the old plan through registration refresh.
        while staged.get_sample_count() == stage_before {
            tokio::task::yield_now().await;
        }
        optimize.release();
        let mut reader = (&mut old_read).await;
        assert!(!create.is_finished(), "DDL responded before apply");

        // No declare or pgwire metadata request may consume the cached barrier
        // before execute reaches its cancellable try_peek snapshot wait.
        let hits_before = peek_hits.get();
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let mut next = Box::pin(reader.execute(
            "next_statement".into(),
            async move {
                cancel_rx.await.unwrap();
                std::io::Error::other("cancel pending catalog visibility wait")
            },
            None,
        ));
        assert!(futures::poll!(&mut next).is_pending());
        assert_eq!(
            peek_hits.get(),
            hits_before + 1,
            "registration must cache its refresh"
        );
        cancel_tx.send(()).unwrap();
        assert!(matches!(next.await, Err(AdapterError::Canceled)));

        let hits_before = retained_hits.get();
        let misses_before = retained_misses.get();
        let mut snapshot = Box::pin(reader.catalog_snapshot("visibility_after_cancel"));
        assert!(
            futures::poll!(&mut snapshot).is_pending(),
            "cancellation discarded the cached visibility barrier"
        );
        assert_eq!(retained_hits.get(), hits_before + 1);
        assert_eq!(retained_misses.get(), misses_before);
        apply.release();
        snapshot.await;
        create.await.unwrap();
        reader
            .end_transaction(EndTransactionAction::Rollback)
            .await
            .unwrap();
    })
    .await
    .expect("registration visibility or cancellation check timed out");
}

/// An HTTP server whose responses can be controlled from another thread.
struct MockHttpServer {
    _task: AbortOnDropHandle<()>,
    addr: SocketAddr,
    conn_rx: mpsc::UnboundedReceiver<oneshot::Sender<Response>>,
}

impl MockHttpServer {
    /// Constructs a new mock HTTP server.
    async fn new() -> MockHttpServer {
        let (conn_tx, conn_rx) = mpsc::unbounded_channel();
        let router = Router::new().route(
            "/{*path}",
            routing::get(|| async move {
                let (response_tx, response_rx) = oneshot::channel();
                conn_tx
                    .send(response_tx)
                    .expect("handle unexpectedly closed channel");
                response_rx
                    .await
                    .expect("response channel unexpectedly closed")
            }),
        );
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let listener = TcpListener::bind(addr).await.expect("can bind");
        let addr = listener.local_addr().unwrap();
        let server = axum::serve(listener, router.into_make_service());
        let task = task::spawn(|| "mock_http_server", async {
            server
                .await
                .unwrap_or_else(|e| panic!("mock http server failed: {}", e))
        });
        MockHttpServer {
            _task: task.abort_on_drop(),
            addr,
            conn_rx,
        }
    }

    /// Accepts a new connection.
    ///
    /// The future resolves once a new connection has arrived at the server and
    /// is awaiting a response. The provided oneshot channel should be used to
    /// deliver the response.
    async fn accept(&mut self) -> oneshot::Sender<Response> {
        self.conn_rx
            .recv()
            .await
            .expect("server unexpectedly closed channel")
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[allow(clippy::disallowed_methods)]
async fn test_no_block() {
    // We manually time out the test because it's better than relying on CI to time out, because
    // an actual failure (as opposed to a CI timeout) causes `services.log` to be uploaded.

    // Allow the use of banned rdkafka methods, because we are just in tests.
    #[allow(clippy::disallowed_methods)]
    let test_case = async move {
        println!("test_no_block: starting server");
        let server = test_util::TestHarness::default().start().await;
        server
            .enable_feature_flags(&["enable_connection_validation_syntax"])
            .await;

        println!("test_no_block: starting mock HTTP server");
        let mut schema_registry_server = MockHttpServer::new().await;

        println!("test_no_block: connecting to server");
        let client = server.connect().await.unwrap();

        let slow_task = task::spawn(|| "slow_client", async move {
            println!("test_no_block: in thread; executing create source");
            let result = client
                .batch_execute(&format!(
                    "CREATE CONNECTION IF NOT EXISTS csr_conn TO CONFLUENT SCHEMA REGISTRY (URL 'http://{}') WITH (VALIDATE = false);",
                    schema_registry_server.addr,
                ))
                .await;
            println!("test_no_block: in thread; create CSR conn done");
            result.unwrap();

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

            let result = client
                    .batch_execute(&format!(
                        "CREATE CONNECTION kafka_conn TO KAFKA (BROKER '{}', SECURITY PROTOCOL PLAINTEXT) WITH (VALIDATE = false)",
                        *KAFKA_ADDRS,
                    ))
                    .await;
            println!("test_no_block: in thread; create Kafka conn done");
            result.unwrap();

            let result = client
                .batch_execute(
                    "CREATE SOURCE foo \
                        FROM KAFKA CONNECTION kafka_conn (TOPIC 'foo') \
                        FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn",
                )
                .await;
            println!("test_no_block: in thread; create source done");
            // Verify that the schema registry error was returned to the client, for
            // good measure.
            assert_contains!(
                result.unwrap_err().to_string_with_causes(),
                "server error 503"
            );
        });

        // Wait for Materialize to contact the schema registry, which
        // indicates the adapter is processing the CREATE SOURCE command. It
        // will be unable to complete the query until we respond.
        println!("test_no_block: accepting fake schema registry connection");
        let response_tx = schema_registry_server.accept().await;

        // Verify that the adapter can still process other requests from
        // other sessions.
        println!("test_no_block: connecting to server again");
        let client = server.connect().await.unwrap();
        println!("test_no_block: executing query");
        let answer: i32 = client.query_one("SELECT 1 + 1", &[]).await.unwrap().get(0);
        assert_eq!(answer, 2);

        // Return an error to the adapter, so that we can shutdown cleanly.
        println!("test_no_block: writing fake schema registry error");
        response_tx
            .send(StatusCode::SERVICE_UNAVAILABLE.into_response())
            .expect("server unexpectedly closed channel");

        println!("test_no_block: joining task");
        slow_task.await;
    };

    tokio::time::timeout(Duration::from_secs(120), test_case)
        .await
        .expect("Test timed out");
}

/// Test that dropping a connection while a source is undergoing purification
/// does not crash the server.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[allow(clippy::disallowed_methods)]
async fn test_drop_connection_race() {
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start()
        .await;
    server
        .enable_feature_flags(&["enable_connection_validation_syntax"])
        .await;
    info!("test_drop_connection_race: server started");

    info!("test_drop_connection_race: starting mock HTTP server");
    let mut schema_registry_server = MockHttpServer::new().await;

    // Construct a source that depends on a schema registry connection.
    let client = server.connect().await.unwrap();
    client
        .batch_execute(&format!(
            "CREATE CONNECTION conn TO CONFLUENT SCHEMA REGISTRY (URL 'http://{}') WITH (VALIDATE = false)",
            schema_registry_server.addr,
        ))
        .await
        .unwrap();
    client
        .batch_execute(&format!(
            "CREATE CONNECTION kafka_conn TO KAFKA (BROKER '{}', SECURITY PROTOCOL PLAINTEXT) WITH (VALIDATE = false)",
            *KAFKA_ADDRS,
        ))
        .await
        .unwrap();

    // Allow the use of banned rdkafka methods, because we are just in tests.
    #[allow(clippy::disallowed_methods)]
    let source_task = task::spawn(|| "source_client", async move {
        info!("test_drop_connection_race: in task; creating connection and source");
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

        let result = client
            .batch_execute(
                "CREATE SOURCE foo \
                     FROM KAFKA CONNECTION kafka_conn (TOPIC 'foo') \
                     FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION conn",
            )
            .await;
        info!(
            "test_drop_connection_race: in task; create source done: {:?}",
            result
        );
        result
    });

    // Wait for Materialize to contact the schema registry, which indicates
    // the adapter is processing the CREATE SOURCE command. It will be
    // unable to complete the query until we respond.
    info!("test_drop_connection_race: accepting fake schema registry connection");
    let response_tx = schema_registry_server.accept().await;

    // Drop the connection on which the source depends.
    info!("test_drop_connection_race: dropping connection");
    let client = server.connect().await.unwrap();
    client.batch_execute("DROP CONNECTION conn").await.unwrap();

    let schema = Json(json!({
        "id": 1_i64,
        "subject": "foo-value",
        "version": 1_i64,
        "schema": r#"{"type": "long"}"#,
    }));

    info!("test_drop_connection_race: sending fake schema registry response");
    response_tx
        .send(schema.clone().into_response())
        .expect("server unexpectedly closed channel");
    info!("test_drop_connection_race: sending fake schema registry response again");
    let response_tx = schema_registry_server.accept().await;
    response_tx
        .send(schema.into_response())
        .expect("server unexpectedly closed channel");

    info!("test_drop_connection_race: asserting response");
    let source_res = source_task.into_tokio_handle().await.unwrap();
    assert_contains!(
        source_res.unwrap_err().to_string_with_causes(),
        "unknown catalog item 'conn'"
    );
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_time() {
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();
    server.enable_feature_flags(&["unsafe_enable_unsafe_functions"]);
    let mut client = server.connect(postgres::NoTls).unwrap();

    // Confirm that `now()` and `current_timestamp()` both return a
    // DateTime<Utc>, but don't assert specific times.
    let row = client
        .query_one("SELECT now(), current_timestamp()", &[])
        .unwrap();
    let _ = row.get::<_, DateTime<Utc>>(0);
    let _ = row.get::<_, DateTime<Utc>>(1);

    // Confirm calls to now() return the same DateTime<Utc> both inside and
    // outside of subqueries.
    let row = client
        .query_one("SELECT now(), (SELECT now())", &[])
        .unwrap();
    assert_eq!(
        row.get::<_, DateTime<Utc>>(0),
        row.get::<_, DateTime<Utc>>(1)
    );

    // Ensure that EXPLAIN selects a timestamp for `now()` and
    // `current_timestamp()`, though we don't care what the timestamp is.
    let rows = client
        .query(
            "EXPLAIN OPTIMIZED PLAN AS VERBOSE TEXT FOR SELECT now(), current_timestamp()",
            &[],
        )
        .unwrap();
    assert_eq!(1, rows.len());

    // Test that `mz_sleep` causes a delay of at least the appropriate time.
    let start = Instant::now();
    client
        .batch_execute("SELECT mz_unsafe.mz_sleep(0.3)")
        .unwrap();
    let elapsed = start.elapsed();
    assert!(
        elapsed >= Duration::from_millis(300),
        "start.elapsed() = {:?}",
        elapsed
    );
}

/// The builtin `mz_internal.mz_analytics` connection is an assume-role AWS
/// connection present on every environment. Its row in
/// `mz_internal.mz_aws_connections` is reconstructed from the plan-time AWS
/// context functions. Without the AWS context those functions fold to NULL, and
/// the view must drop the row entirely, matching the packer it replaced, which
/// bailed and wrote no row in that case. See MZ_AWS_CONNECTIONS in
/// src/catalog/src/builtin/mz_internal.rs.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_mz_aws_connections_context_dependent_row() {
    // With the AWS context configured (the default), the assume-role row is
    // present and fully populated.
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    let count: i64 = client
        .query_one("SELECT count(*) FROM mz_internal.mz_aws_connections", &[])
        .unwrap()
        .get(0);
    assert_eq!(count, 1, "mz_analytics row present with AWS context");

    // Without the AWS context, the assume-role row is dropped rather than
    // emitted with a malformed example_trust_policy.
    let server = test_util::TestHarness::default()
        .without_aws_connection_context()
        .start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    let count: i64 = client
        .query_one("SELECT count(*) FROM mz_internal.mz_aws_connections", &[])
        .unwrap()
        .get(0);
    assert_eq!(count, 0, "mz_analytics row dropped without AWS context");

    // The connection object itself still exists; only its derived view row is
    // suppressed.
    let count: i64 = client
        .query_one(
            "SELECT count(*) FROM mz_catalog.mz_connections \
             WHERE name = 'mz_analytics' AND type = 'aws'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(count, 1, "mz_analytics connection object still present");
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_subscribe_consolidation() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client_writes = server.connect(postgres::NoTls).unwrap();
    let mut client_reads = server.connect(postgres::NoTls).unwrap();

    client_writes
        .batch_execute("CREATE TABLE t (data text)")
        .unwrap();
    client_reads
        .batch_execute(
            "BEGIN;
         DECLARE c CURSOR FOR SUBSCRIBE t;",
        )
        .unwrap();

    let data = format!("line {}", 42);
    client_writes
        .execute(
            "INSERT INTO t VALUES ($1), ($2), ($3)",
            &[&data, &data, &data],
        )
        .unwrap();
    let row = client_reads.query_one("FETCH ALL c", &[]).unwrap();

    assert_eq!(row.get::<_, i64>("mz_diff"), 3);
    assert_eq!(row.get::<_, String>("data"), data);
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_subscribe_negative_diffs() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client_writes = server.connect(postgres::NoTls).unwrap();
    let mut client_reads = server.connect(postgres::NoTls).unwrap();

    client_writes
        .batch_execute("CREATE TABLE t (data text)")
        .unwrap();
    client_writes.batch_execute(
        "CREATE MATERIALIZED VIEW counts AS SELECT data AS key, COUNT(data) AS count FROM t GROUP BY data",
    ).unwrap();
    client_reads
        .batch_execute(
            "BEGIN;
         DECLARE c CURSOR FOR SUBSCRIBE counts;",
        )
        .unwrap();

    let data = format!("line {}", 42);
    client_writes
        .execute("INSERT INTO t VALUES ($1)", &[&data])
        .unwrap();
    let row = client_reads.query_one("FETCH ALL c", &[]).unwrap();

    assert_eq!(row.get::<_, i64>("mz_diff"), 1);
    assert_eq!(row.get::<_, String>("key"), data);
    assert_eq!(row.get::<_, i64>("count"), 1);

    // send another row with the same key, this will retract the previous
    // count and emit an updated count

    let data = format!("line {}", 42);
    client_writes
        .execute("INSERT INTO t VALUES ($1)", &[&data])
        .unwrap();

    let rows = client_reads.query("FETCH ALL c", &[]).unwrap();
    let mut rows = rows.iter();

    let row = rows.next().expect("missing result");
    assert_eq!(row.get::<_, i64>("mz_diff"), -1);
    assert_eq!(row.get::<_, String>("key"), data);
    assert_eq!(row.get::<_, i64>("count"), 1);

    let row = rows.next().expect("missing result");
    assert_eq!(row.get::<_, i64>("mz_diff"), 1);
    assert_eq!(row.get::<_, String>("key"), data);
    assert_eq!(row.get::<_, i64>("count"), 2);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[allow(clippy::disallowed_methods)]
async fn test_empty_subscribe_notice() {
    let server = test_util::TestHarness::default()
        .with_now(NOW_ZERO.clone())
        .start()
        .await;

    let (tx, mut rx) = futures::channel::mpsc::unbounded();
    let client = server
        .connect()
        .notice_callback(move |notice| tx.unbounded_send(notice).unwrap())
        .await
        .unwrap();

    client
        .batch_execute("CREATE TABLE t (a int)")
        .await
        .unwrap();
    let now = test_util::get_explain_timestamp("t", &client).await;
    let mut expect_empty_notice = || {
        Retry::default()
            .max_duration(Duration::from_secs(10))
            .retry(|_| {
                let e = match rx.try_recv() {
                    Ok(e) => e,
                    Err(futures::channel::mpsc::TryRecvError::Closed) => {
                        panic!("unexpected channel close")
                    }
                    Err(_) => return Err("No notice received".to_string()),
                };
                if e.message().contains("guaranteed to be empty") {
                    Ok(())
                } else {
                    Err(format!("wrong notice received: {e:?}"))
                }
            })
            .unwrap();
        // So that the next statement's check cannot match a leftover notice of this one.
        while rx.try_recv().is_ok() {}
    };

    client
        .batch_execute(&format!("SUBSCRIBE TO t AS OF {now} UP TO {now}"))
        .await
        .unwrap();
    expect_empty_notice();

    client
        .batch_execute(&format!(
            "EXPLAIN OPTIMIZED PLAN FOR SUBSCRIBE t AS OF {now} UP TO {now}"
        ))
        .await
        .unwrap();
    expect_empty_notice();
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[allow(clippy::disallowed_methods)]
async fn test_empty_subscribe_error() {
    let server = test_util::TestHarness::default()
        .with_now(NOW_ZERO.clone())
        .start()
        .await;
    let client = server.connect().await.unwrap();

    client
        .batch_execute("CREATE TABLE t (a int)")
        .await
        .unwrap();
    let now = test_util::get_explain_timestamp("t", &client).await;
    let e = client
        .batch_execute(&format!("SUBSCRIBE TO t AS OF {now} UP TO {}", now - 1))
        .await
        .expect_err("expected DB error");
    let e = e.as_db_error().expect("expected DB error");
    assert!(e.code().code() == "22000")
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_subscribe_basic() {
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();
    let mut client_writes = server.connect(postgres::NoTls).unwrap();
    let mut client_reads = server.connect(postgres::NoTls).unwrap();

    server.enable_feature_flags(&["enable_index_options", "enable_logical_compaction_window"]);

    // Create a table with disabled compaction.
    client_writes
        .batch_execute("CREATE TABLE t (data text) WITH (RETAIN HISTORY FOR '1000 hours')")
        .unwrap();
    client_writes.batch_execute("SELECT * FROM t").unwrap();
    client_reads
        .batch_execute(
            "BEGIN;
         DECLARE c CURSOR FOR SUBSCRIBE t;",
        )
        .unwrap();
    // Locks the timestamp of the SUBSCRIBE to before any of the following INSERTs, which is required
    // for mz_timestamp column to be accurate
    let _ = client_reads.query_one("FETCH 0 c", &[]);

    let mut events = vec![];

    for i in 1..=3 {
        let data = format!("line {}", i);
        client_writes
            .execute("INSERT INTO t VALUES ($1)", &[&data])
            .unwrap();
        let row = client_reads.query_one("FETCH ALL c", &[]).unwrap();
        assert_eq!(row.get::<_, i64>("mz_diff"), 1);
        assert_eq!(row.get::<_, String>("data"), data);
        events.push((row.get::<_, MzTimestamp>("mz_timestamp").0, data));

        if i > 1 {
            // write timestamps should all increase
            assert!(events[i - 1].0 > events[i - 2].0);
        }
    }

    // Now subscribe without a snapshot as of each timestamp, verifying that when we do
    // so we only see events that occur as of or later than that timestamp.
    for (ts, _) in &events {
        client_reads
            .batch_execute(&*format!(
                "COMMIT; BEGIN;
            DECLARE c CURSOR FOR SUBSCRIBE t WITH (SNAPSHOT = false) AS OF {}",
                ts - 1
            ))
            .unwrap();

        // Skip by the things we won't be able to see.
        for (_, expected) in events.iter().skip_while(|(inner_ts, _)| inner_ts < ts) {
            let actual = client_reads.query_one("FETCH c", &[]).unwrap();
            assert_eq!(actual.get::<_, String>("data"), *expected);
        }
    }

    // Now subscribe with a snapshot as of each timestamp. We should see a batch of
    // updates all at the subscribed timestamp, and then updates afterward.
    for (ts, _) in &events {
        client_reads
            .batch_execute(&*format!(
                "COMMIT; BEGIN;
            DECLARE c CURSOR FOR SUBSCRIBE t AS OF {}",
                ts - 1
            ))
            .unwrap();

        for &(mut expected_ts, ref expected_data) in events.iter() {
            if expected_ts < ts - 1 {
                // If the thing we initially got was before the timestamp, it should have gotten
                // fast-forwarded up to the timestamp.
                expected_ts = ts - 1;
            }

            let actual = client_reads.query_one("FETCH c", &[]).unwrap();
            assert_eq!(actual.get::<_, String>("data"), *expected_data);
            assert_eq!(actual.get::<_, MzTimestamp>("mz_timestamp").0, expected_ts);
        }
    }

    // Check that a subscription with `UP TO` is cut off at the proper point
    let begin = events[0].0;
    for (ts, _) in &events {
        client_reads
            .batch_execute(&*format!(
                "COMMIT; BEGIN; DECLARE c CURSOR FOR SUBSCRIBE t AS OF {begin} UP TO {ts}"
            ))
            .unwrap();
        for (expected_ts, expected_data) in events.iter() {
            if expected_ts >= ts {
                // We hit the `UP TO`; we should be done.
                break;
            }

            let actual = client_reads.query_one("FETCH c", &[]).unwrap();
            assert_eq!(actual.get::<_, String>("data"), *expected_data);
            assert_eq!(actual.get::<_, MzTimestamp>("mz_timestamp").0, *expected_ts);
        }
        // Make sure no rows from after or equal to the `UP TO` show up.
        // This also checks that the subscribe has been dropped, since
        // we don't specify a timeout.
        let should_be_empty = client_reads.query("FETCH c", &[]).unwrap();
        assert!(should_be_empty.is_empty())
    }

    // Aggressively compact the data in the index, then subscribe an unmaterialized
    // view derived from the index. This previously selected an invalid
    // `AS OF` timestamp (database-issues#1666).
    client_writes
        .batch_execute("ALTER TABLE t SET (RETAIN HISTORY = FOR '1s')")
        .unwrap();
    client_writes
        .batch_execute("CREATE VIEW v AS SELECT * FROM t")
        .unwrap();
    client_reads
        .batch_execute(
            "COMMIT; BEGIN;
         DECLARE c CURSOR FOR SUBSCRIBE v;",
        )
        .unwrap();
    let rows = client_reads.query("FETCH ALL c", &[]).unwrap();
    assert_eq!(rows.len(), 3);
    for i in 0..3 {
        assert_eq!(rows[i].get::<_, i64>("mz_diff"), 1);
        assert_eq!(rows[i].get::<_, String>("data"), format!("line {}", i + 1));
    }

    // Wait until compaction kicks in and we get an error on trying to read from the cursor.
    let err = loop {
        client_reads
            .batch_execute("COMMIT; BEGIN; DECLARE c CURSOR FOR SUBSCRIBE v AS OF 1")
            .unwrap();

        if let Err(err) = client_reads.query("FETCH ALL c", &[]) {
            break err;
        }
    };

    let err = err.unwrap_db_error();
    assert_eq!(
        err.message(),
        "could not find a valid timestamp for the query"
    );
    let detail = err.detail().expect("error should have detail");
    // Replace timestamps and GlobalIds with placeholders for comparison
    let detail = Regex::new(r"\s*\d+ \([^)]+\)")
        .unwrap()
        .replace_all(detail, "<TIMESTAMP>");
    let detail = Regex::new(r"u\d+").unwrap().replace_all(&detail, "<ID>");
    let expected_detail = "Constraints:
lower:
  (Storage inputs: [<ID>]): [<TIMESTAMP>]
upper:
  (Query's AS OF): [<TIMESTAMP>]
";
    assert_eq!(
        detail, expected_detail,
        "detail mismatch:\ngot:\n{detail}\nexpected:\n{expected_detail}"
    );
}

/// Test the done messages by sending inserting a single row and waiting to
/// observe it. Since SUBSCRIBE always sends a progressed message at the end of its
/// batches and we won't yet insert a second row, we know that if we've seen a
/// data row we will also see one progressed message.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_subscribe_progress() {
    let server = test_util::TestHarness::default().start_blocking();

    for has_initial_data in [false, true] {
        for has_index in [false, true] {
            for has_snapshot in [false, true] {
                let mut client_writes = server.connect(postgres::NoTls).unwrap();
                let mut client_reads = server.connect(postgres::NoTls).unwrap();

                info!(
                    msg = "Running test",
                    has_initial_data, has_index, has_snapshot
                );

                client_writes
                    .batch_execute("CREATE TABLE t1 (data text)")
                    .unwrap();
                if has_index {
                    client_writes
                        .batch_execute("CREATE INDEX i1 on t1(data)")
                        .unwrap();
                }
                if has_initial_data {
                    client_writes
                        .batch_execute("INSERT INTO t1 VALUES ('snapdata')")
                        .unwrap();
                }
                client_reads
                    .batch_execute(&format!(
                        "COMMIT; BEGIN;
                DECLARE c1 CURSOR FOR SUBSCRIBE t1 WITH (PROGRESS, SNAPSHOT = {})",
                        has_snapshot
                    ))
                    .unwrap();

                // Asserts that the next data message is `data`. Ignores any progress
                // messages that occur first.
                //
                // Returns the timestamp at which that data arrived.
                fn await_data(
                    client: &mut postgres::Client,
                    last_seen_ts: &mut u64,
                    data: &str,
                ) -> u64 {
                    // We have to try several times. It might be that the FETCH gets a
                    // progress statements rather than data. We retry until we get the batch
                    // that has the data.
                    debug!("awaiting data: {data}");
                    loop {
                        let rows = client.query("FETCH 1 c1", &[]).unwrap();
                        debug!(row = ?rows.first());
                        let data_row = match rows.first() {
                            Some(row) if row.try_get::<_, String>("data").is_ok() => row,
                            _ => continue, // retry
                        };
                        assert_eq!(data_row.get::<_, bool>("mz_progressed"), false);
                        assert_eq!(data_row.get::<_, i64>("mz_diff"), 1);
                        assert_eq!(data_row.get::<_, String>("data"), data);
                        let ts = data_row.get::<_, MzTimestamp>("mz_timestamp").0;
                        assert!(ts >= *last_seen_ts);
                        *last_seen_ts = ts;
                        return ts;
                    }
                }

                // Asserts that the next message has a timestamp of at least `ts` and is a progress message.
                //
                // Returns the timestamp of the progress message.
                fn await_progress(
                    client: &mut postgres::Client,
                    last_seen_ts: &mut u64,
                    ts: u64,
                ) -> u64 {
                    debug!("awaiting progress");
                    let row = client.query_one("FETCH 1 c1", &[]).unwrap();
                    debug!(?row);
                    assert_eq!(row.get::<_, bool>("mz_progressed"), true);
                    assert_eq!(row.get::<_, Option<i64>>("mz_diff"), None);
                    assert_eq!(row.get::<_, Option<String>>("data"), None);
                    let progress_ts = row.get::<_, MzTimestamp>("mz_timestamp").0;
                    assert!(progress_ts >= ts);
                    assert!(progress_ts >= *last_seen_ts);
                    *last_seen_ts = progress_ts;
                    progress_ts
                }

                let mut last_seen_ts = 0;

                // The first message should always be a progress message indicating the
                // snapshot time, followed by the data in the snapshot at that time,
                // followed by an progress message indicating the end of the snapshot.
                let snapshot_ts = await_progress(&mut client_reads, &mut last_seen_ts, 0);
                if has_initial_data && has_snapshot {
                    await_data(&mut client_reads, &mut last_seen_ts, "snapdata");
                }
                await_progress(&mut client_reads, &mut last_seen_ts, snapshot_ts + 1);

                for i in 1..=3 {
                    let data = format!("line {}", i);
                    client_writes
                        .execute("INSERT INTO t1 VALUES ($1)", &[&data])
                        .unwrap();
                    let data_ts = await_data(&mut client_reads, &mut last_seen_ts, &data);
                    await_progress(&mut client_reads, &mut last_seen_ts, data_ts + 1);
                }

                client_writes
                    .batch_execute("DROP TABLE t1 CASCADE")
                    .unwrap();
            }
        }
    }
}

// Verifies that subscribing to non-nullable columns with progress information
// turns them into nullable columns. See database-issues#1946.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_subscribe_progress_non_nullable_columns() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client_writes = server.connect(postgres::NoTls).unwrap();
    let mut client_reads = server.connect(postgres::NoTls).unwrap();

    client_writes
        .batch_execute("CREATE TABLE t2 (data text NOT NULL)")
        .unwrap();
    client_writes
        .batch_execute("INSERT INTO t2 VALUES ('data')")
        .unwrap();
    client_reads
        .batch_execute(
            "COMMIT; BEGIN;
            DECLARE c2 CURSOR FOR SUBSCRIBE t2 WITH (PROGRESS);",
        )
        .unwrap();

    #[derive(PartialEq)]
    enum State {
        WaitingForData,
        WaitingForProgress,
        Done,
    }

    let mut state = State::WaitingForData;

    // Wait for one progress statement after seeing the data update.
    // Alternatively, we could just check any progress statement to make sure
    // that columns are in fact `Options`

    while state != State::Done {
        let row = client_reads.query_one("FETCH 1 c2", &[]).unwrap();

        if !row.get::<_, bool>("mz_progressed") {
            assert_eq!(row.get::<_, i64>("mz_diff"), 1);
            assert_eq!(row.get::<_, String>("data"), "data");
            state = State::WaitingForProgress;
        } else if state == State::WaitingForProgress {
            assert_eq!(row.get::<_, bool>("mz_progressed"), true);
            assert_eq!(row.get::<_, Option<i64>>("mz_diff"), None);
            assert_eq!(row.get::<_, Option<String>>("data"), None);
            state = State::Done;
        }
    }
}

/// Verifies that we get continuous progress messages, regardless of if we
/// receive data or not.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_subcribe_continuous_progress() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client_writes = server.connect(postgres::NoTls).unwrap();
    let mut client_reads = server.connect(postgres::NoTls).unwrap();

    client_writes
        .batch_execute("CREATE TABLE t1 (data text)")
        .unwrap();
    client_reads
        .batch_execute(
            "COMMIT; BEGIN;
         DECLARE c1 CURSOR FOR SUBSCRIBE t1 WITH (PROGRESS);",
        )
        .unwrap();

    let mut last_ts = MzTimestamp(u64::MIN);
    let mut verify_rows = move |rows: Vec<Row>| -> (usize, usize) {
        let mut num_data_rows = 0;
        let mut num_progress_rows = 0;

        for row in rows {
            let diff = row.get::<_, Option<i64>>("mz_diff");
            match diff {
                Some(diff) => {
                    num_data_rows += 1;

                    assert_eq!(diff, 1);
                    assert_eq!(row.get::<_, bool>("mz_progressed"), false);
                    let data = row.get::<_, Option<String>>("data");
                    assert!(data.is_some());
                }
                None => {
                    num_progress_rows += 1;

                    assert_eq!(row.get::<_, bool>("mz_progressed"), true);
                    assert_eq!(row.get::<_, Option<String>>("data"), None);
                }
            }

            let ts: MzTimestamp = row.get("mz_timestamp");
            assert!(last_ts <= ts);
            last_ts = ts;
        }

        (num_data_rows, num_progress_rows)
    };

    // make sure we see progress without any data ever being produced
    loop {
        let rows = client_reads.query("FETCH ALL c1", &[]).unwrap();
        let (num_data_rows, num_progress_rows) = verify_rows(rows);
        assert_eq!(num_data_rows, 0);
        if num_progress_rows > 0 {
            break;
        }
    }

    client_writes
        .execute("INSERT INTO t1 VALUES ($1)", &[&"hello".to_owned()])
        .unwrap();

    // fetch away the data message, plus maybe some progress messages
    let mut num_data_rows = 0;
    let mut num_progress_rows = 0;

    while num_data_rows == 0 || num_progress_rows == 0 {
        let rows = client_reads.query("FETCH ALL c1", &[]).unwrap();
        let (current_num_data_rows, current_num_progress_rows) = verify_rows(rows);
        num_data_rows += current_num_data_rows;
        num_progress_rows += current_num_progress_rows;
    }

    // Try and read some progress messages. The normal update interval is
    // 1s, so only wait for two updates. Otherwise this would run for too long.
    for _i in 1..=2 {
        let rows = client_reads.query("FETCH ALL c1", &[]).unwrap();

        let (num_data_rows, num_progress_rows) = verify_rows(rows);
        assert_eq!(num_data_rows, 0);
        assert!(num_progress_rows > 0);
    }
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_subscribe_fetch_timeout() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    client.batch_execute("CREATE TABLE t (i INT8)").unwrap();
    client
        .batch_execute("INSERT INTO t VALUES (1), (2), (3);")
        .unwrap();
    client
        .batch_execute(
            "BEGIN;
         DECLARE c CURSOR FOR SUBSCRIBE t;",
        )
        .unwrap();

    let expected: Vec<i64> = vec![1, 2, 3];
    let mut expected_iter = expected.iter();
    let mut next = expected_iter.next();

    // Test 0s timeouts.
    while let Some(expect) = next {
        let rows = client.query("FETCH c WITH (TIMEOUT = '0s')", &[]).unwrap();
        // It is fine for there to be no rows ready yet. Immediately try again because
        // they should be ready soon.
        if rows.len() != 1 {
            continue;
        }
        assert_eq!(rows[0].get::<_, i64>(2), *expect);

        next = expected_iter.next();
    }

    // Test a 1s timeout and make sure we waited for at least that long.
    let before = Instant::now();
    let rows = client.query("FETCH c WITH (TIMEOUT = '1s')", &[]).unwrap();
    let duration = before.elapsed();
    assert_eq!(rows.len(), 0);
    // Make sure we waited at least 1s but also not too long.
    assert!(duration >= Duration::from_secs(1));
    assert!(duration < Duration::from_secs(10));

    // Make a new cursor. Try to fetch more rows from it than exist. Verify that
    // we got all the rows we expect and also waited for at least the timeout
    // duration. Cursor may take a moment to be ready, so do it in a loop.
    client
        .batch_execute(
            "COMMIT; BEGIN;
        DECLARE c CURSOR FOR SUBSCRIBE t",
        )
        .unwrap();
    loop {
        let before = Instant::now();
        let rows = client
            .query("FETCH 4 c WITH (TIMEOUT = '1s')", &[])
            .unwrap();
        let duration = before.elapsed();
        if rows.len() != 0 {
            assert_eq!(rows.len(), expected.len());
            assert!(duration >= Duration::from_secs(1));
            assert!(duration < Duration::from_secs(10));
            for i in 0..expected.len() {
                assert_eq!(rows[i].get::<_, i64>(2), expected[i])
            }
            break;
        }
    }

    // Another fetch should return nothing.
    let rows = client.query("FETCH c WITH (TIMEOUT = '0s')", &[]).unwrap();
    assert_eq!(rows.len(), 0);

    // Make a third cursor. Fetch should return immediately if there are enough
    // rows, even with a really long timeout.
    //
    // Regression test for database-issues#1949
    client
        .batch_execute(
            "COMMIT; BEGIN;
        DECLARE c CURSOR FOR SUBSCRIBE t",
        )
        .unwrap();
    let before = Instant::now();
    // NB: This timeout is chosen such that the test will timeout if the bad
    // behavior occurs.
    let rows = client
        .query("FETCH 3 c WITH (TIMEOUT = '1h')", &[])
        .unwrap();
    let duration = before.elapsed();
    assert_eq!(rows.len(), expected.len());
    assert!(duration < Duration::from_secs(10));
    for i in 0..expected.len() {
        assert_eq!(rows[i].get::<_, i64>(2), expected[i])
    }
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_subscribe_fetch_wait() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    client.batch_execute("CREATE TABLE t (i INT8)").unwrap();
    client
        .batch_execute("INSERT INTO t VALUES (1), (2), (3)")
        .unwrap();
    client
        .batch_execute(
            "BEGIN;
         DECLARE c CURSOR FOR SUBSCRIBE t;",
        )
        .unwrap();

    let expected: Vec<i64> = vec![1, 2, 3];
    let mut expected_iter = expected.iter();
    let mut next = expected_iter.next();

    while let Some(expect) = next {
        // FETCH with no timeout will wait for at least 1 result.
        let rows = client.query("FETCH c", &[]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get::<_, i64>(2), *expect);
        next = expected_iter.next();
    }

    // Try again with FETCH ALL. ALL only guarantees that all available rows will
    // be returned, but it's up to the system to decide what is available. This
    // means that we could still get only one row per request, and we won't know
    // how many rows will come back otherwise.
    client
        .batch_execute(
            "COMMIT; BEGIN;
        DECLARE c CURSOR FOR SUBSCRIBE t;",
        )
        .unwrap();
    let mut expected_iter = expected.iter().peekable();
    while expected_iter.peek().is_some() {
        let rows = client.query("FETCH ALL c", &[]).unwrap();
        assert!(rows.len() > 0);
        for row in rows {
            let next = expected_iter.next().unwrap();
            assert_eq!(*next, row.get::<_, i64>(2));
        }
    }

    // Verify that the wait only happens for SUBSCRIBE. A SELECT with 0 rows should not
    // block.
    client.batch_execute("COMMIT").unwrap();
    client.batch_execute("CREATE TABLE empty ()").unwrap();
    client
        .batch_execute(
            "BEGIN;
         DECLARE c CURSOR FOR SELECT * FROM empty;",
        )
        .unwrap();
    let rows = client.query("FETCH c", &[]).unwrap();
    assert_eq!(rows.len(), 0);
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_subscribe_empty_upper_frontier() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    client
        .batch_execute("CREATE MATERIALIZED VIEW foo AS VALUES (1), (2), (3);")
        .unwrap();

    let subscribe = client
        .query("SUBSCRIBE foo WITH (SNAPSHOT = false)", &[])
        .unwrap();
    assert_eq!(0, subscribe.len());

    let subscribe = client.query("SUBSCRIBE foo WITH (SNAPSHOT)", &[]).unwrap();
    assert_eq!(3, subscribe.len());
}

// Tests that a client that launches a non-terminating SUBSCRIBE and disconnects
// does not keep the server alive forever.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
#[allow(clippy::disallowed_methods)]
async fn test_subscribe_shutdown() {
    let server = test_util::TestHarness::default().start().await;

    let (client, conn_task) = server.connect().with_handle().await.unwrap();

    // Create a table with no data that we can SUBSCRIBE. This is the simplest
    // way to cause a SUBSCRIBE to never terminate.
    client.batch_execute("CREATE TABLE t ()").await.unwrap();

    // Launch the ill-fated subscribe.
    client
        .copy_out("COPY (SUBSCRIBE t) TO STDOUT")
        .await
        .unwrap();

    // Un-gracefully abort the connection.
    // We need to await `conn_task` to actually deliver the `abort`. We don't
    // care about the result though (it's probably `JoinError` with `is_cancelled` being true).
    conn_task.abort_and_wait().await;

    // Dropping the server will initiate a graceful shutdown. We previously had
    // a bug where the server would fail to notice that the client running
    // `SUBSCRIBE v` had disconnected, and would hang forever waiting for data
    // to be written to `path`, which in this test never comes. So if this
    // function exits, things are working correctly.
}

// A client that disconnects while its SELECT is being optimized ends its session without waiting
// for the optimizer.
//
// The SELECT parks at the `peek_before_optimize` failpoint until the test hands it back, so the
// optimizer cannot finish first. The test watches the session end through the
// `mz_active_sessions` gauge rather than through SQL, which would park at the failpoint as well.
// The failpoint is process-global, so the test relies on running in its own process, as nextest
// runs it.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
#[allow(clippy::disallowed_methods)]
async fn test_peek_optimization_abandoned_on_disconnect() {
    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.unwrap();
    client
        .batch_execute("CREATE TABLE t (a int)")
        .await
        .unwrap();

    let user_sessions = || {
        server
            .metrics_registry
            .gather()
            .into_iter()
            .find(|family| family.name() == "mz_active_sessions")
            .and_then(|family| {
                family
                    .get_metric()
                    .iter()
                    .find(|m| m.get_label().iter().any(|l| l.value() == "user"))
                    .map(|m| m.get_gauge().value())
            })
            .unwrap_or(0.0)
    };

    let (victim, conn_task) = server.connect().with_handle().await.unwrap();
    // The optimizer wait also gives up at the statement timeout, which would end the session
    // without the disconnect being noticed.
    victim
        .batch_execute("SET statement_timeout = 0")
        .await
        .unwrap();
    let sessions_before = user_sessions();

    // Arm only once setup is done, so it's the SELECT below that parks.
    let parked = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    fail::cfg_callback("peek_before_optimize", {
        let parked = Arc::clone(&parked);
        let resume = Arc::clone(&resume);
        move || {
            parked.wait();
            resume.wait();
        }
    })
    .unwrap();

    let query = task::spawn(|| "victim_select", async move {
        victim.query("SELECT * FROM t", &[]).await
    });
    task::spawn_blocking(|| "wait_parked", move || parked.wait()).await;

    conn_task.abort_and_wait().await;
    let session_ended = Retry::default()
        .max_duration(Duration::from_secs(60))
        .retry_async(|_| async {
            if user_sessions() < sessions_before {
                Ok(())
            } else {
                Err(())
            }
        })
        .await
        .is_ok();

    // Hand the optimizer back before asserting, so a failure does not leave it parked.
    fail::remove("peek_before_optimize");
    task::spawn_blocking(|| "resume", move || resume.wait()).await;

    assert!(
        session_ended,
        "session still waits for the optimizer after its client disconnected"
    );
    assert_err!(query.await);
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_subscribe_table_rw_timestamps() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client_interactive = server.connect(postgres::NoTls).unwrap();
    let mut client_subscribe = server.connect(postgres::NoTls).unwrap();

    client_interactive
        .batch_execute("CREATE TABLE t1 (data text)")
        .unwrap();

    client_subscribe
        .batch_execute(
            "COMMIT; BEGIN;
         DECLARE c1 CURSOR FOR SUBSCRIBE t1 WITH (PROGRESS);",
        )
        .unwrap();

    client_interactive.execute("BEGIN", &[]).unwrap();
    client_interactive
        .execute("INSERT INTO t1 VALUES ($1)", &[&"first".to_owned()])
        .unwrap();
    client_interactive
        .execute("INSERT INTO t1 VALUES ($1)", &[&"first".to_owned()])
        .unwrap();
    client_interactive.execute("COMMIT", &[]).unwrap();
    let _ = client_interactive.query("SELECT * FROM T1", &[]).unwrap();
    client_interactive.execute("BEGIN", &[]).unwrap();
    client_interactive
        .execute("INSERT INTO t1 VALUES ($1)", &[&"second".to_owned()])
        .unwrap();
    client_interactive
        .execute("INSERT INTO t1 VALUES ($1)", &[&"second".to_owned()])
        .unwrap();
    client_interactive.execute("COMMIT", &[]).unwrap();
    let _ = client_interactive.query("SELECT * FROM T1", &[]).unwrap();

    let mut first_write_ts = None;
    let mut second_write_ts = None;
    let mut seen_first = false;
    let mut seen_second = false;

    // TODO(aljoscha): We can wrap this with timeout logic, if we want/need to?
    // We need to do multiple FETCH ALL calls. ALL only guarantees that all
    // available rows will be returned, but it's up to the system to decide what
    // is available. This means that we could still get only one row per
    // request, and we won't know how many rows will come back otherwise.
    while !seen_second {
        let rows = client_subscribe.query("FETCH ALL c1", &[]).unwrap();
        for row in rows.iter() {
            let mz_timestamp = row.get::<_, MzTimestamp>("mz_timestamp");
            let mz_progressed = row.get::<_, Option<bool>>("mz_progressed").unwrap();
            let mz_diff = row.get::<_, Option<i64>>("mz_diff");
            let data = row.get::<_, Option<String>>("data");

            if !mz_progressed {
                // Actual data
                let mz_diff = mz_diff.unwrap();
                let data = data.unwrap();
                if !seen_first {
                    assert_eq!(data, "first");
                    seen_first = true;
                    first_write_ts = Some(mz_timestamp);
                } else {
                    assert_eq!(data, "second");
                    seen_second = true;
                    second_write_ts = Some(mz_timestamp);
                }
                assert_eq!(mz_diff, 2);
            }
        }
    }

    client_subscribe.batch_execute("COMMIT;").unwrap();

    assert!(seen_first);
    assert!(seen_second);

    let first_write_ts = first_write_ts.unwrap();
    let second_write_ts = second_write_ts.unwrap();
    assert!(first_write_ts <= second_write_ts);
}

// Tests that temporary views created by one connection cannot be viewed
// by another connection.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_temporary_views() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client_a = server.connect(postgres::NoTls).unwrap();
    let mut client_b = server.connect(postgres::NoTls).unwrap();
    client_a
        .batch_execute("CREATE VIEW v AS VALUES (1, 'foo'), (2, 'bar'), (3, 'foo'), (1, 'bar')")
        .unwrap();
    client_a
        .batch_execute("CREATE TEMPORARY VIEW temp_v AS SELECT * FROM v")
        .unwrap();

    let query_v = "SELECT count(*) FROM v;";
    let query_temp_v = "SELECT count(*) FROM temp_v;";

    // Ensure that client_a can query v and temp_v.
    let count: i64 = client_b.query_one(query_v, &[]).unwrap().get("count");
    assert_eq!(4, count);
    let count: i64 = client_a.query_one(query_temp_v, &[]).unwrap().get("count");
    assert_eq!(4, count);

    // Ensure that client_b can query v, but not temp_v.
    let count: i64 = client_b.query_one(query_v, &[]).unwrap().get("count");
    assert_eq!(4, count);

    let err = client_b.query_one(query_temp_v, &[]).unwrap_db_error();
    assert_eq!(err.message(), "unknown catalog item \'temp_v\'");
}

// Test EXPLAIN TIMESTAMP with tables.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_explain_timestamp_table() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    let timestamp_re = Regex::new(r"\s*(\d+) \(\d+-\d\d-\d\d \d\d:\d\d:\d\d.\d\d\d\)").unwrap();

    client.batch_execute("CREATE TABLE t1 (i1 int)").unwrap();

    let expect = "                query timestamp:<TIMESTAMP>
          oracle read timestamp:<TIMESTAMP>
largest not in advance of upper:<TIMESTAMP>
                          upper:[<TIMESTAMP>]
                          since:[<TIMESTAMP>]
        can respond immediately: true
                       timeline: Some(EpochMilliseconds)
              session wall time:<TIMESTAMP>

source materialize.public.t1 (u1, storage):
                  read frontier:[<TIMESTAMP>]
                 write frontier:[<TIMESTAMP>]

binding constraints:
lower:
  (Isolation level: StrictSerializable): [<TIMESTAMP>]\n";

    let row = client
        .query_one("EXPLAIN TIMESTAMP FOR SELECT * FROM t1;", &[])
        .unwrap();
    let explain: String = row.get(0);
    let explain = timestamp_re.replace_all(&explain, "<TIMESTAMP>");
    // The storage inputs constraint appears non-deterministically depending on
    // whether the storage frontier has advanced before the query runs.
    let storage_inputs_re = Regex::new(r"  \(Storage inputs: \[.*\]\): \[<TIMESTAMP>\]\n").unwrap();
    let explain = storage_inputs_re.replace_all(&explain, "");
    assert_eq!(explain, expect, "{explain}\n\n{expect}");
}

// Test `EXPLAIN TIMESTAMP AS JSON`
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_explain_timestamp_json() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    client.batch_execute("CREATE TABLE t1 (i1 int)").unwrap();

    let row = client
        .query_one("EXPLAIN TIMESTAMP AS JSON FOR SELECT * FROM t1;", &[])
        .unwrap();
    let explain: String = row.get(0);
    // Just check that we can round-trip to the original type
    let _explain: TimestampExplanation = serde_json::from_str(&explain).unwrap();
}

// Verify that `EXPLAIN TIMESTAMP ...` within acts like a peek within a transaction.
// That is, ensure the following:
// 1. Consistently returns its transaction timestamp as the "query timestamp"
// 2. Acquires read holds for all objects within the same time domain
// 3. Errors during a write-only transaction
// 4. Errors when an object outside the chosen time domain is referenced
//
// GitHub issue # 18950
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_transactional_explain_timestamps() {
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    let mut client_writes = server.connect(postgres::NoTls).unwrap();
    let mut client_reads = server.connect(postgres::NoTls).unwrap();

    client_writes
        .batch_execute("CREATE TABLE t1 (i1 int)")
        .unwrap();

    client_writes.batch_execute("CREATE SCHEMA s").unwrap();
    client_writes
        .batch_execute("CREATE TABLE s.t2 (i2 int)")
        .unwrap();

    // Verify execution during a write-only txn fails
    client_writes.batch_execute("BEGIN").unwrap();
    client_writes
        .batch_execute("INSERT INTO t1 VALUES (1)")
        .unwrap();
    let error = client_writes
        .query_one("EXPLAIN TIMESTAMP FOR SELECT * FROM t1;", &[])
        .unwrap_err();

    assert!(
        error
            .to_string_with_causes()
            .contains("transaction in write-only mode")
    );

    client_writes.batch_execute("ROLLBACK").unwrap();

    // Verify the transaction timestamp is returned for each select and
    // the read frontier does not advance.
    client_reads.batch_execute("BEGIN").unwrap();
    let mut query_timestamp = None;

    for _ in 1..5 {
        let row = client_reads
            .query_one("EXPLAIN TIMESTAMP AS JSON FOR SELECT * FROM t1;", &[])
            .unwrap();

        let explain: String = row.get(0);
        let explain: TimestampExplanation = serde_json::from_str(&explain).unwrap();
        let explain_timestamp = explain.determination.timestamp_context.timestamp().unwrap();

        if let Some(timestamp) = query_timestamp {
            assert_eq!(timestamp, *explain_timestamp);
        } else {
            query_timestamp = Some(*explain_timestamp);
        }

        let explain_t1_read_frontier = explain
            .sources
            .first()
            .unwrap()
            .read_frontier
            .first()
            .unwrap();

        // Ensure `t1`'s read frontier remains <= the query timestamp
        assert!(*explain_t1_read_frontier <= query_timestamp.unwrap());

        // Inserting tends to cause sources to compact, so this should ideally
        // strengthen the assertion above that `t1`'s read frontier should
        // not advance during the txn
        client_writes
            .batch_execute("INSERT INTO t1 VALUES (1)")
            .unwrap();
    }

    // Errors when an object outside the chosen time domain is referenced
    let error = client_reads
        .query_one("EXPLAIN TIMESTAMP FOR SELECT * FROM s.t2;", &[])
        .unwrap_err();

    assert!(
        error
            .to_string_with_causes()
            .contains("Transactions can only reference objects in the same timedomain")
    );

    client_reads.batch_execute("COMMIT").unwrap();

    // Since mz_now() is a custom function, the postgres client will look it up in the catalog on
    // first use. If the first use happens to be in a transaction, then we can get unexpected time
    // domain errors. This is an annoying hack to load the information in the postgres client before
    // we start any transactions.
    client_reads.query_one("SELECT mz_now();", &[]).unwrap();

    // Ensure behavior is same when starting txn with `SELECT`
    client_reads.batch_execute("BEGIN").unwrap();

    client_reads.query("SELECT * FROM t1;", &[]).unwrap();

    let row = client_reads
        .query_one("SELECT mz_now()::text;", &[])
        .unwrap();

    let mz_now_ts_raw: String = row.get(0);
    let mz_now_timestamp = Timestamp::new(mz_now_ts_raw.parse().unwrap());

    let row = client_reads
        .query_one("EXPLAIN TIMESTAMP AS JSON FOR SELECT * FROM t1;", &[])
        .unwrap();

    let explain: String = row.get(0);
    let explain: TimestampExplanation = serde_json::from_str(&explain).unwrap();
    let explain_timestamp = explain.determination.timestamp_context.timestamp().unwrap();

    assert_eq!(*explain_timestamp, mz_now_timestamp);
}

// Test that the since for `mz_cluster_replica_utilization` is held back by at least
// 30 days, which is required for the frontend observability work.
//
// Feel free to modify this test if that product requirement changes,
// but please at least keep _something_ that tests that custom compaction windows are working.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(coverage, ignore)] // https://github.com/MaterializeInc/database-issues/issues/5600
#[ignore] // TODO: Reenable when https://linear.app/materializeinc/issue/SQL-407 is fixed
#[allow(clippy::disallowed_methods)]
async fn test_utilization_hold() {
    const THIRTY_DAYS_MS: u64 = 30 * 24 * 60 * 60 * 1000;
    // `mz_catalog_server` tests indexes, `quickstart` tests tables.
    // The bool determines whether we are testing indexes.
    const CLUSTERS_TO_TRY: &[&str] = &["mz_catalog_server", "quickstart"];
    const QUERIES_TO_TRY: &[&str] = &["SELECT * FROM mz_internal.mz_cluster_replica_statuses"];

    let now_millis = 619388520000;
    let past_millis = now_millis - THIRTY_DAYS_MS;
    let past_since = Timestamp::from(past_millis);

    let now = Arc::new(Mutex::new(past_millis));
    let now_fn = {
        let timestamp = Arc::clone(&now);
        NowFn::from(move || *timestamp.lock().unwrap())
    };
    let data_dir = tempfile::tempdir().unwrap();

    // Create the server with the past time, to make sure the table is created.
    let server = test_util::TestHarness::default()
        .with_now(now_fn)
        .data_directory(data_dir.path())
        .start()
        .await;

    // Fast-forward time to make sure the table is still readable at the old time.
    *now.lock().unwrap() = now_millis;

    let client = server.connect().await.unwrap();

    for q in QUERIES_TO_TRY {
        let explain_q = &format!("EXPLAIN TIMESTAMP AS JSON FOR {q}");
        for cluster in CLUSTERS_TO_TRY {
            client
                .execute(&format!("SET cluster={cluster}"), &[])
                .await
                .unwrap();

            let row = client.query_one(explain_q, &[]).await.unwrap();
            let explain: String = row.get(0);
            let explain: TimestampExplanation = serde_json::from_str(&explain).unwrap();

            // Assert that we actually used the indexes/tables, as required
            for s in &explain.sources {
                assert!(s.name.ends_with("compute)"));
            }

            // If we're not in EpochMilliseconds, the timestamp math below is invalid, so assert that here.
            assert!(matches!(
                explain.determination.timestamp_context,
                TimestampContext::TimelineTimestamp {
                    timeline: Timeline::EpochMilliseconds,
                    ..
                }
            ));
            let since = explain
                .determination
                .since
                .into_option()
                .expect("The since must be finite");
            // Plus 10 to allow for a small number of write timestamps to be
            // consumed.
            assert!(since.less_equal(&past_since.checked_add(10).unwrap()));
            // Assert we aren't lagging by more than 30 days + 1 second.
            // If we ever make the since granularity configurable, this line will
            // need to be changed.
            assert!(past_since.less_equal(&since.checked_add(1000).unwrap()));
        }
    }

    // Check that we can turn off retention
    let sys_client = server
        .connect()
        .internal()
        .user(&SYSTEM_USER.name)
        .await
        .unwrap();

    sys_client
        .execute("ALTER SYSTEM SET metrics_retention='1s'", &[])
        .await
        .unwrap();

    // This is a bit clunky, but setting the metrics_retention will not
    // propagate to all tables instantly. We have to retry the queries below,
    // but only up to a point.
    let deadline = Instant::now() + Duration::from_secs(60);

    'retry: loop {
        let now = Instant::now();
        if now > deadline {
            panic!("sinces did not advance as expected in time");
        }

        let mut all_sinces_correct = true;

        for q in QUERIES_TO_TRY {
            let explain_q = &format!("EXPLAIN TIMESTAMP AS JSON FOR {q}");
            for cluster in CLUSTERS_TO_TRY {
                client
                    .execute(&format!("SET cluster={cluster}"), &[])
                    .await
                    .unwrap();
                let row = client.query_one(explain_q, &[]).await.unwrap();
                let explain: String = row.get(0);
                let explain: TimestampExplanation = serde_json::from_str(&explain).unwrap();
                let since = explain
                    .determination
                    .since
                    .into_option()
                    .expect("The since must be finite");
                // Check that since is not more than 2 seconds in the past
                let since_is_correct = Timestamp::new(now_millis)
                    .less_equal(&since.step_forward_by(&Timestamp::new(2000)));

                if !since_is_correct {
                    info!(now_millis = ?now_millis, since = ?since, query = ?q,
                          "since has not yet advanced to expected time, retrying");
                }

                all_sinces_correct &= since_is_correct;
            }
        }

        if all_sinces_correct {
            break 'retry;
        }
    }
}

// Test that a query that causes a compute instance to panic will resolve
// the panic and allow the compute instance to restart (instead of crash loop
// forever) when a client is terminated (disconnects from the server) instead
// of cancelled (sends a pgwire cancel request on a new connection).
#[ignore] // TODO(necaris): Re-enable this as soon as possible
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
#[allow(clippy::disallowed_methods)]
async fn test_github_12546() {
    let server = test_util::TestHarness::default()
        .with_propagate_crashes(false)
        .unsafe_mode()
        .start()
        .await;
    server
        .enable_feature_flags(&["unsafe_enable_unsafe_functions"])
        .await;

    let (client, conn_task) = server.connect().with_handle().await.unwrap();

    client
        .batch_execute("CREATE TABLE test(a text);")
        .await
        .unwrap();
    client
        .batch_execute("INSERT INTO test VALUES ('a');")
        .await
        .unwrap();

    let query = client.query("SELECT mz_unsafe.mz_panic(a) FROM test", &[]);
    let timeout = tokio::time::timeout(Duration::from_secs(2), query);
    // We expect the timeout to trigger because the query should be crashing the
    // compute instance.
    assert_eq!(
        timeout.await.unwrap_err().to_string(),
        "deadline has elapsed"
    );

    // Aborting the connection should cause its pending queries to be cancelled,
    // allowing the compute instances to stop crashing while trying to execute
    // them.
    //
    // We need to await `conn_task` to actually deliver the `abort`.
    conn_task.abort_and_wait().await;

    // Make a new connection to verify the compute instance can now start.
    let client = server.connect().await.unwrap();
    assert_eq!(
        client
            .query_one("SELECT count(*) FROM test", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        1,
    );
}

/// Regression test for database-issues#3721.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_github_3721() {
    let server = test_util::TestHarness::default().start_blocking();

    // Verify sinks (SUBSCRIBE) are correctly handled for a dropped cluster.
    {
        let mut client1 = server.connect(postgres::NoTls).unwrap();
        let mut client2 = server.connect(postgres::NoTls).unwrap();

        client1
            .batch_execute("CREATE CLUSTER foo REPLICAS (r1 (size 'scale=1,workers=1'))")
            .unwrap();
        client1.batch_execute("CREATE TABLE t1(f1 int)").unwrap();
        client2.batch_execute("SET CLUSTER = foo").unwrap();
        client2
            .batch_execute(
                "BEGIN; DECLARE c CURSOR FOR SUBSCRIBE (SELECT count(*) FROM t1); FETCH 1 c",
            )
            .unwrap();
        client1.batch_execute("DROP CLUSTER foo CASCADE").unwrap();
        client2
            .batch_execute("ROLLBACK; SET CLUSTER = default")
            .unwrap();
        assert_eq!(
            client2
                .query_one("SELECT count(*) FROM t1", &[])
                .unwrap()
                .get::<_, i64>(0),
            0
        );
    }

    // Verify read holds (transactions) are correctly handled for a dropped cluster.
    {
        let mut client1 = server.connect(postgres::NoTls).unwrap();
        let mut client2 = server.connect(postgres::NoTls).unwrap();

        client1
            .batch_execute("CREATE CLUSTER foo REPLICAS (r1 (size 'scale=1,workers=1'))")
            .unwrap();
        client2.batch_execute("SET CLUSTER = foo").unwrap();
        client2.batch_execute("BEGIN; SELECT * FROM t1").unwrap();
        client1.batch_execute("DROP CLUSTER foo CASCADE").unwrap();
        client2
            .batch_execute("COMMIT; SET CLUSTER = default")
            .unwrap();
        assert_eq!(
            client2
                .query_one("SELECT count(*) FROM t1", &[])
                .unwrap()
                .get::<_, i64>(0),
            0
        );
    }
}

#[mz_ore::test]
// Tests github issue database-issues#3761
#[allow(clippy::disallowed_methods)]
fn test_subscribe_outlive_cluster() {
    let server = test_util::TestHarness::default().start_blocking();

    // Verify sinks (SUBSCRIBE) are correctly handled for a dropped cluster, when a new cluster is created.
    let mut client1 = server.connect(postgres::NoTls).unwrap();
    let mut client2 = server.connect(postgres::NoTls).unwrap();
    let client2_cancel = client2.cancel_token();

    client1
        .batch_execute("CREATE CLUSTER foo REPLICAS (r1 (size 'scale=1,workers=1'))")
        .unwrap();
    client1.batch_execute("CREATE TABLE t1(f1 int)").unwrap();
    client2.batch_execute("SET CLUSTER = foo").unwrap();
    client2
        .batch_execute("BEGIN; DECLARE c CURSOR FOR SUBSCRIBE (SELECT count(*) FROM t1); FETCH 1 c")
        .unwrap();
    client1.batch_execute("DROP CLUSTER foo CASCADE").unwrap();
    client1
        .batch_execute("CREATE CLUSTER newcluster REPLICAS (r1 (size 'scale=1,workers=1'))")
        .unwrap();
    client2_cancel.cancel_query(postgres::NoTls).unwrap();
    // The cancel is asynchronous and might race with subsequent commands.
    // Retry ROLLBACK in a loop in case it gets canceled.
    Retry::default()
        .max_tries(5)
        .clamp_backoff(Duration::from_millis(100))
        .retry(|_| client2.batch_execute("ROLLBACK; SET CLUSTER = default"))
        .unwrap();
    assert_eq!(
        client2
            .query_one("SELECT count(*) FROM t1", &[])
            .unwrap()
            .get::<_, i64>(0),
        0
    );
}

/// Regression test for SQL-267. A blind INSERT packs its rows against the table's RelationDesc as
/// of when it ran, but group commit resolves the append to whatever version is latest by the time
/// it commits. An ALTER TABLE ADD COLUMN landing in between used to leave group commit encoding
/// those rows against a wider descriptor, which panicked the persist table write worker and took
/// environmentd down with it.
///
/// The window is a cross-thread gap, so the test drives it through the
/// `insert_after_pack_before_commit` failpoint as a rendezvous: the INSERT blocks there and tells
/// the test it has arrived, the test widens the table, then the test hands it back. No wall-clock
/// waiting is involved, so there is no window to miss.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_insert_concurrent_alter_table() {
    let server = test_util::TestHarness::default().start_blocking();
    server.enable_feature_flags(&["enable_alter_table_add_column"]);

    let mut ddl_client = server.connect(postgres::NoTls).unwrap();
    ddl_client.batch_execute("CREATE TABLE t (a int)").unwrap();
    ddl_client
        .batch_execute("INSERT INTO t VALUES (1)")
        .unwrap();

    // Arm only once setup is done, so it's the INSERT below that parks and not one of these.
    let packed = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    fail::cfg_callback("insert_after_pack_before_commit", {
        let packed = Arc::clone(&packed);
        let resume = Arc::clone(&resume);
        move || {
            // This runs on a worker of the server's runtime, and `resume` does not clear until the
            // `ALTER TABLE` below has committed. That statement needs the runtime to get there:
            // its catalog writes, the persist schema evolution, and the table registration all run
            // as tasks, and the harness caps Consensus at a single connection, so a worker parked
            // here can stall the statement, which in turn never releases the worker.
            // `block_in_place` hands this worker's queue to another thread before parking.
            tokio::task::block_in_place(|| {
                packed.wait();
                resume.wait();
            });
        }
    })
    .unwrap();

    let mut writer = server.connect(postgres::NoTls).unwrap();
    let (writer_tx, writer_rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let _ = writer_tx.send(writer.batch_execute("INSERT INTO t VALUES (100)"));
    });

    // Returns once the INSERT has packed its rows and reached the failpoint, so the ALTER below
    // cannot land too early.
    packed.wait();

    // Widen the table while the INSERT's rows sit packed against the old schema.
    ddl_client
        .batch_execute("ALTER TABLE t ADD COLUMN b int")
        .unwrap();

    // Disarm before handing the INSERT back, so the one at the end of this test doesn't park at a
    // rendezvous nobody is waiting on.
    fail::remove("insert_after_pack_before_commit");
    resume.wait();

    let insert_res = writer_rx
        .recv_timeout(Duration::from_secs(60))
        .expect("INSERT finished");

    // The rows were packed against the old schema, so this should come back as a serialization
    // failure instead of getting appended.
    let err = insert_res
        .expect_err("stale write must be rejected")
        .unwrap_db_error();
    assert_eq!(err.code(), &SqlState::T_R_SERIALIZATION_FAILURE);
    assert_contains!(err.message(), "was concurrently modified");

    // The table still works at its new schema, and the rejected row didn't land.
    let rows = ddl_client
        .query("SELECT a, b FROM t ORDER BY a", &[])
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>(0), 1);
    assert_eq!(rows[0].get::<_, Option<i32>>(1), None);
    ddl_client
        .batch_execute("INSERT INTO t VALUES (9, 10)")
        .unwrap();
}

// A SELECT whose `emit_timestamp_notice` notice is explained after an index it read was dropped
// returns its rows without the notice, instead of aborting environmentd.
//
// The SELECT parks at the `timestamp_notice_before_dispatch` failpoint, after it has read through
// the index and before the coordinator looks up the index's frontiers for the notice. The failpoint
// is process-global, so the test relies on running in its own process, as nextest runs it.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_timestamp_notice_after_concurrent_index_drop() {
    let server = test_util::TestHarness::default().start().await;
    let ddl_client = server.connect().await.unwrap();
    for stmt in [
        "CREATE TABLE t (a int)",
        "INSERT INTO t VALUES (1)",
        "CREATE DEFAULT INDEX t_idx ON t",
    ] {
        ddl_client.batch_execute(stmt).await.unwrap();
    }

    let notices = Arc::new(Mutex::new(Vec::new()));
    let reader = server
        .connect()
        .notice_callback({
            let notices = Arc::clone(&notices);
            move |notice| {
                notices
                    .lock()
                    .expect("not poisoned")
                    .push(notice.message().to_string())
            }
        })
        .await
        .unwrap();
    reader
        .batch_execute("SET emit_timestamp_notice = true")
        .await
        .unwrap();
    let has_timestamp_notice = || {
        notices
            .lock()
            .expect("not poisoned")
            .iter()
            .any(|n| n.contains("EXPLAIN TIMESTAMP"))
    };

    reader.query("SELECT * FROM t", &[]).await.unwrap();
    assert!(has_timestamp_notice(), "no timestamp notice without a drop");
    notices.lock().expect("not poisoned").clear();

    // Arm only once setup is done, so it's the SELECT below that parks.
    let parked = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    fail::cfg_callback("timestamp_notice_before_dispatch", {
        let parked = Arc::clone(&parked);
        let resume = Arc::clone(&resume);
        move || {
            // This runs on a worker of the runtime that also has to run the `DROP INDEX` below.
            // `block_in_place` hands this worker's queue to another thread before parking.
            tokio::task::block_in_place(|| {
                parked.wait();
                resume.wait();
            });
        }
    })
    .unwrap();

    let select = task::spawn(|| "reader_select", async move {
        reader.query("SELECT * FROM t", &[]).await
    });
    task::spawn_blocking(|| "wait_parked", move || parked.wait()).await;

    ddl_client.batch_execute("DROP INDEX t_idx").await.unwrap();

    // Disarm before handing the SELECT back, so that no later statement parks.
    fail::remove("timestamp_notice_before_dispatch");
    task::spawn_blocking(|| "resume", move || resume.wait()).await;

    let rows = select
        .await
        .expect("SELECT succeeds despite the dropped index");
    assert_eq!(rows.len(), 1);
    assert!(
        !has_timestamp_notice(),
        "timestamp notice despite the dropped index"
    );
    ddl_client
        .batch_execute("SELECT 1")
        .await
        .expect("environmentd is still up");
}

/// Runs `drop_stmt` while an `EXPLAIN TIMESTAMP FOR SELECT * FROM t` on a session prepared by
/// `explainer_setup` sits between its timestamp determination and the coordinator's lookup of the
/// frontiers it reads, and returns the error the EXPLAIN fails with. Panics if environmentd does
/// not survive.
///
/// The EXPLAIN parks at the `explain_timestamp_before_dispatch` failpoint. The failpoint is
/// process-global, so callers rely on running in their own process, as nextest runs them.
#[allow(clippy::disallowed_methods)]
async fn explain_timestamp_after_concurrent_drop(
    setup: &[&str],
    explainer_setup: &[&str],
    drop_stmt: &str,
) -> DbError {
    let server = test_util::TestHarness::default().start().await;
    let ddl_client = server.connect().await.unwrap();
    for stmt in setup {
        ddl_client.batch_execute(stmt).await.unwrap();
    }
    let explainer = server.connect().await.unwrap();
    for stmt in explainer_setup {
        explainer.batch_execute(stmt).await.unwrap();
    }

    // Arm only once setup is done, so it's the EXPLAIN below that parks.
    let parked = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    fail::cfg_callback("explain_timestamp_before_dispatch", {
        let parked = Arc::clone(&parked);
        let resume = Arc::clone(&resume);
        move || {
            // This runs on a worker of the runtime that also has to run `drop_stmt`.
            // `block_in_place` hands this worker's queue to another thread before parking.
            tokio::task::block_in_place(|| {
                parked.wait();
                resume.wait();
            });
        }
    })
    .unwrap();

    let explain = task::spawn(|| "explainer", async move {
        explainer
            .query("EXPLAIN TIMESTAMP FOR SELECT * FROM t", &[])
            .await
    });
    task::spawn_blocking(|| "wait_parked", move || parked.wait()).await;

    ddl_client.batch_execute(drop_stmt).await.unwrap();

    // Disarm before handing the EXPLAIN back, so that no later statement parks.
    fail::remove("explain_timestamp_before_dispatch");
    task::spawn_blocking(|| "resume", move || resume.wait()).await;

    let err = explain
        .await
        .expect_err("EXPLAIN TIMESTAMP must fail on the dropped dependency")
        .unwrap_db_error();
    ddl_client
        .batch_execute("SELECT 1")
        .await
        .expect("environmentd is still up");
    err
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
#[cfg_attr(miri, ignore)] // too slow
async fn test_explain_timestamp_after_concurrent_index_drop() {
    let err = explain_timestamp_after_concurrent_drop(
        &["CREATE TABLE t (a int)", "CREATE DEFAULT INDEX t_idx ON t"],
        &[],
        "DROP INDEX t_idx",
    )
    .await;
    assert_contains!(err.message(), "was dropped");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
#[cfg_attr(miri, ignore)] // too slow
async fn test_explain_timestamp_after_concurrent_cluster_drop() {
    let err = explain_timestamp_after_concurrent_drop(
        &[
            "CREATE CLUSTER c REPLICAS (r1 (size 'scale=1,workers=1'))",
            "CREATE TABLE t (a int)",
            "CREATE DEFAULT INDEX IN CLUSTER c ON t",
        ],
        &["SET cluster = c"],
        "DROP CLUSTER c CASCADE",
    )
    .await;
    let message = err.message();
    assert!(
        message.starts_with("cluster '") && message.ends_with("' was dropped"),
        "expected the dropped cluster in the error, got: {message}"
    );
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_read_then_write_serializability() {
    let server = test_util::TestHarness::default().start_blocking();

    // Create table with initial value
    {
        let mut client = server.connect(postgres::NoTls).unwrap();
        client.batch_execute("CREATE TABLE t(f bigint)").unwrap();
        client.batch_execute("INSERT INTO t VALUES (1)").unwrap();
    }

    let num_threads = 3;
    let num_loops = 3;

    // Start threads to run `INSERT INTO t SELECT * FROM t`. Each statement should double the
    // number of rows in the table if they're serializable.
    let mut clients = Vec::new();
    for _ in 0..num_threads {
        clients.push(server.connect(postgres::NoTls).unwrap());
    }

    let handles: Vec<_> = clients
        .into_iter()
        .map(|mut client| {
            std::thread::spawn(move || {
                for _ in 0..num_loops {
                    client
                        .batch_execute("INSERT INTO t SELECT * FROM t")
                        .unwrap();
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }

    {
        let mut client = server.connect(postgres::NoTls).unwrap();
        let count = client
            .query_one("SELECT count(*) FROM t", &[])
            .unwrap()
            .get::<_, i64>(0);
        assert_eq!(
            u128::try_from(count).unwrap(),
            2u128.pow(num_loops * num_threads)
        );
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[allow(clippy::disallowed_methods)]
async fn test_timeline_hold_coalescing_fresh_reads_and_restart() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let data_dir = tempfile::tempdir().unwrap();
        let now = Arc::new(Mutex::new(0));
        let now_fn = {
            let now = Arc::clone(&now);
            NowFn::from(move || *now.lock().unwrap())
        };
        let harness = test_util::TestHarness::default()
            .with_now(now_fn)
            .with_system_parameter_default("enable_logical_compaction_window".into(), "true".into())
            .with_system_parameter_default("enable_unlimited_retain_history".into(), "true".into())
            .data_directory(data_dir.path());

        for generation in 1_i64..=2 {
            let server = harness.clone().start().await;
            let writer = server.connect().await.unwrap();
            let reader = server.connect().await.unwrap();
            if generation == 1 {
                writer
                    .batch_execute("CREATE TABLE t (a int) WITH (RETAIN HISTORY FOR '1ms')")
                    .await
                    .unwrap();
            }
            for value in 1_i32..=3 {
                test_util::insert_with_deterministic_timestamps(
                    "t",
                    "(1)",
                    &server,
                    Arc::clone(&now),
                )
                .await
                .unwrap();
                let count = reader
                    .query_one("SELECT count(*) FROM t", &[])
                    .await
                    .unwrap()
                    .get::<_, i64>(0);
                assert_eq!(count, (generation - 1) * 3 + i64::from(value));
            }

            let skipped = server
                .metrics_registry
                .gather()
                .iter()
                .filter(|family| family.name() == "mz_timeline_read_hold_downgrade_seconds")
                .flat_map(|family| family.get_metric())
                .filter(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .any(|label| label.name() == "outcome" && label.value() == "skipped")
                })
                .map(|metric| metric.get_histogram().get_sample_count())
                .sum::<u64>();
            assert!(
                skipped > 0,
                "controlled-clock writes must exercise skipped maintenance"
            );

            writer
                .batch_execute("CREATE TABLE fresh (a int) WITH (RETAIN HISTORY FOR '1ms')")
                .await
                .unwrap();
            test_util::insert_with_deterministic_timestamps(
                "fresh",
                "(1)",
                &server,
                Arc::clone(&now),
            )
            .await
            .unwrap();
            writer
                .batch_execute("CREATE VIEW v AS SELECT t.a FROM t JOIN fresh ON fresh.a = 1")
                .await
                .unwrap();
            let count = reader
                .query_one("SELECT count(*) FROM v", &[])
                .await
                .unwrap()
                .get::<_, i64>(0);
            assert_eq!(count, generation * 3);
            writer
                .batch_execute("CREATE INDEX v_idx ON v (a)")
                .await
                .unwrap();
            let count = reader
                .query_one("SELECT count(*) FROM v", &[])
                .await
                .unwrap()
                .get::<_, i64>(0);
            assert_eq!(count, generation * 3);
            for statement in ["DROP INDEX v_idx", "DROP VIEW v", "DROP TABLE fresh"] {
                writer.batch_execute(statement).await.unwrap();
            }
        }
    })
    .await
    .expect("fresh reads or recovery stalled during coalesced maintenance");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[allow(clippy::disallowed_methods)]
async fn test_timestamp_recovery() {
    let now = Arc::new(Mutex::new(1));
    let now_fn = {
        let timestamp = Arc::clone(&now);
        NowFn::from(move || *timestamp.lock().unwrap())
    };
    let data_dir = tempfile::tempdir().unwrap();
    let harness = test_util::TestHarness::default()
        .with_now(now_fn)
        .data_directory(data_dir.path());

    // Start a server and get the current global timestamp
    let global_timestamp = {
        let server = harness.clone().start().await;
        let client = server.connect().await.unwrap();

        client
            .batch_execute("CREATE TABLE t1 (i1 INT)")
            .await
            .unwrap();
        test_util::get_explain_timestamp("t1", &client).await
    };

    // Rollback the current time and ensure that a value larger than the old global timestamp is
    // recovered
    {
        *now.lock().expect("lock poisoned") = 0;
        let server = harness.clone().start().await;
        let client = server.connect().await.unwrap();
        let recovered_timestamp = test_util::get_explain_timestamp("t1", &client).await;
        assert!(recovered_timestamp > global_timestamp);
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
async fn test_linearizability() {
    // TODO(jkosh44) This doesn't actually test linearizability across sessions which would be nice.
    test_session_linearizability("strict serializable").await;
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
async fn test_strong_session_serializability() {
    test_session_linearizability("strong session serializable").await;
}

#[allow(clippy::disallowed_methods)]
async fn test_session_linearizability(isolation_level: &str) {
    // Set the timestamp to zero for deterministic initial timestamps.
    let now = Arc::new(Mutex::new(0));
    let now_fn = {
        let now = Arc::clone(&now);
        NowFn::from(move || *now.lock().unwrap())
    };
    let server = test_util::TestHarness::default()
        .with_now(now_fn)
        .unsafe_mode()
        .start()
        .await;
    server
        .enable_feature_flags(&["enable_session_timelines"])
        .await;
    let mz_client = server.connect().await.unwrap();

    let pg_table_name = &format!("v_lin_{}", isolation_level.replace(' ', "_"));
    let pg_source_name = &format!("source_lin_{}", isolation_level.replace(' ', "_"));
    let (pg_client, cleanup_fn) = test_util::create_postgres_source_with_table(
        &server,
        &mz_client,
        pg_table_name,
        "(a INT)",
        pg_source_name,
    )
    .await;
    // Insert value into postgres table.
    let _ = pg_client
        .execute(&format!("INSERT INTO {pg_table_name} VALUES (42);"), &[])
        .await
        .unwrap();

    test_util::wait_for_pg_table_population(&mz_client, pg_table_name, 1).await;

    // The user table's write frontier will be close to zero because we use a
    // deterministic now function in this test. It may be slightly higher than
    // zero because bootstrapping and background tasks push the global timestamp
    // forward.
    //
    // The source's write frontier will be close to the system time because it
    // uses the system clock to close timestamps.
    //
    // Therefore queries that only involve the Postgres table (from the source)
    // will normally happen at a higher timestamp than queries that involve the
    // Materialze user table. However, we prevent this when in strict
    // serializable mode.

    mz_client
        .batch_execute("SET transaction_isolation = serializable")
        .await
        .unwrap();

    // Wait until the Coordinator has learned about at least one upper
    // advancement in the source, which results in picking a higher timestamp
    // for queries.
    let mut source_ts;
    loop {
        source_ts = test_util::get_explain_timestamp(pg_table_name, &mz_client).await;
        if source_ts > 0 {
            break;
        }
    }

    // Create user table in Materialize.
    mz_client
        .batch_execute("DROP TABLE IF EXISTS t;")
        .await
        .unwrap();
    mz_client
        .batch_execute("CREATE TABLE t (a INT);")
        .await
        .unwrap();
    let join_ts =
        test_util::get_explain_timestamp(&format!("{pg_table_name}, t"), &mz_client).await;

    // In serializable transaction isolation, read timestamps can go backwards.
    assert!(join_ts < source_ts, "{join_ts} < {source_ts}");

    mz_client
        .batch_execute(&format!("SET transaction_isolation = '{isolation_level}'"))
        .await
        .unwrap();

    let source_ts = test_util::get_explain_timestamp(pg_table_name, &mz_client).await;
    let join_ts =
        test_util::get_explain_timestamp(&format!("{pg_table_name}, t"), &mz_client).await;

    // Since the query on the join was done after the query on the view, it should have a higher or
    // equal timestamp in strict serializable mode.
    assert!(join_ts >= source_ts);

    mz_client
        .batch_execute("SET transaction_isolation = serializable")
        .await
        .unwrap();

    let source_ts = test_util::get_explain_timestamp(pg_table_name, &mz_client).await;
    let join_ts =
        test_util::get_explain_timestamp(&format!("{pg_table_name}, t"), &mz_client).await;

    // If we go back to serializable, then timestamps can revert again.
    assert!(join_ts < source_ts);

    cleanup_fn(&mz_client, &pg_client).await;
}

#[mz_ore::test]
fn test_internal_users() {
    let server = test_util::TestHarness::default().start_blocking();

    assert!(
        server
            .pg_config()
            .user(&SYSTEM_USER.name)
            .connect(postgres::NoTls)
            .is_err()
    );
    assert!(
        server
            .pg_config_internal()
            .user(&SYSTEM_USER.name)
            .connect(postgres::NoTls)
            .is_ok()
    );
    assert!(
        server
            .pg_config_internal()
            .user(&SUPPORT_USER.name)
            .connect(postgres::NoTls)
            .is_ok()
    );
    assert!(
        server
            .pg_config_internal()
            .user("mz_something_else")
            .connect(postgres::NoTls)
            .is_err()
    );
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_internal_users_cluster() {
    let server = test_util::TestHarness::default().start_blocking();

    for (user, expected_cluster) in INTERNAL_USER_NAME_TO_DEFAULT_CLUSTER.iter() {
        let mut internal_client = server
            .pg_config_internal()
            .user(user)
            .connect(postgres::NoTls)
            .unwrap();

        let cluster = internal_client
            .query_one("SHOW CLUSTER", &[])
            .unwrap()
            .get::<_, String>(0);
        assert_eq!(expected_cluster, &cluster);
    }
}

// Tests that you can have simultaneous connections on the internal and external ports without
// crashing
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_internal_ports() {
    let server = test_util::TestHarness::default().start_blocking();

    {
        let mut external_client = server.connect(postgres::NoTls).unwrap();
        let mut internal_client = server
            .pg_config_internal()
            .user(&SYSTEM_USER.name)
            .connect(postgres::NoTls)
            .unwrap();

        assert_eq!(
            1,
            external_client
                .query_one("SELECT 1;", &[])
                .unwrap()
                .get::<_, i32>(0)
        );
        assert_eq!(
            1,
            internal_client
                .query_one("SELECT 1;", &[])
                .unwrap()
                .get::<_, i32>(0)
        );
    }

    {
        let mut external_client = server.connect(postgres::NoTls).unwrap();
        let mut internal_client = server
            .pg_config_internal()
            .user(&SYSTEM_USER.name)
            .connect(postgres::NoTls)
            .unwrap();

        assert_eq!(
            1,
            external_client
                .query_one("SELECT 1;", &[])
                .unwrap()
                .get::<_, i32>(0)
        );
        assert_eq!(
            1,
            internal_client
                .query_one("SELECT 1;", &[])
                .unwrap()
                .get::<_, i32>(0)
        );
    }
}

// Test that trying to alter an invalid system param returns an error.
// This really belongs in the resource-limits.td testdrive, but testdrive
// doesn't allow you to specify a connection and expect a failure which is
// needed for this test.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_alter_system_invalid_param() {
    let server = test_util::TestHarness::default().start_blocking();

    let mut mz_client = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();

    mz_client
        .batch_execute("ALTER SYSTEM SET max_tables TO 2")
        .unwrap();
    let res = mz_client
        .batch_execute("ALTER SYSTEM SET invalid_param TO 42")
        .unwrap_err();
    assert!(
        res.to_string_with_causes()
            .contains("unrecognized configuration parameter \"invalid_param\"")
    );
    let res = mz_client
        .batch_execute("ALTER SYSTEM RESET invalid_param")
        .unwrap_err();
    assert!(
        res.to_string_with_causes()
            .contains("unrecognized configuration parameter \"invalid_param\"")
    );
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_concurrent_writes() {
    let server = test_util::TestHarness::default().start_blocking();

    let num_tables = 10;

    {
        let mut client = server.connect(postgres::NoTls).unwrap();
        for i in 0..num_tables {
            client
                .batch_execute(&format!("CREATE TABLE t_{i} (a INT, b text, c text)"))
                .unwrap();
        }
    }

    let num_threads = 3;
    let num_loops = 10;

    let mut clients = Vec::new();
    for _ in 0..num_threads {
        clients.push(server.connect(postgres::NoTls).unwrap());
    }

    let handles: Vec<_> = clients
        .into_iter()
        .map(|mut client| {
            std::thread::spawn(move || {
                for j in 0..num_loops {
                    for i in 0..num_tables {
                        let string_a = "A";
                        let string_b = "B";
                        client
                            .batch_execute(&format!(
                                "INSERT INTO t_{i} VALUES ({j}, '{string_a}', '{string_b}')"
                            ))
                            .unwrap();
                    }
                }
            })
        })
        .collect();

    for handle in handles {
        handle.join().unwrap();
    }

    let mut client = server.connect(postgres::NoTls).unwrap();

    for i in 0..num_tables {
        let count = client
            .query_one(&format!("SELECT count(*) FROM t_{i}"), &[])
            .unwrap()
            .get::<_, i64>(0);
        assert_eq!(num_loops * num_threads, count);
    }
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_load_generator() {
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();
    server.enable_feature_flags(&[
        "enable_create_table_from_source",
        "enable_load_generator_counter",
    ]);
    let mut client = server.connect(postgres::NoTls).unwrap();

    client
        .batch_execute("CREATE SOURCE counter FROM LOAD GENERATOR COUNTER (TICK INTERVAL '1ms')")
        .unwrap();

    client
        .batch_execute("CREATE TABLE counter_tbl FROM SOURCE counter")
        .unwrap();

    let row = client
        .query_one("SELECT count(*), mz_now()::text FROM counter_tbl", &[])
        .unwrap();
    let initial_count: i64 = row.get(0);
    let timestamp_millis: String = row.get(1);
    let timestamp_millis: i64 = timestamp_millis.parse().unwrap();
    const WAIT: i64 = 100;
    let next = timestamp_millis + WAIT;
    let expect = initial_count + WAIT;
    Retry::default()
        .retry(|_| {
            let row = client
                .query_one(
                    &format!("SELECT count(*) FROM counter_tbl AS OF AT LEAST {next}"),
                    &[],
                )
                .unwrap();
            let count: i64 = row.get(0);
            if count < expect {
                Err(format!("expected {expect}, got {count}"))
            } else {
                Ok(())
            }
        })
        .unwrap();
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_support_user_permissions() {
    let server = test_util::TestHarness::default().start_blocking();

    let mut external_client = server.connect(postgres::NoTls).unwrap();
    let mut internal_client = server
        .pg_config_internal()
        .user(&SUPPORT_USER.name)
        .connect(postgres::NoTls)
        .unwrap();

    external_client
        .batch_execute("CREATE TABLE materialize.public.t1 (a INT)")
        .unwrap();

    internal_client
        .batch_execute("SET CLUSTER TO 'mz_catalog_server'")
        .unwrap();

    assert_err!(internal_client.query("SELECT * FROM materialize.public.t1", &[]));
    assert_err!(internal_client.batch_execute("INSERT INTO materialize.public.t1 VALUES (1)"));
    assert_err!(internal_client.batch_execute("CREATE TABLE t2 (a INT)"));

    assert_ok!(internal_client.query("SELECT * FROM mz_internal.mz_comments", &[]));
    assert_ok!(internal_client.query("SELECT * FROM mz_catalog.mz_tables", &[]));
    assert_ok!(internal_client.query("SELECT * FROM pg_catalog.pg_namespace", &[]));

    internal_client
        .batch_execute("SET CLUSTER TO 'mz_system'")
        .unwrap();
    assert_ok!(internal_client.query("SELECT * FROM mz_internal.mz_comments", &[]));
    assert_ok!(internal_client.query("SELECT * FROM mz_catalog.mz_tables", &[]));
    assert_ok!(internal_client.query("SELECT * FROM pg_catalog.pg_namespace", &[]));

    internal_client
        .batch_execute("SET CLUSTER TO 'default'")
        .unwrap();
    assert_err!(internal_client.query("SELECT * FROM t1", &[]));
    assert_ok!(internal_client.query("SELECT * FROM mz_internal.mz_comments", &[]));
    assert_ok!(internal_client.query("SELECT * FROM mz_catalog.mz_tables", &[]));
    assert_ok!(internal_client.query("SELECT * FROM pg_catalog.pg_namespace", &[]));
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_idle_in_transaction_session_timeout() {
    #[track_caller]
    fn assert_db_error(error: tokio_postgres::Error, message: &str) {
        match error.as_db_error() {
            Some(e) => assert_eq!(e.message(), message),
            None => panic!("unexpected error: {error:?}"),
        }
    }

    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();
    server.enable_feature_flags(&["unsafe_enable_unsafe_functions"]);

    let mut client = server.connect(postgres::NoTls).unwrap();
    client
        .batch_execute("SET idle_in_transaction_session_timeout TO '50ms'")
        .unwrap();
    client.batch_execute("BEGIN").unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert_db_error(
        client.query("SELECT 1", &[]).unwrap_err(),
        "terminating connection due to idle-in-transaction timeout",
    );

    // session should be timed out even if transaction has failed.
    let mut client = server.connect(postgres::NoTls).unwrap();
    client
        .batch_execute("SET idle_in_transaction_session_timeout TO '50ms'")
        .unwrap();
    client.batch_execute("BEGIN").unwrap();
    assert_db_error(
        client.batch_execute("SELECT 1/0").unwrap_err(),
        "division by zero",
    );
    std::thread::sleep(Duration::from_millis(100));
    assert_db_error(
        client.query("SELECT 1", &[]).unwrap_err(),
        "terminating connection due to idle-in-transaction timeout",
    );

    // session should not be timed out if it's not idle.
    let mut client = server.connect(postgres::NoTls).unwrap();
    client
        .batch_execute("SET idle_in_transaction_session_timeout TO '50ms'")
        .unwrap();
    client.batch_execute("BEGIN").unwrap();
    client.query("SELECT mz_unsafe.mz_sleep(1)", &[]).unwrap();
    client.query("SELECT 1", &[]).unwrap();
    client.batch_execute("COMMIT").unwrap();

    // 0 timeout indicates no timeout.
    let mut client = server.connect(postgres::NoTls).unwrap();
    client
        .batch_execute("SET idle_in_transaction_session_timeout TO 0")
        .unwrap();
    client.batch_execute("BEGIN").unwrap();
    std::thread::sleep(Duration::from_millis(5));
    client.query("SELECT 1", &[]).unwrap();
    client.batch_execute("COMMIT").unwrap();
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_peek_on_dropped_cluster() {
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    let mut read_client = server.connect(postgres::NoTls).unwrap();
    read_client.batch_execute("CREATE TABLE t ()").unwrap();

    let handle = thread::spawn(move || {
        // Run query asynchronously that will hang forever.
        let res = read_client.query_one("SELECT * FROM t AS OF 18446744073709551615", &[]);
        assert_err!(res, "cancelled query should return error");
        let err = res.unwrap_err().unwrap_db_error();
        //TODO(jkosh44) This isn't actually an internal error but we often incorrectly give back internal errors.
        assert_eq!(
            err.code(),
            &SqlState::INTERNAL_ERROR,
            "error code should match INTERNAL_ERROR"
        );
        assert!(
            err.message()
                .contains("query could not complete because cluster \"quickstart\" was dropped"),
            "error message should contain 'query could not complete because cluster \"quickstart\" was dropped'"
        );
    });

    // Wait for asynchronous query to start.
    let mut client = server.connect(postgres::NoTls).unwrap();
    Retry::default()
        .max_duration(Duration::from_secs(10))
        .retry(|_| {
            let count: i64 = client
                .query_one("SELECT COUNT(*) FROM mz_introspection.mz_active_peeks", &[])
                .unwrap()
                .get(0);
            if count == 1 {
                Ok(())
            } else {
                Err(format!("query should return 1 rows, instead saw {count}"))
            }
        })
        .unwrap();

    // Drop cluster that query is running on, and table that query is selecting from.
    let mut drop_client = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();
    drop_client
        .batch_execute("DROP CLUSTER quickstart;")
        .unwrap();
    drop_client.batch_execute("DROP TABLE t;").unwrap();
    handle.join().unwrap();
}

#[mz_ore::test]
fn test_parse_error_codes() {
    // Parse/cast and overflow failures should report data-exception (class 22)
    // SQLSTATEs rather than the catch-all XX000 (INTERNAL_ERROR). Regression
    // test for the fix tracked in SQL-326.
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    let cases: &[(&str, &SqlState)] = &[
        // Out-of-range datetime value -> datetime_field_overflow (22008).
        (
            "SELECT '14714-12-31 18:01:00+00 BC'::date",
            &SqlState::DATETIME_FIELD_OVERFLOW,
        ),
        // Malformed datetime string -> invalid_datetime_format (22007).
        (
            "SELECT 'not a date'::date",
            &SqlState::INVALID_DATETIME_FORMAT,
        ),
        // Out-of-range float value -> numeric_value_out_of_range (22003).
        (
            "SELECT '1e400'::float8",
            &SqlState::NUMERIC_VALUE_OUT_OF_RANGE,
        ),
        // Malformed integer string -> invalid_text_representation (22P02).
        (
            "SELECT 'abc'::integer",
            &SqlState::INVALID_TEXT_REPRESENTATION,
        ),
        // Division by zero -> division_by_zero (22012). Previously XX000.
        ("SELECT 1 / 0", &SqlState::DIVISION_BY_ZERO),
        // Square root of a negative -> invalid_argument_for_power_function
        // (2201F). Previously XX000.
        (
            "SELECT sqrt(-1.0)",
            &SqlState::INVALID_ARGUMENT_FOR_POWER_FUNCTION,
        ),
        // More than one row from a scalar subquery -> cardinality_violation
        // (21000). Previously XX000.
        (
            "SELECT (SELECT generate_series(1, 2))",
            &SqlState::CARDINALITY_VIOLATION,
        ),
    ];

    for (query, expected) in cases {
        let err = client.query_one(*query, &[]).unwrap_err().unwrap_db_error();
        assert_eq!(
            err.code(),
            *expected,
            "unexpected SQLSTATE {} for query `{query}`: {}",
            err.code().code(),
            err.message(),
        );
    }
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_dataflow_error_codes() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    client
        .batch_execute("CREATE TABLE t (a int4, b int4)")
        .unwrap();
    client.batch_execute("INSERT INTO t VALUES (1, 0)").unwrap();

    let cases: &[(&str, &SqlState)] = &[
        ("SELECT a / b FROM t", &SqlState::DIVISION_BY_ZERO),
        (
            "SELECT 2147483647 + a FROM t",
            &SqlState::NUMERIC_VALUE_OUT_OF_RANGE,
        ),
    ];

    for (query, expected) in cases {
        let err = client.query_one(*query, &[]).unwrap_err().unwrap_db_error();
        assert_eq!(
            err.code(),
            *expected,
            "unexpected SQLSTATE {} for query `{query}`: {}",
            err.code().code(),
            err.message(),
        );
    }

    client
        .batch_execute("CREATE MATERIALIZED VIEW mv AS SELECT a / b AS x FROM t;")
        .unwrap();
    let err = client
        .query_one("SELECT * FROM mv", &[])
        .unwrap_err()
        .unwrap_db_error();
    assert_eq!(
        err.code(),
        &SqlState::DIVISION_BY_ZERO,
        "unexpected SQLSTATE {} reading from materialized view: {}",
        err.code().code(),
        err.message(),
    );
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_query_policy_warn_notice() {
    let server = test_util::TestHarness::default()
        .with_system_parameter_default("enable_query_policies".to_string(), "true".to_string())
        .with_system_parameter_default(
            "enable_query_policy_enforcement".to_string(),
            "true".to_string(),
        )
        .start_blocking();

    let mut admin = server.pg_config().connect(postgres::NoTls).unwrap();
    for stmt in [
        "CREATE TABLE t (a INT, b INT)",
        "INSERT INTO t VALUES (1, 10), (1, 30), (2, 20)",
        "CREATE DEFAULT INDEX ON t",
        "CREATE QUERY POLICY no_dataflows (MODE = 'warn', RULES (
             fast_only (action = 'reject', metric = 'query_plan_includes',
                        value = 'temporary_dataflow')
         ))",
        "ALTER CLUSTER quickstart SET (QUERY POLICY = no_dataflows)",
    ] {
        admin.batch_execute(stmt).unwrap();
    }

    let (tx, mut rx) = futures::channel::mpsc::unbounded();
    let mut client = server
        .pg_config()
        .notice_callback(move |notice| tx.unbounded_send(notice).unwrap())
        .connect(postgres::NoTls)
        .unwrap();

    let row = client.query_one("SELECT sum(b) FROM t", &[]).unwrap();
    assert_eq!(row.get::<_, i64>(0), 60);

    let notice = rx.try_recv().expect("missing query policy warning");
    assert_eq!(notice.severity(), "NOTICE");
    assert_eq!(notice.code(), &SqlState::SUCCESSFUL_COMPLETION);
    assert_eq!(
        notice.message(),
        "query would be rejected under query policy \"no_dataflows\" (rule \"fast_only\"): \
         this query would build a temporary dataflow"
    );
    assert_eq!(
        notice.detail(),
        Some(
            "Query policy \"no_dataflows\" rule \"fast_only\" applies to this query on cluster \
             \"quickstart\". Policy mode is 'warn', so this rule does not reject the query."
        )
    );
    assert_eq!(
        notice.hint(),
        Some(
            "Run EXPLAIN to inspect the query plan. Create an index that serves the query on this \
             cluster, or use a cluster whose query policy permits this plan."
        )
    );
    assert!(
        rx.try_recv().is_err(),
        "a matching rule must warn only once"
    );

    let row = client.query_one("SELECT 42", &[]).unwrap();
    assert_eq!(row.get::<_, i32>(0), 42);
    assert!(rx.try_recv().is_err(), "a nonmatching query must not warn");
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_emit_timestamp_notice() {
    let server = test_util::TestHarness::default().start_blocking();

    let (tx, mut rx) = futures::channel::mpsc::unbounded();

    let mut client = server
        .pg_config()
        .notice_callback(move |notice| {
            tx.unbounded_send(notice).unwrap();
        })
        .connect(postgres::NoTls)
        .unwrap();

    client.batch_execute("CREATE TABLE t (i INT)").unwrap();
    client
        .batch_execute("SET emit_timestamp_notice = true")
        .unwrap();
    client.batch_execute("SELECT * FROM t").unwrap();

    let timestamp_re = Regex::new("query timestamp: *([0-9]+)").unwrap();

    // Wait until there's a query timestamp notice.
    let first_timestamp = Retry::default()
        .retry(|_| {
            loop {
                match rx.try_recv() {
                    Ok(msg) => {
                        if let Some(caps) = timestamp_re.captures(msg.detail().unwrap_or_default())
                        {
                            let ts: u64 = caps.get(1).unwrap().as_str().parse().unwrap();
                            return Ok(mz_repr::Timestamp::from(ts));
                        }
                    }
                    Err(futures::channel::mpsc::TryRecvError::Closed) => {
                        panic!("unexpected channel close")
                    }
                    Err(e) => return Err(e),
                }
            }
        })
        .unwrap();

    // Wait until the query timestamp notice goes up.
    Retry::default()
        .retry(|_| {
            client.batch_execute("SELECT * FROM t").unwrap();
            loop {
                match rx.try_recv() {
                    Ok(msg) => {
                        if let Some(caps) = timestamp_re.captures(msg.detail().unwrap_or_default())
                        {
                            let ts: u64 = caps.get(1).unwrap().as_str().parse().unwrap();
                            let ts = mz_repr::Timestamp::from(ts);
                            if ts > first_timestamp {
                                return Ok(());
                            }
                            return Err("not yet advanced");
                        }
                    }
                    Err(futures::channel::mpsc::TryRecvError::Closed) => {
                        panic!("unexpected channel close")
                    }
                    Err(_) => return Err("no messages available"),
                }
            }
        })
        .unwrap();
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_isolation_level_notice() {
    let server = test_util::TestHarness::default().start_blocking();

    let (tx, mut rx) = futures::channel::mpsc::unbounded();
    let mut client = server
        .pg_config()
        .notice_callback(move |notice| {
            tx.unbounded_send(notice).unwrap();
        })
        .connect(postgres::NoTls)
        .unwrap();

    client
        .batch_execute("SET TRANSACTION_ISOLATION TO 'READ UNCOMMITTED'")
        .unwrap();

    let notice_re = Regex::new(
        "transaction isolation level .* is unimplemented, the session will be upgraded to .*",
    )
    .unwrap();

    Retry::default()
        .max_duration(Duration::from_secs(10))
        .retry(|_| match rx.try_recv() {
            Ok(msg) => notice_re
                .captures(msg.message())
                .ok_or("wrong message")
                .map(|_| ()),
            Err(futures::channel::mpsc::TryRecvError::Closed) => panic!("unexpected channel close"),
            Err(_) => Err("no messages available"),
        })
        .unwrap();
}

#[test] // allow(test-attribute)
#[allow(clippy::disallowed_methods)]
fn test_emit_tracing_notice() {
    let server = test_util::TestHarness::default()
        .with_enable_tracing(true)
        // NB: Make sure to keep opentelemetry_filter as "info" to match the
        // configuration in staging (and that we hope to run in prod).
        .with_system_parameter_default("opentelemetry_filter".to_string(), "info".to_string())
        .with_system_parameter_default("log_filter".to_string(), "info".to_string())
        .start_blocking();

    let (tx, mut rx) = futures::channel::mpsc::unbounded();

    let mut client = server
        .pg_config()
        .notice_callback(move |notice| {
            tx.unbounded_send(notice).unwrap();
        })
        .connect(postgres::NoTls)
        .unwrap();

    client
        .execute("SET emit_trace_id_notice = true", &[])
        .unwrap();
    let _row = client.query_one("SELECT 1;", &[]).unwrap();

    let tracing_re = Regex::new("trace id: (.*)").unwrap();
    match rx.try_recv() {
        Ok(msg) => {
            // assert the NOTICE we recieved contained a trace_id
            let captures = tracing_re.captures(msg.message()).expect("no matches?");
            let trace_id = captures.get(1).expect("trace_id not captured?").as_str();

            assert!(trace_id.is_ascii());
            assert_eq!(trace_id.len(), 32);
        }
        x => panic!("failed to read message from channel, {:?}", x),
    }
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_subscribe_on_dropped_source() {
    fn test_subscribe_on_dropped_source_inner(
        server: &TestServerWithRuntime,
        tables: Vec<&'static str>,
        subscribe: &'static str,
        assertion: impl FnOnce(Result<(), tokio_postgres::error::Error>) + Send + 'static,
    ) {
        assert!(
            subscribe.to_lowercase().contains("subscribe"),
            "test only works with subscribe queries, query: {subscribe}"
        );

        let mut client = server.connect(postgres::NoTls).unwrap();
        for table in &tables {
            client
                .batch_execute(&format!("CREATE TABLE {table} (a INT);"))
                .unwrap();
            client
                .batch_execute(&format!("INSERT INTO {table} VALUES (1);"))
                .unwrap();
        }

        let mut query_client = server.pg_config().connect(postgres::NoTls).unwrap();
        let query_thread = std::thread::spawn(move || {
            let res = query_client.batch_execute(subscribe);
            assertion(res);
        });

        Retry::default()
            .max_duration(Duration::from_secs(10))
            .retry(|_| {
                let row = client
                    .query_one("SELECT count(*) FROM mz_internal.mz_subscriptions;", &[])
                    .unwrap();
                let count: i64 = row.get(0);
                if count < 1 {
                    Err("no active subscribe")
                } else {
                    Ok(())
                }
            })
            .unwrap();

        for table in &tables {
            client
                .batch_execute(&format!("DROP TABLE {table};"))
                .unwrap();
        }

        query_thread.join().unwrap();

        Retry::default()
            .max_duration(Duration::from_secs(100))
            .retry(|_| {
                let row = client
                    .query_one("SELECT count(*) FROM mz_internal.mz_subscriptions;", &[])
                    .unwrap();
                let count: i64 = row.get(0);
                if count > 0 {
                    Err("subscribe still active")
                } else {
                    Ok(())
                }
            })
            .unwrap();
    }

    fn assert_subscribe_error(res: Result<(), tokio_postgres::error::Error>) {
        assert_err!(res);
        let err = res.unwrap_db_error();
        assert_eq!(
            err.code(),
            &SqlState::UNDEFINED_OBJECT,
            "subscribe on a dropped dependency should report 42704, got {:?}: {}",
            err.code(),
            err.message()
        );
        assert!(
            err.message().contains("relation") && err.message().contains("was dropped"),
            "unexpected error message: {}",
            err.message()
        );
    }

    let server = test_util::TestHarness::default().start_blocking();

    test_subscribe_on_dropped_source_inner(
        &server,
        vec!["t"],
        "SUBSCRIBE t",
        assert_subscribe_error,
    );
    test_subscribe_on_dropped_source_inner(
        &server,
        vec!["t1", "t2"],
        "SUBSCRIBE (SELECT * FROM t1, t2)",
        assert_subscribe_error,
    );
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_dont_drop_sinks_twice() {
    let server = test_util::TestHarness::default().start_blocking();

    let mut client_a = server.pg_config().connect(postgres::NoTls).unwrap();

    client_a.batch_execute("CREATE TABLE t1 (a INT)").unwrap();
    client_a.batch_execute("CREATE TABLE t2 (a INT)").unwrap();
    let client_a_token = client_a.cancel_token();

    let mut out = client_a
        .copy_out("COPY (SUBSCRIBE (SELECT * FROM t1,t2)) TO STDOUT")
        .unwrap();

    // Drop the tables that the subscribe depend on in a second session.
    let mut client_b = server.connect(postgres::NoTls).unwrap();

    // By inserting 10_000 rows into t1 and t2, it's very likely that the response from
    // compute indicating whether or not we successfully dropped the sink, will get
    // queued behind the responses for the row insertions, which should trigger the race
    // condition we're trying to exercise here.
    client_b
        .batch_execute("INSERT INTO t1 SELECT generate_series(0, 10000)")
        .unwrap();
    client_b
        .batch_execute("INSERT INTO t2 SELECT generate_series(0, 10000)")
        .unwrap();
    client_b.batch_execute("DROP TABLE t1").unwrap();
    client_b.batch_execute("DROP TABLE t2").unwrap();

    client_a_token
        .cancel_query(postgres::NoTls)
        .expect("failed to cancel subscribe");
    let err = out.read_to_end(&mut vec![]).unwrap_err();
    assert!(err.to_string_with_causes().contains("was dropped"));

    drop(out);
    client_a.close().expect("failed to drop client");
}

// This can almost be tested with SLT using the simple directive, but
// we have no way to disconnect sessions using SLT.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_mz_sessions() {
    let server = test_util::TestHarness::default().start_blocking();

    let mut foo_client = server
        .pg_config()
        .user("foo")
        .connect(postgres::NoTls)
        .unwrap();

    // Active session appears in mz_sessions.
    assert_eq!(
        foo_client
            .query_one("SELECT count(*) FROM mz_internal.mz_sessions", &[])
            .unwrap()
            .get::<_, i64>(0),
        1,
    );
    let foo_session_row = foo_client
        .query_one(
            "SELECT connection_id::int8, role_id FROM mz_internal.mz_sessions",
            &[],
        )
        .unwrap();
    let foo_conn_id = foo_session_row.get::<_, i64>("connection_id");
    let foo_role_id = foo_session_row.get::<_, String>("role_id");
    assert_eq!(
        foo_client
            .query_one("SELECT name FROM mz_roles WHERE id = $1", &[&foo_role_id])
            .unwrap()
            .get::<_, String>(0),
        "foo",
    );

    // Concurrent session appears in mz_sessions and is removed from mz_sessions.
    {
        let mut bar_client = server
            .pg_config()
            .user("bar")
            .connect(postgres::NoTls)
            .unwrap();
        assert_eq!(
            bar_client
                .query_one("SELECT count(*) FROM mz_internal.mz_sessions", &[])
                .unwrap()
                .get::<_, i64>(0),
            2,
        );
        let bar_session_row = bar_client
            .query_one(
                &format!("SELECT role_id FROM mz_internal.mz_sessions WHERE connection_id <> {foo_conn_id}"),
                &[],
            )
            .unwrap();
        let bar_role_id = bar_session_row.get::<_, String>("role_id");
        assert_eq!(
            bar_client
                .query_one("SELECT name FROM mz_roles WHERE id = $1", &[&bar_role_id])
                .unwrap()
                .get::<_, String>(0),
            "bar",
        );
    }

    // Wait for the previous session to get cleaned up.
    std::thread::sleep(Duration::from_secs(3));

    assert_eq!(
        foo_client
            .query_one("SELECT count(*) FROM mz_internal.mz_sessions", &[])
            .unwrap()
            .get::<_, i64>(0),
        1,
    );
    assert_eq!(
        foo_client
            .query_one(
                "SELECT connection_id::int8 FROM mz_internal.mz_sessions",
                &[]
            )
            .unwrap()
            .get::<_, i64>("connection_id"),
        foo_conn_id,
    );

    // Concurrent session, with the same name as active session,
    // appears in mz_sessions and is removed from mz_sessions.
    {
        let mut other_foo_client = server
            .pg_config()
            .user("foo")
            .connect(postgres::NoTls)
            .unwrap();
        assert_eq!(
            other_foo_client
                .query_one("SELECT count(*) FROM mz_internal.mz_sessions", &[])
                .unwrap()
                .get::<_, i64>(0),
            2,
        );
        let other_foo_session_row = foo_client
            .query_one(
                &format!("SELECT connection_id::int8, role_id FROM mz_internal.mz_sessions WHERE connection_id <> {foo_conn_id}"),
                &[],
            )
            .unwrap();
        let other_foo_conn_id = other_foo_session_row.get::<_, i64>("connection_id");
        let other_foo_role_id = other_foo_session_row.get::<_, String>("role_id");
        assert_ne!(foo_conn_id, other_foo_conn_id);
        assert_eq!(foo_role_id, other_foo_role_id);
    }

    // Wait for the previous session to get cleaned up.
    std::thread::sleep(Duration::from_secs(3));

    assert_eq!(
        foo_client
            .query_one("SELECT count(*) FROM mz_internal.mz_sessions", &[])
            .unwrap()
            .get::<_, i64>(0),
        1,
    );
    assert_eq!(
        foo_client
            .query_one(
                "SELECT connection_id::int8 FROM mz_internal.mz_sessions",
                &[]
            )
            .unwrap()
            .get::<_, i64>("connection_id"),
        foo_conn_id,
    );
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_auto_run_on_introspection_feature_enabled() {
    // unsafe_mode enables the feature as a whole
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    let (tx, mut rx) = futures::channel::mpsc::unbounded();
    let mut client = server
        .pg_config()
        .notice_callback(move |notice| {
            tx.unbounded_send(notice).unwrap();
        })
        .connect(postgres::NoTls)
        .unwrap();

    let mut assert_catalog_server_notice = |expected| {
        match (rx.try_recv(), expected) {
            (Ok(notice), true) => {
                let msg = notice.message();
                let expected = "query was automatically run on the \"mz_catalog_server\" cluster";
                assert_eq!(msg, expected);
            }
            (Err(_), false) => (),
            (_, true) => panic!("Didn't get the expected notice!"),
            (res, false) => panic!("Got a notice, but it wasn't expected! {:?}", res),
        }
        // Drain the channel of any other notices
        while let Ok(_) = rx.try_recv() {}
    };

    // The notice we assert on only gets emitted at the DEBUG level
    client
        .execute("SET client_min_messages = debug", &[])
        .unwrap();

    // Simple queries with no dependencies should get run on the catalog server cluster
    let _row = client.query_one("SELECT 1;", &[]).unwrap();
    assert_catalog_server_notice(true);

    // Not "simple" queries with no dependencies shouldn't get run on the catalog server cluster
    let _row = client
        .query_one("SELECT generate_series(1, 1);", &[])
        .unwrap();
    assert_catalog_server_notice(false);

    // Queries that only depend on system tables, __should__ get run on the catalog server cluster
    let _row = client
        .query_one("SELECT * FROM mz_functions LIMIT 1", &[])
        .unwrap();
    assert_catalog_server_notice(true);

    let _row = client
        .query_one("SELECT * FROM pg_attribute LIMIT 1", &[])
        .unwrap();
    assert_catalog_server_notice(true);

    // Start our subscribe.
    client
        .batch_execute("BEGIN; DECLARE c CURSOR FOR SUBSCRIBE (SELECT * FROM mz_functions);")
        .unwrap();
    assert_catalog_server_notice(false);

    // Fetch all of the rows.
    client.batch_execute("FETCH ALL c").unwrap();
    assert_catalog_server_notice(true);

    // End the subscribe.
    client.batch_execute("COMMIT").unwrap();
    assert_catalog_server_notice(false);

    // ... even more complex queries that depend on multiple system tables
    let _rows = client
        .query("SELECT mz_types.name, mz_types.id FROM mz_types JOIN mz_base_types ON mz_types.id = mz_base_types.id", &[])
        .unwrap();
    assert_catalog_server_notice(true);

    client
        .execute(
            "CREATE VIEW user_made AS SELECT name FROM mz_functions;",
            &[],
        )
        .unwrap();
    assert_catalog_server_notice(false);

    // But querying user made objects should not result in queries being run on mz_catalog_server.
    let _row = client
        .query_one("SELECT * FROM user_made LIMIT 1", &[])
        .unwrap();
    assert_catalog_server_notice(false);
}

const INTROSPECTION_NOTICE: &str = "results from querying these objects depend on the current values of the `cluster` and `cluster_replica` session variables";

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_auto_run_on_introspection_feature_disabled() {
    // unsafe_mode enables the feature as a whole
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    let (tx, mut rx) = futures::channel::mpsc::unbounded();
    let mut client = server
        .pg_config()
        .notice_callback(move |notice| {
            tx.unbounded_send(notice).unwrap();
        })
        .connect(postgres::NoTls)
        .unwrap();

    let mut assert_notice = |expected: Option<&str>| {
        match (rx.try_recv(), expected) {
            (Ok(notice), Some(expected)) => {
                let msg = notice.message();
                assert!(msg.contains(expected));
            }
            (Err(_), None) => (),
            (_, Some(_)) => panic!("Didn't get the expected notice!"),
            (res, None) => panic!("Got a notice, but it wasn't expected! {:?}", res),
        }
        // Drain the channel of any other notices
        while let Ok(_) = rx.try_recv() {}
    };

    // The notice we assert on only gets emitted at the DEBUG level
    client
        .execute("SET client_min_messages = debug", &[])
        .unwrap();
    // Disable the feature, as a user would
    client
        .execute("SET auto_route_catalog_queries = false", &[])
        .unwrap();

    // Nothing should emit the notice

    let _row = client
        .query_one("SELECT * FROM mz_functions LIMIT 1", &[])
        .unwrap();
    assert_notice(None);

    let _row = client
        .query_one("SELECT * FROM pg_attribute LIMIT 1", &[])
        .unwrap();
    assert_notice(None);

    let _rows = client
        .query("SELECT * FROM mz_introspection.mz_active_peeks", &[])
        .unwrap();
    assert_notice(Some(INTROSPECTION_NOTICE));

    let _rows = client
        .query(
            "SELECT * FROM mz_introspection.mz_dataflow_operator_parents",
            &[],
        )
        .unwrap();
    assert_notice(Some(INTROSPECTION_NOTICE));

    client
        .batch_execute("BEGIN; DECLARE c CURSOR FOR SUBSCRIBE (SELECT * FROM mz_functions);")
        .unwrap();
    assert_notice(None);

    client.batch_execute("FETCH ALL c").unwrap();
    assert_notice(None);

    client.batch_execute("COMMIT").unwrap();
    assert_notice(None);
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_auto_run_on_introspection_per_replica_relations() {
    // unsafe_mode enables the feature as a whole
    let server = test_util::TestHarness::default()
        .unsafe_mode()
        .start_blocking();

    let (tx, mut rx) = futures::channel::mpsc::unbounded();
    let mut client = server
        .pg_config()
        .notice_callback(move |notice| {
            tx.unbounded_send(notice).unwrap();
        })
        .connect(postgres::NoTls)
        .unwrap();

    let mut assert_notice = |expected: Option<&str>| {
        match (rx.try_recv(), expected) {
            (Ok(notice), Some(expected)) => {
                let msg = notice.message();
                assert!(msg.contains(expected));
            }
            (Err(_), None) => (),
            (_, Some(_)) => panic!("Didn't get the expected notice!"),
            (res, None) => panic!("Got a notice, but it wasn't expected! {:?}", res),
        }
        // Drain the channel of any other notices
        while let Ok(_) = rx.try_recv() {}
    };

    // The notice we assert on only gets emitted at the DEBUG level
    client
        .execute("SET client_min_messages = debug", &[])
        .unwrap();

    // Disable the feature, as a user would
    client
        .execute("SET auto_route_catalog_queries = false", &[])
        .unwrap();

    // If a system object is a per-replica relation we do not want to automatically run
    // it on the mz_catalog_server cluster

    // `mz_active_peeks` is a per-replica relation
    let _rows = client
        .query("SELECT * FROM mz_introspection.mz_active_peeks", &[])
        .unwrap();
    assert_notice(Some(INTROSPECTION_NOTICE));

    // `mz_dataflow_operator_parents` is a VIEW that depends on per-replica relations
    let _rows = client
        .query(
            "SELECT * FROM mz_introspection.mz_dataflow_operator_parents",
            &[],
        )
        .unwrap();
    assert_notice(Some(INTROSPECTION_NOTICE));

    // Enable the feature
    client
        .execute("SET auto_route_catalog_queries = true", &[])
        .unwrap();

    // Even after enabling the feature we still shouldn't emit the auto-routing notice

    let _rows = client
        .query(
            "SELECT * FROM mz_introspection.mz_dataflow_operator_parents",
            &[],
        )
        .unwrap();
    assert_notice(Some(INTROSPECTION_NOTICE));

    let _rows = client
        .query("SELECT * FROM mz_introspection.mz_active_peeks", &[])
        .unwrap();
    assert_notice(Some(INTROSPECTION_NOTICE));
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_pg_cancel_backend() {
    mz_ore::test::init_logging();
    let server = test_util::TestHarness::default().start_blocking();

    let mut mz_client = server
        .pg_config_internal()
        .user(&SYSTEM_USER.name)
        .connect(postgres::NoTls)
        .unwrap();
    mz_client
        .batch_execute("ALTER SYSTEM SET enable_rbac_checks TO true")
        .unwrap();

    let mut client1 = server.connect(postgres::NoTls).unwrap();
    let mut client2 = server.connect(postgres::NoTls).unwrap();

    // Connect as another user who should not be able to cancel the query.
    let mut client_user = server
        .pg_config()
        .user("other")
        .connect(postgres::NoTls)
        .unwrap();

    client1.batch_execute("CREATE TABLE t (i INT)").unwrap();

    // Start a thread to perform the cancel while the SUBSCRIBE is running in this thread.
    let handle = thread::spawn(move || {
        // Wait for the subscription to start.
        let conn_id = Retry::default()
            .retry(|_| {
                let conn_id: String = client2
                    .query_one(
                        "SELECT s.connection_id::text FROM mz_internal.mz_subscriptions b JOIN mz_internal.mz_sessions s ON s.id = b.session_id",
                        &[],
                    )?
                    .get(0);
                Ok::<_, postgres::Error>(conn_id)
            })
            .unwrap();

        // The other user doesn't have permission to cancel.
        assert_contains!(
            client_user
                .query_one(&format!("SELECT pg_cancel_backend({conn_id})"), &[])
                .unwrap_err()
                .to_string_with_causes(),
            r#"must be a member of "materialize""#
        );

        let found_conn: bool = client2
            .query_one(&format!("SELECT pg_cancel_backend({conn_id})"), &[])
            .unwrap()
            .get(0);
        assert!(found_conn);
    });

    let err = client1.query("SUBSCRIBE t", &[]).unwrap_err();
    assert_contains!(
        err.to_string_with_causes(),
        "canceling statement due to user request"
    );

    handle.join().unwrap();

    assert_contains!(
        client1
            .query_one("SELECT * FROM (SELECT pg_cancel_backend(1))", &[])
            .unwrap_err()
            .to_string_with_causes(),
        "pg_cancel_backend in this position",
    );

    // Ensure cancelling oneself does anything besides panic. Currently it cancels itself.
    let conn_id: i32 = client1
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    assert_contains!(
        client1
            .query_one(&format!("SELECT pg_cancel_backend({conn_id})"), &[])
            .unwrap_err()
            .to_string_with_causes(),
        "canceling statement due to user request",
    );

    // Test that canceling with a parameter is accepted by the planner. 99999 is
    // an arbitrary connection ID that will not exist.
    let found_conn: bool = client1
        .query_one("SELECT pg_cancel_backend($1)", &[&99999_i32])
        .unwrap()
        .get(0);
    assert!(!found_conn);
    let found_conn: bool = client1
        .query_one("SELECT pg_cancel_backend($1::int4)", &[&99999_i32])
        .unwrap()
        .get(0);
    assert!(!found_conn);
    let found_conn: bool = client1
        .query_one("SELECT pg_cancel_backend($1 + 42)", &[&99999_i32])
        .unwrap()
        .get(0);
    assert!(!found_conn);

    // Cancelling in a transaction.
    client1.batch_execute("BEGIN").unwrap();
    assert_contains!(
        client1
            .query_one(&format!("SELECT pg_cancel_backend({conn_id})"), &[])
            .unwrap_err()
            .to_string_with_causes(),
        "canceling statement due to user request",
    );
    assert_contains!(
        client1
            .batch_execute("SELECT 1")
            .unwrap_err()
            .to_string_with_causes(),
        "current transaction is aborted"
    );
}

/// Regression test for SQL-295: `pg_cancel_backend(NULL)` used to panic while
/// planning the call (`Datum::unwrap_int32 called on Null`). Like in
/// PostgreSQL, a `NULL` argument must return `NULL` instead.
#[mz_ore::test]
fn test_pg_cancel_backend_null() {
    mz_ore::test::init_logging();
    let server = test_util::TestHarness::default().start_blocking();

    let mut client = server.connect(postgres::NoTls).unwrap();

    // A `NULL` argument returns `NULL`, matching PostgreSQL, rather than
    // panicking. Cover the literal `NULL`, an explicitly-typed `NULL`, a `NULL`
    // bound parameter, and an expression that evaluates to `NULL`.
    for query in [
        "SELECT pg_cancel_backend(NULL)",
        "SELECT pg_cancel_backend(NULL::int4)",
    ] {
        let found_conn: Option<bool> = client.query_one(query, &[]).unwrap().get(0);
        assert_eq!(found_conn, None, "query: {query}");
    }

    let found_conn: Option<bool> = client
        .query_one("SELECT pg_cancel_backend($1)", &[&None::<i32>])
        .unwrap()
        .get(0);
    assert_eq!(found_conn, None);

    let found_conn: Option<bool> = client
        .query_one("SELECT pg_cancel_backend($1 + 42)", &[&None::<i32>])
        .unwrap()
        .get(0);
    assert_eq!(found_conn, None);
}

// Test params in interesting places.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_params() {
    mz_ore::test::init_logging();
    let server = test_util::TestHarness::default().start_blocking();

    let mut client = server.connect(postgres::NoTls).unwrap();

    assert_eq!(
        client
            .query_one("SELECT $1", &[&"test"])
            .unwrap()
            .get::<_, String>(0),
        "test"
    );
    assert_eq!(
        client
            .query_one("SUBSCRIBE (SELECT $1 as c)", &[&"test"])
            .unwrap()
            .get::<_, String>("c"),
        "test"
    );

    client.batch_execute("BEGIN").unwrap();
    client
        .execute("DECLARE c CURSOR FOR SELECT $1", &[&"test"])
        .map_err_to_string_with_causes()
        .unwrap();
    assert_eq!(
        client
            .query_one("FETCH c", &[])
            .map_err_to_string_with_causes()
            .unwrap()
            .get::<_, String>(0),
        "test"
    );
    client.batch_execute("COMMIT").unwrap();

    client.batch_execute("BEGIN").unwrap();
    client
        .execute("DECLARE c CURSOR FOR SUBSCRIBE(SELECT $1 as c)", &[&"test"])
        .map_err_to_string_with_causes()
        .unwrap();
    assert_eq!(
        client
            .query_one("FETCH c", &[])
            .map_err_to_string_with_causes()
            .unwrap()
            .get::<_, String>("c"),
        "test"
    );
    client.batch_execute("COMMIT").unwrap();
}

// Test pg_cancel_backend after the authenticated role is dropped.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_pg_cancel_dropped_role() {
    let server = test_util::TestHarness::default().start_blocking();
    let dropped_role = "r1";

    let mut query_client = server.connect(postgres::NoTls).unwrap();

    // Create role.
    query_client
        .execute(&format!("CREATE ROLE {dropped_role}"), &[])
        .unwrap();

    // Start session using role.
    let mut dropped_client = server
        .pg_config()
        .user(dropped_role)
        .connect(postgres::NoTls)
        .unwrap();

    // Get the connection ID of the new session.
    let connection_id = dropped_client
        .query_one(
            &format!(
                "SELECT s.connection_id
         FROM mz_internal.mz_sessions s
         JOIN mz_roles r ON s.role_id = r.id
         WHERE r.name = '{dropped_role}'"
            ),
            &[],
        )
        .unwrap()
        .get::<_, UInt4>(0)
        .0;

    // Drop role.
    query_client
        .execute(&format!("DROP ROLE {dropped_role}"), &[])
        .unwrap();

    // Test that pg_cancel_backend doesn't panic. It's expected to fail with a privilege error. To
    // execute pg_cancel_backend you must be a member of the authenticated role of the connection.
    // Since the authenticated role doesn't exist, no one can be a member, and no one will have the
    // required privileges.
    let err = query_client
        .query_one(&format!("SELECT pg_cancel_backend({connection_id})"), &[])
        .unwrap_err();

    assert_eq!(err.code().unwrap(), &SqlState::INSUFFICIENT_PRIVILEGE);
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_peek_on_dropped_indexed_view() {
    let server = test_util::TestHarness::default().start_blocking();

    let mut ddl_client = server.connect(postgres::NoTls).unwrap();
    let mut peek_client = server.connect(postgres::NoTls).unwrap();

    ddl_client.batch_execute("CREATE TABLE t (a INT)").unwrap();
    ddl_client
        .batch_execute("CREATE VIEW v AS SELECT (a + 1) AS a FROM t")
        .unwrap();
    ddl_client.batch_execute("CREATE INDEX i ON v (a)").unwrap();

    // Asynchronously query an indexed view.
    let handle = thread::spawn(move || {
        peek_client.query(
            &format!("SELECT * FROM v AS OF {}", mz_repr::Timestamp::MAX),
            &[],
        )
    });

    let index_id: String = ddl_client
        .query_one("SELECT id FROM mz_indexes WHERE name = 'i'", &[])
        .unwrap()
        .get(0);

    // Wait for SELECT to start.
    Retry::default()
        .max_duration(Duration::from_secs(10))
        .retry(|_| {
            let count: i64 = ddl_client
                .query_one(
                    &format!(
                "SELECT COUNT(*) FROM mz_introspection.mz_active_peeks WHERE object_id = '{index_id}'"
            ),
                    &[],
                )
                .unwrap()
                .get(0);
            if count <= 0 {
                Err("Peek not active")
            } else {
                Ok(())
            }
        })
        .unwrap();

    // Drop the table, view, and index.
    ddl_client.batch_execute("DROP TABLE t CASCADE").unwrap();

    // Check that the peek is cancelled an all resources are cleaned up.
    let select_res = handle.join().unwrap();
    let select_err = select_res.unwrap_err().to_string_with_causes();
    assert!(
        select_err.contains(
            "query could not complete because relation \"materialize.public.v\" was dropped"
        ),
        "unexpected error: {select_err}"
    );
    Retry::default()
        .max_duration(Duration::from_secs(10))
        .retry(|_| {
            let count: i64 = ddl_client
                .query_one(
                    &format!(
                        "SELECT COUNT(*) FROM mz_introspection.mz_active_peeks WHERE object_id = '{index_id}'"
                    ),
                    &[],
                )
                .unwrap()
                .get(0);
            if count > 0 {
                Err("Peek still active")
            } else {
                Ok(())
            }
        })
        .unwrap();
}

/// Test AS OF in EXPLAIN. This output will only differ from the non-ASOF versions with RETAIN
/// HISTORY, where the object and its indexes have differing compaction policies.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[allow(clippy::disallowed_methods)]
async fn test_explain_as_of() {
    // TODO: This would be better in testdrive, but we'd need to support negative intervals in AS
    // OF first.
    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.unwrap();

    // Retry until we are able to explain plan and timestamp for a few seconds ago.
    // mz_object_dependencies is a retained metrics table which is why a historical AS OF
    // works.
    Retry::default()
        .clamp_backoff(Duration::from_secs(1))
        .retry_async(|_| async {
            let now: String = client
                .query_one("SELECT mz_now()::text", &[])
                .await
                .unwrap()
                .get(0);
            let now: u64 = now.parse().unwrap();
            let ts = now - 3000;
            let query = format!("mz_internal.mz_object_dependencies AS OF {ts}");
            let query_ts = try_get_explain_timestamp(&query, &client).await?;
            assert_eq!(ts, query_ts);
            client
                .query_one(
                    &format!("EXPLAIN OPTIMIZED PLAN AS VERBOSE TEXT FOR SELECT * FROM {query}"),
                    &[],
                )
                .await?;
            Ok::<_, anyhow::Error>(())
        })
        .await
        .unwrap();
}

// Test that RETAIN HISTORY results in the since and upper being separated by the specified amount.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[ignore] // TODO: Reenable when database-issues#7450 is fixed
#[allow(clippy::disallowed_methods)]
async fn test_retain_history() {
    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.unwrap();
    let sys_client = server
        .connect()
        .internal()
        .user(&SYSTEM_USER.name)
        .await
        .unwrap();

    // Must fail before flag set.
    assert!(
        client
            .batch_execute(
                "CREATE MATERIALIZED VIEW v WITH (RETAIN HISTORY = FOR '2s') AS SELECT * FROM t",
            )
            .await
            .is_err()
    );
    assert!(
        client
            .batch_execute(
                "CREATE SOURCE s FROM LOAD GENERATOR COUNTER WITH (RETAIN HISTORY = FOR '2s')",
            )
            .await
            .is_err()
    );

    sys_client
        .batch_execute("ALTER SYSTEM SET enable_logical_compaction_window = true")
        .await
        .unwrap();

    client
        .batch_execute("CREATE TABLE t (a INT4)")
        .await
        .unwrap();
    client
        .batch_execute("INSERT INTO t VALUES (1)")
        .await
        .unwrap();

    assert_contains!(
        client
            .batch_execute(
                "CREATE MATERIALIZED VIEW v WITH (RETAIN HISTORY = FOR '-2s') AS SELECT * FROM t",
            )
            .await
            .unwrap_err()
            .to_string(),
        "invalid RETAIN HISTORY"
    );

    client
        .batch_execute(
            "CREATE MATERIALIZED VIEW v WITH (RETAIN HISTORY = FOR '5s') AS SELECT * FROM t",
        )
        .await
        .unwrap();
    client
        .batch_execute(
            "CREATE SOURCE s FROM LOAD GENERATOR COUNTER WITH (RETAIN HISTORY = FOR '5s')",
        )
        .await
        .unwrap();
    client
        .batch_execute(
            "CREATE SOURCE s_auction FROM LOAD GENERATOR AUCTION FOR ALL TABLES WITH (RETAIN HISTORY = FOR '2s')",
        )
        .await
        .unwrap();

    // users is a subsource on the auction source.
    for name in ["v", "s", "users"] {
        // Test compaction and querying without an index present.
        Retry::default()
            .retry_async(|_| async {
                let ts = get_explain_timestamp_determination(name, &client).await?;
                let source = ts.sources.into_element();
                let upper = source.write_frontier.into_element();
                let since = source.read_frontier.into_element();
                if upper.saturating_sub(since) < Timestamp::from(2000u64) {
                    anyhow::bail!("{upper} - {since} should be at least 2s apart")
                }
                client
                    .query(
                        &format!(
                            "SELECT 1 FROM {name} LIMIT 1 AS OF {}-1000",
                            ts.determination.timestamp_context.timestamp_or_default()
                        ),
                        &[],
                    )
                    .await?;
                Ok(())
            })
            .await
            .unwrap();

        // We should be able to query the views now and in the past.
        let ts = get_explain_timestamp(name, &client).await;
        let now_vals = client
            .query(&format!("SELECT * FROM {name} AS OF {ts}"), &[])
            .await
            .expect("this query should succeed")
            .into_iter()
            .count();

        let earlier_values = client
            .query(&format!("SELECT * FROM {name} AS OF {ts}-1000"), &[])
            .await
            .expect("this query should succeed")
            .into_iter()
            .count();

        // Out of bounds AS OF should fail.
        assert_contains!(
            client
                .query(&format!("SELECT * FROM {name} AS OF {ts}-10000"), &[])
                .await
                .unwrap_err()
                .to_string(),
            "not valid for all inputs"
        );

        // We sanity check that we have _some_
        assert!(now_vals > 0);
        assert!(earlier_values > 0);
        // The `s` view is of the counter source, so it should have more values now than earlier.
        if name == "s" {
            assert!(now_vals > earlier_values);
        }
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[allow(clippy::disallowed_methods)]
async fn test_temporal_static_queries() {
    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.unwrap();

    client
        .batch_execute("CREATE SCHEMA dev_fy2023;")
        .await
        .unwrap();
    client
        .batch_execute("CREATE SCHEMA dev_warm;")
        .await
        .unwrap();
    client.batch_execute("CREATE SCHEMA dev;").await.unwrap();
    client
        .batch_execute(
            "CREATE VIEW dev.mock_data_days AS
                WITH
                    days AS (
                        SELECT generate_series(
                            CAST('2022-12-01 11:00:00' AS timestamp),
                            CAST('2024-02-01' AS timestamp),
                            CAST('1 hour' AS interval)
                        ) AS \"day\"
                    )
                SELECT
                    \"day\" AS ts,
                    datediff('hour', CAST('2020-01-01' AS timestamp), \"day\") AS id
                FROM days;",
        )
        .await
        .unwrap();
    client
        .batch_execute(
            "CREATE VIEW dev_warm.stg_data_days AS
                SELECT *
                FROM dev.mock_data_days
                WHERE
                    mz_now() <= date_trunc('year', ts + CAST('1 year' AS interval)) AND
                    ts + CAST('7 days' AS interval) - CAST('1 month' AS interval) < mz_now();",
        )
        .await
        .unwrap();
    client
        .batch_execute(
            "CREATE VIEW dev_warm.count_by_day AS
                SELECT
                    date_trunc('day', ts) AS \"day\",
                    count(*) AS cnt
                FROM dev_warm.stg_data_days
                GROUP BY 1
                HAVING
                    NOT (mz_now() <= date_trunc('day', ts) + CAST('7 days' AS interval)) AND
                    mz_now() <= date_trunc('year', date_trunc('day', ts) + CAST('1 year' AS interval));",
        )
        .await
        .unwrap();
    client
        .batch_execute(
            "CREATE VIEW dev_fy2023.stg_data_days AS
                SELECT *
                FROM dev.mock_data_days
                WHERE
                    CAST('2023-01-01' AS timestamp) <= ts AND
                    ts - CAST('1 month' AS interval) < CAST('2024-01-01' AS timestamp) AND
                    ts - CAST('0 month' AS interval) < CAST('2025-01-01' AS timestamp);",
        )
        .await
        .unwrap();
    client
        .batch_execute(
            "CREATE VIEW dev_fy2023.count_by_day AS
                SELECT
                    date_trunc('day', ts) AS \"day\",
                    count(*) AS cnt
                FROM dev_fy2023.stg_data_days
                GROUP BY 1
                HAVING
                    NOT (CAST('2024-01-01' AS timestamp) <= date_trunc('day', ts)) AND
                    CAST('2023-01-01' AS timestamp) <= date_trunc('day', ts);",
        )
        .await
        .unwrap();

    let timestamp = get_explain_timestamp(
        "(SELECT *, 'fy2023' AS origin FROM dev_fy2023.count_by_day
        UNION ALL
        SELECT *, 'warm' AS origin FROM dev_warm.count_by_day)",
        &client,
    )
    .await;
    assert!(
        timestamp < EpochMillis::MAX,
        "expected temporal query to have timestamps less than max timestamp of {}, instead found {}",
        EpochMillis::MAX,
        timestamp
    )
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_constant_materialized_view() {
    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.unwrap();
    client
        .batch_execute("CREATE CLUSTER cold (SIZE 'scale=1,workers=1', REPLICATION FACTOR = 0);")
        .await
        .unwrap();
    // The materialized view is created in a cluster with 0 replicas, so it's upper will be stuck
    // at 0.
    client
        .batch_execute(
            "CREATE MATERIALIZED VIEW mv IN CLUSTER cold AS SELECT generate_series(1, 100);",
        )
        .await
        .unwrap();

    let timestamp_determination = get_explain_timestamp_determination("mv", &client)
        .await
        .unwrap();

    assert!(
        !timestamp_determination.respond_immediately,
        "upper is stuck at 0 so the query cannot respond immediately"
    );
    match timestamp_determination.determination.timestamp_context {
        TimestampContext::TimelineTimestamp { chosen_ts, .. } => {
            assert_ne!(Timestamp::MAX, chosen_ts)
        }
        TimestampContext::NoTimestamp => {
            panic!("queries against materialized views always require a timestamp")
        }
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_explain_timestamp_blocking() {
    let server = test_util::TestHarness::default().start().await;
    server
        .enable_feature_flags(&["enable_refresh_every_mvs"])
        .await;
    let client = server.connect().await.unwrap();
    // This test will break in the year 30,000 after Jan 1st. When that happens, increase the year
    // to fix the test.
    client
        .batch_execute(
            "CREATE MATERIALIZED VIEW const_mv WITH (REFRESH AT '30000-01-01 23:59') AS SELECT 2;",
        )
        .await
        .unwrap();

    let mv_timestamp = get_explain_timestamp("const_mv", &client).await;

    let row = client
        .query_one("SELECT mz_now()::text;", &[])
        .await
        .unwrap();
    let mz_now_ts_raw: String = row.get(0);
    let mz_now_timestamp: EpochMillis = mz_now_ts_raw.parse().unwrap();

    assert!(
        mv_timestamp > mz_now_timestamp,
        "read against mv at timestamp {mv_timestamp} should be in the future compared to now, {mz_now_timestamp}"
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
async fn test_explain_timestamp_on_const_with_temporal() {
    // Regression test for https://github.com/MaterializeInc/database-issues/issues/7705
    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.unwrap();

    // EXPLAIN TIMESTAMP a query that is a constant, but has a temporal filter.
    // Before fixing the bug, this was returning the timestamp u64:MAX.
    let timestamp = get_explain_timestamp(
        "(
            WITH dt_series AS (
                SELECT generate_series(
                    date_trunc('day', date '2024-03-02'),
                    date_trunc('day', date '2024-03-10'),
                    '1 day'::interval
                ) AS dt
            )
            SELECT dt FROM dt_series WHERE mz_now() <= dt + '7 days'::interval AND dt < mz_now())",
        &client,
    )
    .await;
    assert!(timestamp < 32503716000000); // year 3000
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_cancel_linearize_reads() {
    let server = test_util::TestHarness::default().start().await;
    server
        .enable_feature_flags(&["enable_refresh_every_mvs"])
        .await;
    let client = server.connect().await.unwrap();
    let client_cancel = client.cancel_token();

    // This test will break in the year 30,000 after Jan 1st. When that happens, increase the year
    // to fix the test.
    client
        .batch_execute(
            "CREATE MATERIALIZED VIEW const_mv WITH (REFRESH AT '30000-01-01 23:59') AS SELECT 2;",
        )
        .await
        .unwrap();

    let (tx, rx) = oneshot::channel();

    task::spawn(|| "read task", async move {
        // The since of const_mv will be in the year 30,000, requiring us to select a timestamp in
        // the year 30,000, requiring us to linearize the read waiting for the timestamp oracle to
        // catch up to the year 30,000.
        let res = client.query_one("SELECT * FROM const_mv;", &[]).await;
        let err = res.unwrap_err();
        assert_eq!(err.unwrap_db_error().code(), &SqlState::QUERY_CANCELED);
        tx.send(()).unwrap();
    });

    // There's a race for when we issue the cancel, so we need to retry. We want to issue the
    // cancel after the async SELECT.
    let (_, res) = Retry::default()
        .max_duration(Duration::from_secs(30))
        .retry_async_with_state(
            (client_cancel, rx),
            |_, (client_cancel, mut rx)| async move {
                client_cancel.cancel_query(postgres::NoTls).await.unwrap();
                let res = rx.try_recv();
                ((client_cancel, rx), res)
            },
        )
        .await;
    res.unwrap();
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_cancel_linearize_commit_discards_set_local() {
    let server = test_util::TestHarness::default().start().await;
    server
        .enable_feature_flags(&["enable_refresh_every_mvs", "allow_real_time_recency"])
        .await;
    let client = server.connect().await.unwrap();
    let backend_pid: i32 = client
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let client_cancel = server.connect().await.unwrap();

    // This test will break in the year 30,000 after Jan 1st. When that happens, increase the year
    // to fix the test.
    client
        .batch_execute(
            "CREATE MATERIALIZED VIEW const_mv WITH (REFRESH AT '30000-01-01 23:59') AS SELECT 2;",
        )
        .await
        .unwrap();
    client
        .batch_execute("SET transaction_isolation = 'serializable';")
        .await
        .unwrap();

    let (commit_sent_tx, commit_sent_rx) = oneshot::channel();
    let (tx, rx) = oneshot::channel();

    let commit_task = task::spawn(|| "commit task", async move {
        client
            .batch_execute(
                "BEGIN;
                 SET LOCAL transaction_isolation = 'strict serializable';
                 SET LOCAL real_time_recency = true;",
            )
            .await
            .unwrap();
        // The since of const_mv is in the year 30,000, so the read's timestamp is too, and COMMIT
        // waits for the timestamp oracle to catch up.
        client
            .query_one("SELECT * FROM const_mv;", &[])
            .await
            .unwrap();
        commit_sent_tx.send(()).unwrap();
        let err = client.batch_execute("COMMIT;").await.unwrap_err();
        assert_eq!(err.unwrap_db_error().code(), &SqlState::QUERY_CANCELED);
        tx.send(()).unwrap();
        client
    });

    commit_sent_rx.await.unwrap();
    let (_, res) = Retry::default()
        .max_duration(Duration::from_secs(30))
        .retry_async_with_state(
            (client_cancel, rx),
            |_, (client_cancel, mut rx)| async move {
                // Wire cancellation has no acknowledgment and could arrive during the SHOW
                // below. SQL cancellation returns after the coordinator handles the request.
                client_cancel
                    .query_one("SELECT pg_cancel_backend($1::int4)", &[&backend_pid])
                    .await
                    .unwrap();
                let res = rx.try_recv();
                ((client_cancel, rx), res)
            },
        )
        .await;
    res.unwrap();
    let client = commit_task.await;

    // NOTE: This must use the simple query protocol. An extended-protocol query first sends Parse
    // and Sync, and that Sync ends an empty transaction, which would discard leaked values before
    // the SHOW runs.
    let shown: Vec<String> = client
        .simple_query("SHOW transaction_isolation; SHOW real_time_recency;")
        .await
        .unwrap()
        .into_iter()
        .filter_map(|m| match m {
            postgres::SimpleQueryMessage::Row(row) => Some(row.get(0).unwrap().to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(
        shown,
        ["serializable", "off"],
        "SET LOCAL values outlived their cancelled transaction"
    );
}

/// A COMMIT whose write is queued for group commit and then cancelled must not leave its
/// `SET LOCAL` values on the session.
///
/// Group commits that take the group commit permit run one at a time, so one parked at the
/// `group_commit_before_apply_write` failpoint holds the COMMIT in `pending_writes`, where the
/// cancel finds it. `BuiltinTableAppend::execute` stages a group commit without the permit. Such a
/// commit either moves the COMMIT into the group committer, out of the cancel's reach, or, when it
/// is the one parked, leaves the permit free for the COMMIT. The test therefore runs no DDL while
/// the failpoint is armed, and first waits out the startup prune of
/// `mz_object_arrangement_size_history`, which calls `execute` even with nothing to retract.
///
/// The failpoint is process-global, so the test relies on running in its own process, as nextest
/// runs it.
#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
fn test_cancel_group_commit_discards_set_local() {
    let server = test_util::TestHarness::default().start_blocking();
    let prune_handled = || {
        server
            .metrics_registry()
            .gather()
            .iter()
            .filter(|m| m.name() == "mz_slow_message_handling")
            .flat_map(|m| m.get_metric())
            .filter(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.name() == "message_kind" && l.value() == "arrangement_sizes_prune")
            })
            .map(|m| m.get_histogram().get_sample_count())
            .sum::<u64>()
            > 0
    };
    Retry::default()
        .max_duration(Duration::from_secs(60))
        .retry(|_| if prune_handled() { Ok(()) } else { Err(()) })
        .expect("startup prune of mz_object_arrangement_size_history was handled");
    let mut client = server.connect(postgres::NoTls).unwrap();
    let client_cancel = client.cancel_token();
    // The prune's handler has staged its group commit. The group committer applies it no later
    // than this DDL's builtin table write, which the DDL waits for.
    client.batch_execute("CREATE TABLE t (a int)").unwrap();
    client
        .batch_execute("SET transaction_isolation = 'serializable'")
        .unwrap();
    client
        .batch_execute(
            "BEGIN;
             SET LOCAL transaction_isolation = 'strict serializable';
             INSERT INTO t VALUES (1);",
        )
        .unwrap();

    // Park the first group commit to reach the failpoint, whether it is the INSERT below or a
    // table keepalive. Later ones pass through, so nothing waits on a rendezvous nobody is at.
    let parked = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    let first = Arc::new(AtomicBool::new(true));
    fail::cfg_callback("group_commit_before_apply_write", {
        let parked = Arc::clone(&parked);
        let resume = Arc::clone(&resume);
        move || {
            if first.swap(false, Ordering::SeqCst) {
                // This runs on a worker of the server's runtime, which the COMMIT and the cancel
                // below need. `block_in_place` hands this worker's queue to another thread.
                tokio::task::block_in_place(|| {
                    parked.wait();
                    resume.wait();
                });
            }
        }
    })
    .unwrap();
    let mut writer = server.connect(postgres::NoTls).unwrap();
    let writer_thread = thread::spawn(move || writer.batch_execute("INSERT INTO t VALUES (2)"));
    parked.wait();

    let (commit_tx, commit_rx) = std::sync::mpsc::channel();
    let commit_thread = thread::spawn(move || {
        commit_tx.send(client.batch_execute("COMMIT")).unwrap();
        client
    });
    // A cancel that lands before the COMMIT is queued has no effect, so retry until it returns.
    let commit_res = Retry::default()
        .max_duration(Duration::from_secs(30))
        .retry(|_| {
            client_cancel.cancel_query(postgres::NoTls).unwrap();
            commit_rx.try_recv()
        });
    // Resume before asserting. A panic while the group commit is parked hangs the test, because
    // the runtime's shutdown waits for the parked worker.
    fail::remove("group_commit_before_apply_write");
    resume.wait();
    writer_thread.join().unwrap().unwrap();
    let mut client = commit_thread.join().unwrap();

    let err = commit_res
        .expect("COMMIT returned while group commit was parked")
        .expect_err("COMMIT was cancelled");
    assert_eq!(err.unwrap_db_error().code(), &SqlState::QUERY_CANCELED);
    // NOTE: This must use the simple query protocol, see
    // `test_cancel_linearize_commit_discards_set_local`.
    let shown: Vec<String> = client
        .simple_query("SHOW transaction_isolation")
        .unwrap()
        .into_iter()
        .filter_map(|m| match m {
            postgres::SimpleQueryMessage::Row(row) => Some(row.get(0).unwrap().to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(
        shown,
        ["serializable"],
        "SET LOCAL values outlived their cancelled transaction"
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_cancel_linearize_read_then_writes() {
    let server = test_util::TestHarness::default().start().await;
    server
        .enable_feature_flags(&["enable_refresh_every_mvs"])
        .await;
    let client = server.connect().await.unwrap();
    let client_cancel = client.cancel_token();

    client
        .batch_execute("CREATE TABLE t (a INT);")
        .await
        .unwrap();

    // This test will break in the year 30,000 after Jan 1st. When that happens, increase the year
    // to fix the test.
    client
        .batch_execute(
            "CREATE MATERIALIZED VIEW const_mv WITH (REFRESH AT '30000-01-01 23:59') AS SELECT 2;",
        )
        .await
        .unwrap();

    let handle = task::spawn(|| "read-then-write task", async move {
        // The since of const_mv will be in the year 30,000, requiring us to select a timestamp in
        // the year 30,000, requiring us to linearize the read waiting for the timestamp oracle to
        // catch up to the year 30,000.
        let res = client
            .execute("INSERT INTO t SELECT * FROM const_mv;", &[])
            .await;
        let err = res.unwrap_err();
        assert_eq!(err.unwrap_db_error().code(), &SqlState::QUERY_CANCELED);
    });

    // Sleep for a bit to try and get the `INSERT INTO SELECT` to run. We may get some false
    // positives, but we won't get false negatives.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !handle.is_finished(),
        "INSERT INTO SELECT should be linearized and wait for the year 30,000"
    );

    // There's a race for when we issue the cancel, so we need to retry. We want to issue the
    // cancel after the async SELECT.
    let ((_, handle), res) = Retry::default()
        .max_duration(Duration::from_secs(30))
        .retry_async_with_state(
            (client_cancel, handle),
            |_, (client_cancel, handle)| async move {
                client_cancel.cancel_query(postgres::NoTls).await.unwrap();
                let res = if handle.is_finished() {
                    Ok(())
                } else {
                    Err("thread unfinished".to_string())
                };
                ((client_cancel, handle), res)
            },
        )
        .await;
    res.unwrap();
    handle.await;
}

// Test that builtin objects are created in the schemas they advertise in the builtin submodules.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_builtin_schemas() {
    let server = test_util::TestHarness::default().start().await;
    let client = server.connect().await.unwrap();

    let mut builtins = BTreeMap::new();
    for builtin in BUILTINS::iter() {
        builtins.insert(builtin.name(), builtin.schema());
    }

    let rows = client
        .query(
            "
            SELECT o.name name, s.name schema
            FROM mz_objects o
            JOIN mz_schemas s ON o.schema_id = s.id
            WHERE o.id LIKE 's%'",
            &[],
        )
        .await
        .unwrap();

    // Remove suffixes like _s1_primary_idx from some items.
    let name_re = Regex::new("_[su][0-9]+_.*").unwrap();

    for row in rows {
        let name: String = row.get("name");
        let name: String = name_re.replace(&name, "").into();
        let schema: String = row.get("schema");
        let builtin_schema = builtins.get(name.as_str());
        assert_eq!(
            builtin_schema,
            Some(&schema.as_str()),
            "wrong schema for {name}, builtin submodules have {builtin_schema:?}, database has {schema}"
        );
    }
}

// Test that DDLs are appear serial. This does not test that they are actually executed serially,
// only that they appear so. Do this by generating DDLs where the success of one will cause all
// others to fail.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // too slow
#[allow(clippy::disallowed_methods)]
async fn test_concurrent_ddl_serial_outcome() {
    let server = test_util::TestHarness::default().start().await;
    let mut handles = Vec::new();
    let n = 10;
    for i in 0..n {
        let client = server.connect().await.unwrap();
        let handle = task::spawn(|| "test", async move {
            let stmt = format!("CREATE VIEW v AS SELECT {i}");
            let res = client
                .batch_execute(&stmt)
                .await
                .map_err(|err| err.to_string());
            res
        });
        handles.push(handle);
    }

    let mut successes = 0;
    let mut errors = 0;
    for handle in handles {
        let result = handle.await;
        match result {
            Ok(_) => {
                successes += 1;
            }
            Err(_) => {
                errors += 1;
            }
        }
    }
    // Exactly one must succeed.
    assert_eq!(successes, 1);
    assert_eq!(errors, n - 1);
}

// Test that serial DDLs are cancellable.
// Regression test for SQL-232: `GRANT ALL ON TABLE <view>` must not emit the
// non-applicable-privilege-types notice. The shorthand expands to the full
// table privilege set for PostgreSQL compatibility, but the user did not
// explicitly request a non-applicable privilege, so warning is noisy. The
// notice still fires when the user explicitly names a non-applicable
// privilege like `GRANT INSERT, UPDATE ON TABLE <view>`.
#[test] // allow(test-attribute)
#[allow(clippy::disallowed_methods)]
fn test_grant_all_on_view_suppresses_non_applicable_notice() {
    let server = test_util::TestHarness::default().start_blocking();

    let (tx, mut rx) = futures::channel::mpsc::unbounded();
    let mut client = server
        .pg_config()
        .notice_callback(move |notice| {
            tx.unbounded_send(notice).unwrap();
        })
        .connect(postgres::NoTls)
        .unwrap();

    client.batch_execute("CREATE VIEW v AS SELECT 1").unwrap();
    client.batch_execute("CREATE ROLE joe").unwrap();

    // Drain any notices accumulated during setup.
    while rx.try_recv().is_ok() {}

    let non_applicable = |msg: &str| msg.contains("non-applicable privilege types");

    // Explicit non-applicable privileges: the notice MUST fire.
    client
        .batch_execute("GRANT INSERT, UPDATE ON TABLE v TO joe")
        .unwrap();
    let saw_notice = Retry::default()
        .max_duration(Duration::from_secs(5))
        .retry(|_| match rx.try_recv() {
            Ok(msg) if non_applicable(msg.message()) => Ok(()),
            Ok(_) => Err("other notice, keep looking"),
            Err(_) => Err("no notice yet"),
        });
    assert!(
        saw_notice.is_ok(),
        "expected non-applicable privilege types notice for explicit GRANT INSERT, UPDATE",
    );

    // `ALL` shorthand: the notice MUST NOT fire.
    client.batch_execute("GRANT ALL ON TABLE v TO joe").unwrap();
    client
        .batch_execute("REVOKE ALL ON TABLE v FROM joe")
        .unwrap();
    client
        .batch_execute("GRANT ALL PRIVILEGES ON TABLE v TO joe")
        .unwrap();
    while let Ok(msg) = rx.try_recv() {
        assert!(
            !non_applicable(msg.message()),
            "unexpected non-applicable privilege types notice for `ALL` shorthand: {}",
            msg.message(),
        );
    }
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_drop_in_use_index_is_refused() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();

    client.batch_execute("CREATE TABLE t (a int)").unwrap();
    client.batch_execute("CREATE INDEX t_idx ON t (a)").unwrap();
    client
        .batch_execute("CREATE MATERIALIZED VIEW mv AS SELECT a FROM t WHERE a > 0")
        .unwrap();

    let err = client.batch_execute("DROP INDEX t_idx").unwrap_err();
    let err = err.as_db_error().unwrap();
    assert_eq!(err.code(), &SqlState::DEPENDENT_OBJECTS_STILL_EXIST);
    assert_eq!(
        err.message(),
        "cannot drop index \"t_idx\": still depended upon by materialized view \"mv\""
    );
    assert_contains!(err.hint().unwrap(), "blue/green deployment");

    // CASCADE does not extend to readers of the index.
    let err = client
        .batch_execute("DROP INDEX t_idx CASCADE")
        .unwrap_err();
    let err = err.as_db_error().unwrap();
    assert_eq!(err.code(), &SqlState::DEPENDENT_OBJECTS_STILL_EXIST);

    client.batch_execute("DROP MATERIALIZED VIEW mv").unwrap();
    client.batch_execute("DROP INDEX t_idx").unwrap();
    let remaining: Vec<String> = client
        .query(
            "SELECT name FROM mz_objects WHERE name IN ('t_idx', 'mv')",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert!(remaining.is_empty(), "drop left {remaining:?}");
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_drop_in_use_index_flag_warns() {
    let server = test_util::TestHarness::default()
        .with_system_parameter_default("enable_drop_in_use_index".into(), "true".into())
        .start_blocking();

    let (tx, mut rx) = futures::channel::mpsc::unbounded();
    let mut client = server
        .pg_config()
        .notice_callback(move |notice| {
            tx.unbounded_send(notice).unwrap();
        })
        .connect(postgres::NoTls)
        .unwrap();

    client.batch_execute("CREATE TABLE t (a int)").unwrap();
    client.batch_execute("CREATE INDEX t_idx ON t (a)").unwrap();
    client
        .batch_execute("CREATE MATERIALIZED VIEW mv AS SELECT a FROM t WHERE a > 0")
        .unwrap();
    while rx.try_recv().is_ok() {}

    client.batch_execute("DROP INDEX t_idx").unwrap();

    let notice = rx
        .try_recv()
        .expect("expected a warning about the orphaned index");
    assert_eq!(notice.severity(), "WARNING");
    assert_eq!(
        notice.message(),
        "index \"materialize.public.t_idx\" was dropped, but these objects still read from it: materialize.public.mv"
    );
    assert_contains!(notice.detail().unwrap(), "enable_drop_in_use_index");
    assert_contains!(notice.hint().unwrap(), "Drop and recreate those objects");

    // The view survives on the orphaned index.
    let count: i64 = client
        .query_one("SELECT count(*) FROM mz_objects WHERE name = 'mv'", &[])
        .unwrap()
        .get(0);
    assert_eq!(count, 1);
}

#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
fn test_drop_index_read_by_in_flight_subscribe_notice() {
    let server = test_util::TestHarness::default().start_blocking();

    let (tx, mut rx) = futures::channel::mpsc::unbounded();
    let mut client = server
        .pg_config()
        .notice_callback(move |notice| {
            tx.unbounded_send(notice).unwrap();
        })
        .connect(postgres::NoTls)
        .unwrap();
    let mut subscribe_client = server.connect(postgres::NoTls).unwrap();

    client.batch_execute("CREATE TABLE t (a int)").unwrap();
    client.batch_execute("INSERT INTO t VALUES (1)").unwrap();
    client.batch_execute("CREATE INDEX t_idx ON t (a)").unwrap();

    // The subscribe's dataflow reads from the index. Fetching a row proves the
    // dataflow has been created before the index is dropped.
    subscribe_client
        .batch_execute("BEGIN; DECLARE c CURSOR FOR SUBSCRIBE (SELECT a FROM t WHERE a > 0)")
        .unwrap();
    let rows = subscribe_client.query("FETCH 1 c", &[]).unwrap();
    assert_eq!(rows.len(), 1);

    while rx.try_recv().is_ok() {}
    client.batch_execute("DROP INDEX t_idx").unwrap();

    let notice = rx
        .try_recv()
        .expect("expected a notice about the in-flight subscribe");
    assert_eq!(notice.severity(), "NOTICE");
    assert_eq!(
        notice.message(),
        "index \"materialize.public.t_idx\" is still read by transient dataflows for 1 in-progress \
         SUBSCRIBE statement. Those dataflows end when their statements finish, and the index is \
         maintained until then."
    );

    subscribe_client.batch_execute("COMMIT").unwrap();
}

/// What a statement that is expected to park at a failpoint did.
#[derive(Debug, PartialEq)]
enum ParkEvent {
    Parked,
    /// The statement returned. Seeing this first means it never reached the failpoint.
    Exited,
}

/// Parks the first arrival at `failpoint` until the returned sender is dropped. Later arrivals
/// pass.
///
/// The failpoint is process-global, so arm it after all setup statements ran.
fn park_first_arrival(
    failpoint: &'static str,
    events: std::sync::mpsc::Sender<ParkEvent>,
) -> std::sync::mpsc::Sender<()> {
    let (resume_tx, resume_rx) = std::sync::mpsc::channel::<()>();
    let slot = Mutex::new(Some((events, resume_rx)));
    fail::cfg_callback(failpoint, move || {
        let Some((events, resume_rx)) = slot.lock().expect("not poisoned").take() else {
            return;
        };
        let _ = events.send(ParkEvent::Parked);
        // NOTE: The arrival can be a runtime worker. `block_in_place` hands its queue to
        // another thread before parking.
        tokio::task::block_in_place(|| {
            let _ = resume_rx.recv();
        });
    })
    .unwrap();
    resume_tx
}

/// The server's message for `err`, or the client-side error if there is none.
fn db_message(err: &postgres::Error) -> String {
    match err.as_db_error() {
        Some(db_error) => db_error.message().to_string(),
        None => err.to_string(),
    }
}

/// Runs `sql` on its own thread and reports when it returns.
fn spawn_statement(
    mut client: postgres::Client,
    sql: &'static str,
    events: std::sync::mpsc::Sender<ParkEvent>,
) -> thread::JoinHandle<(postgres::Client, Result<Vec<Row>, postgres::Error>)> {
    thread::spawn(move || {
        let result = client.query(sql, &[]);
        let _ = events.send(ParkEvent::Exited);
        (client, result)
    })
}

// A cancel request that arrives while a SELECT is being optimized ends the SELECT, although no
// peek is registered yet that the coordinator could cancel.
//
// The failpoint is process-global, so this test relies on running in its own process, as nextest
// runs it.
#[mz_ore::test]
#[allow(clippy::disallowed_methods)]
#[cfg_attr(miri, ignore)] // too slow
fn test_cancel_select_during_optimization() {
    let server = test_util::TestHarness::default().start_blocking();
    let mut client = server.connect(postgres::NoTls).unwrap();
    client.batch_execute("CREATE TABLE t (a int)").unwrap();
    client.batch_execute("INSERT INTO t VALUES (1)").unwrap();
    client.query("SELECT a + 1 FROM t", &[]).unwrap();
    let cancel_token = client.cancel_token();

    let (events_tx, events_rx) = std::sync::mpsc::channel();
    let resume = park_first_arrival("optimize_mir_local", events_tx.clone());
    let select = spawn_statement(client, "SELECT a + 1 FROM t", events_tx);
    assert_eq!(events_rx.recv().unwrap(), ParkEvent::Parked);

    cancel_token.cancel_query(postgres::NoTls).unwrap();

    // The optimizer stays parked, so only the cancel can end the statement. The timeout
    // bounds the hang of a build that ignores the cancel.
    let event = events_rx.recv_timeout(Duration::from_secs(30));
    fail::remove("optimize_mir_local");
    drop(resume);
    let (mut client, result) = select.join().unwrap();
    assert_eq!(
        event,
        Ok(ParkEvent::Exited),
        "SELECT ignored the cancel while it was being optimized, and then returned {result:?}"
    );
    let err = result.expect_err("canceled SELECT returned rows");
    assert_eq!(err.code(), Some(&SqlState::QUERY_CANCELED), "{err:?}");
    assert_contains!(db_message(&err), "canceling statement due to user request");

    let rows = client.query("SELECT a + 1 FROM t", &[]).unwrap();
    assert_eq!(rows.len(), 1, "the session works after the cancel");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
#[cfg_attr(miri, ignore)]
async fn test_cancel_foreground_cluster_alter_preserves_reconfiguration() {
    use mz_postgres_util::{PostgresError, Sql, batch_execute, query_one};

    struct ReadinessHold;
    impl Drop for ReadinessHold {
        fn drop(&mut self) {
            fail::remove("cluster_controller_hold_readiness");
            fail::remove("ddl_statement_retiring");
        }
    }

    let server = test_util::TestHarness::default()
        .with_system_parameter_default("enable_background_alter_cluster".into(), "false".into())
        .with_system_parameter_default("cluster_alter_check_ready_interval".into(), "100ms".into())
        .start()
        .await;
    let client = server.connect().await.expect("ALTER connection");
    let observer = server.connect().await.expect("observer connection");
    batch_execute(
        &client,
        Sql::new(
            "CREATE CLUSTER cancel_alter SIZE 'scale=1,workers=1', INTROSPECTION INTERVAL '5s'",
        ),
    )
    .await
    .expect("create cluster");
    fail::cfg("cluster_controller_hold_readiness", "return").expect("hold readiness");
    let hold = ReadinessHold;
    let staged = server
        .inner
        .adapter_client()
        .metrics()
        .catalog_transact_phase_seconds
        .with_label_values(&["stage_builtin"]);
    let stage_before = staged.get_sample_count();
    let (release, parked) = CatalogVisibilityGate::install("group_commit_before_apply_write");
    let (retired_tx, retired_rx) = oneshot::channel();
    let retired_tx = Mutex::new(Some(retired_tx));
    fail::cfg_callback("ddl_statement_retiring", move || {
        let tx = retired_tx.lock().expect("retirement signal").take();
        if let Some(tx) = tx {
            let _ = tx.send(());
        }
    })
    .expect("observe terminal retirement");
    let cancel = client.cancel_token();
    let mut alter = mz_ore::task::spawn(|| "cancel-foreground-cluster-alter", async move {
        let result = batch_execute(
            &client,
            Sql::new("ALTER CLUSTER cancel_alter SET (INTROSPECTION INTERVAL '2s')"),
        )
        .await;
        (client, result)
    });
    let status_sql = "SELECT recon.status FROM mz_internal.mz_cluster_reconfigurations recon JOIN mz_clusters c ON c.id = recon.cluster_id WHERE c.name = 'cancel_alter'";
    tokio::time::timeout(Duration::from_secs(5), async {
        parked.await.expect("builtin writer parked");
        while staged.get_sample_count() == stage_before {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ALTER stages builtin writes without waiting for visibility");
    cancel
        .cancel_query(postgres::NoTls)
        .await
        .expect("cancel waiter");
    tokio::time::timeout(Duration::from_secs(5), retired_rx)
        .await
        .expect("cancellation reaches terminal retirement")
        .expect("retirement observed");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut alter)
            .await
            .is_err(),
        "cancellation response must wait for builtin visibility"
    );
    release.release();
    let (client, result) = tokio::time::timeout(Duration::from_secs(30), alter)
        .await
        .expect("cancellation response");
    let error = result.expect_err("foreground waiter canceled");
    let PostgresError::Postgres(error) = error else {
        panic!("expected PostgreSQL error, got {error:?}");
    };
    assert_eq!(
        error.as_db_error().expect("database error").code(),
        &SqlState::QUERY_CANCELED
    );
    let value: i32 = query_one(&client, Sql::new("SELECT 1"), &[])
        .await
        .expect("connection reusable without stale cancellation")
        .get(0);
    assert_eq!(value, 1);
    let status: String = query_one(&observer, Sql::new(status_sql), &[])
        .await
        .expect("durable reconfiguration after cancellation")
        .get(0);
    assert_eq!(status, "in-progress");
    drop(hold);
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let status: String = query_one(&observer, Sql::new(status_sql), &[])
                .await
                .expect("observe convergence")
                .get(0);
            if status == "finalized" {
                break;
            }
            assert_eq!(
                status, "in-progress",
                "unexpected terminal reconfiguration status"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("controller completes after caller cancellation");
    batch_execute(&observer, Sql::new("DROP CLUSTER cancel_alter"))
        .await
        .expect("drop cluster");
}
