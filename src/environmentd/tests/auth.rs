// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Integration tests for TLS encryption and authentication.

#![recursion_limit = "256"]

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::future::IntoFuture;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, TcpStream};
use std::num::NonZeroUsize;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use chrono::Utc;
use headers::Authorization;
use http::header::{COOKIE, SET_COOKIE};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::http::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use hyper::http::uri::Scheme;
use hyper::{Request, Response, StatusCode, Uri};
use hyper_openssl::client::legacy::HttpsConnector;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use itertools::Itertools;
use jsonwebtoken::{self, DecodingKey, EncodingKey};
use mz_adapter::session::SessionConfig;
use mz_adapter::{AdapterError, AuthenticationError};
use mz_auth::password::Password;
use mz_auth::{Authenticated, AuthenticatorKind};
use mz_environmentd::test_util::{self, Ca, make_header, make_pg_tls};
use mz_environmentd::{WebSocketAuth, WebSocketResponse};
use mz_frontegg_auth::{
    Authenticator as FronteggAuthentication, AuthenticatorConfig as FronteggConfig, ClaimMetadata,
    ClaimTokenType, Claims, DEFAULT_REFRESH_DROP_FACTOR, DEFAULT_REFRESH_DROP_LRU_CACHE_SIZE,
    REQUIRED_PERMISSION, SUPERUSER_PERMISSION,
};
use mz_frontegg_mock::{
    FronteggMockServer, models::ApiToken, models::TenantApiTokenConfig, models::UserConfig,
};
use mz_oidc_mock::{AudClaim, GenerateJwtOptions, OidcMockServer};
use mz_ore::error::ErrorExt;
use mz_ore::metrics::MetricsRegistry;
use mz_ore::now::{NowFn, SYSTEM_TIME};
use mz_ore::retry::Retry;
use mz_ore::{assert_contains, assert_err, assert_none, assert_ok};
use mz_sql::names::PUBLIC_ROLE_NAME;
use mz_sql::session::user::{HTTP_DEFAULT_USER, SYSTEM_USER};
use openssl::error::ErrorStack;
use openssl::ssl::{SslConnector, SslConnectorBuilder, SslMethod, SslOptions, SslVerifyMode};
use postgres::config::SslMode;
use postgres::error::SqlState;
use serde::Deserialize;
use serde_json::json;
use tokio::time::sleep;
use tungstenite::client::ClientRequestBuilder;
use tungstenite::protocol::CloseFrame;
use tungstenite::protocol::frame::coding::CloseCode;
use tungstenite::{Message, Utf8Bytes};
use uuid::Uuid;

// How long, in seconds, a claim is valid for. Increasing this value will decrease some test flakes
// without increasing test time.
const EXPIRES_IN_SECS: u64 = 20;

fn make_http_tls<F>(configure: F) -> HttpsConnector<HttpConnector>
where
    F: Fn(&mut SslConnectorBuilder) -> Result<(), ErrorStack>,
{
    let mut connector_builder = SslConnector::builder(SslMethod::tls()).unwrap();
    // See comment in `make_pg_tls` about disabling TLS v1.3.
    let options = connector_builder.options() | SslOptions::NO_TLSV1_3;
    connector_builder.set_options(options);
    configure(&mut connector_builder).unwrap();
    let mut http = HttpConnector::new();
    http.enforce_http(false);
    HttpsConnector::with_connector(http, connector_builder).unwrap()
}

fn make_ws_tls<F>(uri: &Uri, configure: F) -> impl Read + Write + use<F>
where
    F: Fn(&mut SslConnectorBuilder) -> Result<(), ErrorStack>,
{
    let mut connector_builder = SslConnector::builder(SslMethod::tls()).unwrap();
    // See comment in `make_pg_tls` about disabling TLS v1.3.
    let options = connector_builder.options() | SslOptions::NO_TLSV1_3;
    connector_builder.set_options(options);
    configure(&mut connector_builder).unwrap();
    let connector = connector_builder.build();

    let stream =
        TcpStream::connect(format!("{}:{}", uri.host().unwrap(), uri.port().unwrap())).unwrap();
    connector.connect(uri.host().unwrap(), stream).unwrap()
}

// Use two error types because some tests need to retry certain errors because
// there's a race condition for which is produced and they always need a
// postgres-style error.
enum Assert<E, D = ()> {
    Success,
    SuccessSuperuserCheck(bool),
    Err(E),
    DbErr(D),
}

enum TestCase<'a> {
    Pgwire {
        user_to_auth_as: &'a str,
        user_reported_by_system: &'a str,
        password: Option<Cow<'a, str>>,
        ssl_mode: SslMode,
        options: Option<&'a str>,
        configure: Box<dyn Fn(&mut SslConnectorBuilder) -> Result<(), ErrorStack> + 'a>,
        assert: Assert<
            // A non-retrying, raw error.
            Box<dyn Fn(&tokio_postgres::error::Error) + 'a>,
            // A check that retries until it gets a DbError.
            Box<dyn Fn(&tokio_postgres::error::DbError) + 'a>,
        >,
    },
    Http {
        user_to_auth_as: &'a str,
        user_reported_by_system: &'a str,
        scheme: Scheme,
        headers: &'a HeaderMap,
        configure: Box<dyn Fn(&mut SslConnectorBuilder) -> Result<(), ErrorStack> + 'a>,
        assert: Assert<Box<dyn Fn(Option<StatusCode>, String) + 'a>>,
    },
    Ws {
        user_reported_by_system: &'a str,
        auth: &'a WebSocketAuth,
        headers: &'a HeaderMap,
        configure: Box<dyn Fn(&mut SslConnectorBuilder) -> Result<(), ErrorStack> + 'a>,
        assert: Assert<Box<dyn Fn(CloseCode, String) + 'a>>,
    },
}

fn assert_http_rejected() -> Assert<Box<dyn Fn(Option<StatusCode>, String)>> {
    Assert::Err(Box::new(|code, message| {
        const ALLOWED_MESSAGES: [&str; 3] = [
            "Connection reset by peer",
            "connection closed before message completed",
            "invalid HTTP version parsed",
        ];
        assert_eq!(code, None);
        if !ALLOWED_MESSAGES
            .iter()
            .any(|allowed| message.contains(allowed))
        {
            panic!("TLS rejected with unexpected error message: {}", message)
        }
    }))
}

#[allow(clippy::disallowed_methods)]
async fn run_tests<'a>(header: &str, server: &test_util::TestServer, tests: &[TestCase<'a>]) {
    println!("==> {}", header);
    for test in tests {
        match test {
            TestCase::Pgwire {
                user_to_auth_as,
                user_reported_by_system,
                password,
                ssl_mode,
                options,
                configure,
                assert,
            } => {
                println!(
                    "pgwire user={} password={:?} ssl_mode={:?} options={:?}",
                    user_to_auth_as, password, ssl_mode, options
                );

                let tls = make_pg_tls(configure);
                let password = password.as_ref().unwrap_or(&Cow::Borrowed(""));
                let mut conn_config = server
                    .connect()
                    .ssl_mode(*ssl_mode)
                    .user(user_to_auth_as)
                    .password(password);

                if let Some(opts) = options {
                    conn_config = conn_config.options(opts);
                }

                match assert {
                    Assert::Success => {
                        let pg_client = conn_config.with_tls(tls).await.unwrap();
                        let row = pg_client
                            .query_one("SELECT current_user", &[])
                            .await
                            .unwrap();
                        assert_eq!(row.get::<_, String>(0), *user_reported_by_system);
                    }
                    Assert::SuccessSuperuserCheck(is_superuser) => {
                        let pg_client = conn_config.with_tls(tls).await.unwrap();
                        let row = pg_client
                            .query_one("SELECT current_user", &[])
                            .await
                            .unwrap();
                        assert_eq!(row.get::<_, String>(0), *user_reported_by_system);

                        let row = pg_client.query_one("SHOW is_superuser", &[]).await.unwrap();
                        let expected = if *is_superuser { "on" } else { "off" };
                        assert_eq!(row.get::<_, String>(0), *expected);
                    }
                    Assert::DbErr(check) => {
                        // This sometimes returns a network error, so retry until we get a db error.
                        Retry::default()
                            .max_duration(Duration::from_secs(10))
                            .retry_async(|_| async {
                                let Err(err) = server
                                    .connect()
                                    .with_config(conn_config.as_pg_config().clone())
                                    .with_tls(tls.clone())
                                    .await
                                else {
                                    return Err(());
                                };
                                let Some(err) = err.as_db_error() else {
                                    return Err(());
                                };
                                check(err);
                                Ok(())
                            })
                            .await
                            .unwrap();
                    }
                    Assert::Err(check) => {
                        let pg_client = conn_config.with_tls(tls.clone()).await;
                        let err = match pg_client {
                            Ok(_) => panic!("connection unexpectedly succeeded"),
                            Err(err) => err,
                        };
                        check(&err);
                    }
                }
            }
            TestCase::Http {
                user_to_auth_as,
                user_reported_by_system,
                scheme,
                headers,
                configure,
                assert,
            } => {
                async fn query_http_api<'a>(
                    query: &str,
                    uri: &Uri,
                    headers: &'a HeaderMap,
                    configure: &Box<
                        dyn Fn(&mut SslConnectorBuilder) -> Result<(), ErrorStack> + 'a,
                    >,
                ) -> Result<Response<Incoming>, hyper_util::client::legacy::Error> {
                    hyper_util::client::legacy::Client::builder(TokioExecutor::new())
                        .build(make_http_tls(configure))
                        .request({
                            let mut req = Request::post(uri);
                            for (k, v) in headers.iter() {
                                req.headers_mut().unwrap().insert(k, v.clone());
                            }
                            req.headers_mut().unwrap().insert(
                                "Content-Type",
                                HeaderValue::from_static("application/json"),
                            );
                            req.body(json!({ "query": query }).to_string()).unwrap()
                        })
                        .await
                }

                async fn assert_success_response(
                    res: Result<Response<Incoming>, hyper_util::client::legacy::Error>,
                    expected_rows: Vec<Vec<String>>,
                ) {
                    #[derive(Deserialize)]
                    struct Result {
                        rows: Vec<Vec<String>>,
                    }
                    #[derive(Deserialize)]
                    struct Response {
                        results: Vec<Result>,
                    }
                    let body = res.unwrap().into_body().collect().await.unwrap().to_bytes();
                    let res: Response = serde_json::from_slice(&body).unwrap();
                    assert_eq!(res.results[0].rows, expected_rows)
                }

                println!("http user={} scheme={}", user_to_auth_as, scheme);

                let uri = Uri::builder()
                    .scheme(scheme.clone())
                    .authority(&*format!(
                        "{}:{}",
                        Ipv4Addr::LOCALHOST,
                        server.http_local_addr().port()
                    ))
                    .path_and_query("/api/sql")
                    .build()
                    .unwrap();
                let res =
                    query_http_api("SELECT pg_catalog.current_user()", &uri, headers, configure)
                        .await;

                match assert {
                    Assert::Success => {
                        assert_success_response(
                            res,
                            vec![vec![user_reported_by_system.to_string()]],
                        )
                        .await;
                    }
                    Assert::SuccessSuperuserCheck(is_superuser) => {
                        assert_success_response(
                            res,
                            vec![vec![user_reported_by_system.to_string()]],
                        )
                        .await;
                        let res =
                            query_http_api("SHOW is_superuser", &uri, headers, configure).await;
                        let expected = if *is_superuser { "on" } else { "off" };
                        assert_success_response(res, vec![vec![expected.to_string()]]).await;
                    }
                    Assert::Err(check) => {
                        let (code, message) = match res {
                            Ok(mut res) => {
                                let body = res.body_mut().collect().await.unwrap().to_bytes();
                                let body = String::from_utf8_lossy(&body[..]).into_owned();
                                (Some(res.status()), body)
                            }
                            Err(e) => {
                                let e: &dyn std::error::Error = &e;
                                let errors = std::iter::successors(Some(e), |&e| e.source());
                                let message = errors.map(|e| e.to_string()).join(": ");
                                (None, message)
                            }
                        };
                        check(code, message)
                    }
                    Assert::DbErr(_) => unreachable!(),
                }
            }
            TestCase::Ws {
                auth,
                user_reported_by_system,
                headers,
                configure,
                assert,
            } => {
                println!("ws auth={:?}", auth);

                let uri = Uri::builder()
                    .scheme("wss")
                    .authority(&*format!(
                        "{}:{}",
                        Ipv4Addr::LOCALHOST,
                        server.http_local_addr().port()
                    ))
                    .path_and_query("/api/experimental/sql")
                    .build()
                    .unwrap();
                let mut request = ClientRequestBuilder::new(uri.clone());
                for (k, v) in headers.iter() {
                    request =
                        request.with_header::<String, &str>(k.to_string(), v.to_str().unwrap());
                }
                let stream = make_ws_tls(&uri, configure);

                let (mut ws, _resp) = tungstenite::client(request, stream).unwrap();

                ws.send(Message::Text(serde_json::to_string(&auth).unwrap().into()))
                    .unwrap();

                ws.send(Message::Text(
                    r#"{"query": "SELECT pg_catalog.current_user()"}"#.into(),
                ))
                .unwrap();

                // Only supports reading a single row.
                fn assert_success_response(
                    ws: &mut tungstenite::WebSocket<impl Read + Write>,
                    mut expected_row_opt: Option<Vec<&str>>,
                    mut expected_tag_opt: Option<&str>,
                ) {
                    while expected_tag_opt.is_some() || expected_row_opt.is_some() {
                        let resp = ws.read().unwrap();
                        if let Message::Text(msg) = resp {
                            let msg: WebSocketResponse = serde_json::from_str(&msg).unwrap();
                            match (msg, &expected_row_opt, expected_tag_opt) {
                                (WebSocketResponse::Row(actual_row), Some(expected_row), _) => {
                                    assert_eq!(actual_row.len(), expected_row.len());
                                    for (actual_col, expected_col) in
                                        actual_row.into_iter().zip_eq(expected_row.iter())
                                    {
                                        assert_eq!(&actual_col.to_string(), expected_col);
                                    }
                                    expected_row_opt = None;
                                }
                                (
                                    WebSocketResponse::CommandComplete(actual_tag),
                                    _,
                                    Some(expected_tag),
                                ) => {
                                    assert_eq!(actual_tag, expected_tag);
                                    expected_tag_opt = None;
                                }
                                (_, _, _) => {}
                            }
                        } else {
                            panic!("unexpected: {resp}");
                        }
                    }
                }

                match assert {
                    Assert::Success => assert_success_response(
                        &mut ws,
                        Some(vec![
                            serde_json::to_string(user_reported_by_system)
                                .unwrap()
                                .as_str(),
                        ]),
                        Some("SELECT 1"),
                    ),
                    Assert::SuccessSuperuserCheck(is_superuser) => {
                        assert_success_response(
                            &mut ws,
                            Some(vec![
                                serde_json::to_string(user_reported_by_system)
                                    .unwrap()
                                    .as_str(),
                            ]),
                            Some("SELECT 1"),
                        );
                        ws.send(Message::Text(r#"{"query": "SHOW is_superuser"}"#.into()))
                            .unwrap();
                        let expected = if *is_superuser { "\"on\"" } else { "\"off\"" };
                        assert_success_response(&mut ws, Some(vec![expected]), Some("SELECT 1"));
                    }
                    Assert::Err(check) => {
                        let resp = ws.read().unwrap();
                        let (code, message) = match resp {
                            Message::Close(frame) => {
                                let frame = frame.unwrap();
                                (frame.code, frame.reason)
                            }
                            _ => panic!("unexpected: {resp}"),
                        };
                        check(code, message.to_string())
                    }
                    Assert::DbErr(_) => unreachable!(),
                }
            }
        }
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_auth_expiry() {
    // This function verifies that the background expiry refresh task runs. This
    // is done by starting a web server that awaits the refresh request, which the
    // test waits for.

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

    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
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
    let frontegg_user = "user@_.com";
    let frontegg_password = &format!("mzp_{client_id}{secret}");

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    let pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(frontegg_password)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    let ws_uri = Uri::builder()
        .scheme("wss")
        .authority(&*format!(
            "{}:{}",
            Ipv4Addr::LOCALHOST,
            server.http_local_addr().port()
        ))
        .path_and_query("/api/experimental/sql")
        .build()
        .unwrap();
    let ws_stream = make_ws_tls(&ws_uri, |b| Ok(b.set_verify(SslVerifyMode::NONE)));
    let (mut ws, _resp) =
        tungstenite::client(ClientRequestBuilder::new(ws_uri.clone()), ws_stream).unwrap();
    let ws_auth = WebSocketAuth::Basic {
        user: frontegg_user.to_string(),
        password: Password(frontegg_password.to_string()),
        options: BTreeMap::new(),
    };
    ws.send(Message::Text(
        serde_json::to_string(&ws_auth).unwrap().into(),
    ))
    .unwrap();

    assert_eq!(
        pg_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        frontegg_user
    );

    // Wait for a couple refreshes to happen.
    frontegg_server.wait_for_auth(EXPIRES_IN_SECS);
    frontegg_server.wait_for_auth(EXPIRES_IN_SECS);
    assert_eq!(
        pg_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        frontegg_user
    );

    // Disable responding to requests.
    frontegg_server.enable_auth.store(false, Ordering::Relaxed);
    frontegg_server.wait_for_auth(EXPIRES_IN_SECS);
    // Sleep until the expiry future should resolve.
    tokio::time::sleep(Duration::from_secs(EXPIRES_IN_SECS + 1)).await;
    assert!(
        pg_client
            .query_one("SELECT current_user", &[])
            .await
            .is_err()
    );
    let close = loop {
        if let Message::Close(frame) = ws.read().unwrap() {
            break frame;
        }
    };
    assert_eq!(close.unwrap().reason, "authentication expired");
}

#[allow(clippy::unit_arg)]
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_auth_base_require_tls_frontegg() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let password = Uuid::new_v4().to_string();
    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let initial_api_tokens = vec![ApiToken {
        client_id: client_id.clone(),
        secret: secret.clone(),
        description: None,
        created_at: Utc::now(),
    }];
    let system_password = Uuid::new_v4().to_string();
    let system_client_id = Uuid::new_v4();
    let system_secret = Uuid::new_v4();
    let system_initial_api_tokens = vec![ApiToken {
        client_id: system_client_id.clone(),
        secret: system_secret.clone(),
        description: None,
        created_at: Utc::now(),
    }];
    let service_user_client_id = Uuid::new_v4();
    let service_user_secret = Uuid::new_v4();
    let service_system_user_client_id = Uuid::new_v4();
    let service_system_user_secret = Uuid::new_v4();
    let users = BTreeMap::from([
        (
            "uSeR@_.com".to_string(),
            UserConfig {
                id: Uuid::new_v4(),
                email: "uSeR@_.com".to_string(),
                password,
                tenant_id,
                initial_api_tokens,
                roles: vec!["MaterializePlatform".to_string()],
                auth_provider: None,
                verified: None,
                metadata: None,
            },
        ),
        (
            SYSTEM_USER.name.to_string(),
            UserConfig {
                id: Uuid::new_v4(),
                email: SYSTEM_USER.name.to_string(),
                password: system_password,
                tenant_id,
                initial_api_tokens: system_initial_api_tokens,
                roles: vec!["MaterializePlatform".to_string()],
                auth_provider: None,
                verified: None,
                metadata: None,
            },
        ),
    ]);
    let tenant_api_tokens = BTreeMap::from([
        (
            ApiToken {
                client_id: service_user_client_id.clone(),
                secret: service_user_secret.clone(),
                description: None,
                created_at: Utc::now(),
            },
            TenantApiTokenConfig {
                tenant_id,
                roles: vec!["MaterializePlatform".to_string()],
                metadata: Some(ClaimMetadata {
                    user: Some("svc".into()),
                }),
                description: None,
                created_at: Utc::now(),
                created_by_user_id: client_id,
            },
        ),
        (
            ApiToken {
                client_id: service_system_user_client_id.clone(),
                secret: service_system_user_secret.clone(),
                description: None,
                created_at: Utc::now(),
            },
            TenantApiTokenConfig {
                tenant_id,
                roles: vec!["MaterializePlatform".to_string()],
                metadata: Some(ClaimMetadata {
                    user: Some("mz_system".into()),
                }),
                description: None,
                created_at: Utc::now(),
                created_by_user_id: client_id,
            },
        ),
    ]);
    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();
    let timestamp = Arc::new(Mutex::new(500_000));
    let now = {
        let timestamp = Arc::clone(&timestamp);
        NowFn::from(move || *timestamp.lock().unwrap())
    };
    let claims = Claims {
        exp: 1000,
        email: Some("uSeR@_.com".to_string()),
        iss: "frontegg-mock".to_string(),
        sub: Uuid::new_v4(),
        user_id: None,
        tenant_id,
        roles: Vec::new(),
        permissions: vec![REQUIRED_PERMISSION.to_string()],
        token_type: ClaimTokenType::UserToken,
        metadata: None,
        unknown_claims: Default::default(),
    };
    let frontegg_jwt = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
        &claims,
        &encoding_key,
    )
    .unwrap();
    let user_set_metadata_claims = Claims {
        metadata: Some(ClaimMetadata {
            user: Some("svc".into()),
        }),
        ..claims.clone()
    };
    let user_set_metadata_jwt = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
        &user_set_metadata_claims,
        &encoding_key,
    )
    .unwrap();
    let bad_tenant_claims = Claims {
        tenant_id: Uuid::new_v4(),
        ..claims.clone()
    };
    let bad_tenant_jwt = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
        &bad_tenant_claims,
        &encoding_key,
    )
    .unwrap();
    let expired_claims = Claims {
        exp: 0,
        ..claims.clone()
    };
    let expired_jwt = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
        &expired_claims,
        &encoding_key,
    )
    .unwrap();
    let service_system_user_claims = Claims {
        token_type: ClaimTokenType::TenantApiToken,
        email: None,
        metadata: Some(ClaimMetadata {
            user: Some("mz_system".into()),
        }),
        ..claims.clone()
    };
    let service_system_user_jwt = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
        &service_system_user_claims,
        &encoding_key,
    )
    .unwrap();
    let service_user_claims = Claims {
        token_type: ClaimTokenType::TenantApiToken,
        email: None,
        metadata: Some(ClaimMetadata {
            user: Some("svc".into()),
        }),
        ..claims.clone()
    };
    let service_user_jwt = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
        &service_user_claims,
        &encoding_key,
    )
    .unwrap();
    let bad_service_user_claims = Claims {
        token_type: ClaimTokenType::TenantApiToken,
        email: None,
        metadata: Some(ClaimMetadata {
            user: Some("svc@corp".into()),
        }),
        ..claims.clone()
    };
    let bad_service_user_jwt = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
        &bad_service_user_claims,
        &encoding_key,
    )
    .unwrap();
    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        tenant_api_tokens,
        None,
        now.clone(),
        1_000,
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
            now,
            refresh_drop_lru_size: DEFAULT_REFRESH_DROP_LRU_CACHE_SIZE,
            refresh_drop_factor: DEFAULT_REFRESH_DROP_FACTOR,
        },
        mz_frontegg_auth::Client::default(),
        &metrics_registry,
    );
    let frontegg_user = "uSeR@_.com";
    let frontegg_password = &format!("mzp_{client_id}{secret}");
    let frontegg_basic = Authorization::basic(frontegg_user, frontegg_password);
    let frontegg_header_basic = make_header(frontegg_basic);

    let frontegg_user_lowercase = frontegg_user.to_lowercase();
    let frontegg_basic_lowercase =
        Authorization::basic(&frontegg_user_lowercase, frontegg_password);
    let frontegg_header_basic_lowercase = make_header(frontegg_basic_lowercase);

    let frontegg_system_password = &format!("mzp_{system_client_id}{system_secret}");
    let frontegg_system_basic = Authorization::basic(&SYSTEM_USER.name, frontegg_system_password);
    let frontegg_system_header_basic = make_header(frontegg_system_basic);

    let frontegg_service_user_password =
        &format!("mzp_{service_user_client_id}{service_user_secret}");

    let frontegg_service_system_user_password =
        &format!("mzp_{service_system_user_client_id}{service_system_user_secret}");

    let no_headers = HeaderMap::new();

    // Test connecting to a server that requires TLS and uses Materialize Cloud for
    // authentication.
    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    run_tests(
        "TlsMode::Require, MzCloud",
        &server,
        &[
            TestCase::Ws {
                user_reported_by_system: frontegg_user,
                auth: &WebSocketAuth::Basic {
                    user: frontegg_user.to_string(),
                    password: Password(frontegg_password.to_string()),
                    options: BTreeMap::default(),
                },
                headers: &no_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            TestCase::Ws {
                user_reported_by_system: frontegg_user,
                auth: &WebSocketAuth::Bearer {
                    token: frontegg_jwt.clone(),
                    options: BTreeMap::default(),
                },
                headers: &no_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            TestCase::Ws {
                user_reported_by_system: frontegg_user,
                auth: &WebSocketAuth::Basic {
                    user: "bad user".to_string(),
                    password: Password(frontegg_password.to_string()),
                    options: BTreeMap::default(),
                },
                headers: &no_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, CloseCode::Protocol);
                    assert_eq!(message, "unauthorized");
                })),
            },
            // TLS with a password should succeed.
            TestCase::Pgwire {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                password: Some(Cow::Borrowed(frontegg_password)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            TestCase::Http {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &frontegg_header_basic,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Email comparisons should be case insensitive.
            TestCase::Pgwire {
                user_to_auth_as: &frontegg_user_lowercase,
                user_reported_by_system: frontegg_user,
                password: Some(Cow::Borrowed(frontegg_password)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            TestCase::Http {
                user_to_auth_as: &frontegg_user_lowercase,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &frontegg_header_basic_lowercase,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            TestCase::Ws {
                user_reported_by_system: frontegg_user,
                auth: &WebSocketAuth::Basic {
                    user: frontegg_user_lowercase.to_string(),
                    password: Password(frontegg_password.to_string()),
                    options: BTreeMap::default(),
                },
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
                headers: &no_headers,
            },
            // Password can be base64 encoded UUID bytes.
            TestCase::Pgwire {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                password: {
                    let mut buf = vec![];
                    buf.extend(client_id.as_bytes());
                    buf.extend(secret.as_bytes());
                    Some(Cow::Owned(format!("mzp_{}", URL_SAFE.encode(buf))))
                },
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Password can be base64 encoded UUID bytes without padding.
            TestCase::Pgwire {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                password: {
                    let mut buf = vec![];
                    buf.extend(client_id.as_bytes());
                    buf.extend(secret.as_bytes());
                    Some(Cow::Owned(format!("mzp_{}", URL_SAFE_NO_PAD.encode(buf))))
                },
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Password can include arbitrary special characters.
            TestCase::Pgwire {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                password: {
                    let mut password = frontegg_password.clone();
                    password.insert(10, '-');
                    password.insert_str(15, "@#!");
                    Some(Cow::Owned(password.clone()))
                },
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Bearer auth doesn't need the clientid or secret.
            TestCase::Http {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &make_header(Authorization::bearer(&frontegg_jwt).unwrap()),
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // No TLS fails.
            TestCase::Pgwire {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                password: Some(Cow::Borrowed(frontegg_password)),
                ssl_mode: SslMode::Disable,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(
                        *err.code(),
                        SqlState::SQLSERVER_REJECTED_ESTABLISHMENT_OF_SQLCONNECTION
                    );
                    assert_eq!(err.message(), "TLS encryption is required");
                })),
            },
            TestCase::Http {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTP,
                headers: &frontegg_header_basic,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: assert_http_rejected(),
            },
            // Wrong, but existing, username.
            TestCase::Pgwire {
                user_to_auth_as: "materialize",
                user_reported_by_system: "materialize",
                password: Some(Cow::Borrowed(frontegg_password)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "invalid password");
                    assert_eq!(*err.code(), SqlState::INVALID_PASSWORD);
                })),
            },
            TestCase::Http {
                user_to_auth_as: "materialize",
                user_reported_by_system: "materialize",
                scheme: Scheme::HTTPS,
                headers: &make_header(Authorization::basic("materialize", frontegg_password)),
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_eq!(message, "unauthorized");
                })),
            },
            // Wrong password.
            TestCase::Pgwire {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                password: Some(Cow::Borrowed("bad password")),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "invalid password");
                    assert_eq!(*err.code(), SqlState::INVALID_PASSWORD);
                })),
            },
            TestCase::Http {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &make_header(Authorization::basic(frontegg_user, "bad password")),
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_eq!(message, "unauthorized");
                })),
            },
            // Bad password prefix.
            TestCase::Pgwire {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                password: Some(Cow::Owned(format!("mznope_{client_id}{secret}"))),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "invalid password");
                    assert_eq!(*err.code(), SqlState::INVALID_PASSWORD);
                })),
            },
            TestCase::Http {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &make_header(Authorization::basic(
                    frontegg_user,
                    &format!("mznope_{client_id}{secret}"),
                )),
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_eq!(message, "unauthorized");
                })),
            },
            // No password.
            TestCase::Pgwire {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                password: None,
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "invalid password");
                    assert_eq!(*err.code(), SqlState::INVALID_PASSWORD);
                })),
            },
            TestCase::Http {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &no_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_eq!(message, "unauthorized");
                })),
            },
            // Bad auth scheme
            TestCase::Http {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &HeaderMap::from_iter(vec![(
                    AUTHORIZATION,
                    HeaderValue::from_static("Digest username=materialize"),
                )]),
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_eq!(message, "unauthorized");
                })),
            },
            // Bad tenant.
            TestCase::Http {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &make_header(Authorization::bearer(&bad_tenant_jwt).unwrap()),
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_eq!(message, "unauthorized");
                })),
            },
            // Expired.
            TestCase::Http {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &make_header(Authorization::bearer(&expired_jwt).unwrap()),
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_eq!(message, "unauthorized");
                })),
            },
            // Valid service users.
            TestCase::Http {
                user_to_auth_as: "svc",
                user_reported_by_system: "svc",
                scheme: Scheme::HTTPS,
                headers: &make_header(Authorization::bearer(&service_user_jwt).unwrap()),
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            TestCase::Pgwire {
                user_to_auth_as: "svc",
                user_reported_by_system: "svc",
                password: Some(Cow::Borrowed(frontegg_service_user_password)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Service users are ignored in user tokens.
            TestCase::Http {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &make_header(Authorization::bearer(&user_set_metadata_jwt).unwrap()),
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Service user using email address is rejected.
            TestCase::Http {
                user_to_auth_as: "svc@corp",
                user_reported_by_system: "svc@corp",
                scheme: Scheme::HTTPS,
                headers: &make_header(Authorization::bearer(&bad_service_user_jwt).unwrap()),
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_eq!(message, "unauthorized");
                })),
            },
            // Service user using invalid case is rejected.
            TestCase::Pgwire {
                user_to_auth_as: "sVc",
                user_reported_by_system: "svc",
                password: Some(Cow::Borrowed(frontegg_service_user_password)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "invalid password");
                    assert_eq!(*err.code(), SqlState::INVALID_PASSWORD);
                })),
            },
            // System user cannot login via external ports.
            TestCase::Pgwire {
                user_to_auth_as: &*SYSTEM_USER.name,
                user_reported_by_system: &*SYSTEM_USER.name,
                password: Some(Cow::Borrowed(frontegg_system_password)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|err| {
                    assert_contains!(
                        err.to_string_with_causes(),
                        "unauthorized login to user 'mz_system'"
                    );
                })),
            },
            TestCase::Http {
                user_to_auth_as: &*SYSTEM_USER.name,
                user_reported_by_system: &*SYSTEM_USER.name,
                scheme: Scheme::HTTPS,
                headers: &frontegg_system_header_basic,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_contains!(message, "unauthorized");
                })),
            },
            TestCase::Ws {
                user_reported_by_system: frontegg_user,
                auth: &WebSocketAuth::Basic {
                    user: (&*SYSTEM_USER.name).into(),
                    password: Password(frontegg_system_password.to_string()),
                    options: BTreeMap::default(),
                },
                headers: &no_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, CloseCode::Protocol);
                    assert_eq!(message, "unauthorized");
                })),
            },
            TestCase::Pgwire {
                user_to_auth_as: &*SYSTEM_USER.name,
                user_reported_by_system: &*SYSTEM_USER.name,
                password: Some(Cow::Borrowed(frontegg_service_system_user_password)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|err| {
                    assert_contains!(
                        err.to_string_with_causes(),
                        "unauthorized login to user 'mz_system'"
                    );
                })),
            },
            TestCase::Http {
                user_to_auth_as: &*SYSTEM_USER.name,
                user_reported_by_system: &*SYSTEM_USER.name,
                scheme: Scheme::HTTPS,
                headers: &make_header(Authorization::bearer(&service_system_user_jwt).unwrap()),
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_contains!(message, "unauthorized");
                })),
            },
            TestCase::Ws {
                user_reported_by_system: frontegg_user,
                auth: &WebSocketAuth::Basic {
                    user: (&*SYSTEM_USER.name).into(),
                    password: Password(frontegg_service_system_user_password.to_string()),
                    options: BTreeMap::default(),
                },
                headers: &no_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, CloseCode::Protocol);
                    assert_eq!(message, "unauthorized");
                })),
            },
            // Public role cannot login.
            TestCase::Pgwire {
                user_to_auth_as: PUBLIC_ROLE_NAME.as_str(),
                user_reported_by_system: PUBLIC_ROLE_NAME.as_str(),
                password: Some(Cow::Borrowed(frontegg_system_password)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|err| {
                    assert_contains!(
                        err.to_string_with_causes(),
                        "unauthorized login to user 'PUBLIC'"
                    );
                })),
            },
            TestCase::Http {
                user_to_auth_as: PUBLIC_ROLE_NAME.as_str(),
                user_reported_by_system: PUBLIC_ROLE_NAME.as_str(),
                scheme: Scheme::HTTPS,
                headers: &frontegg_system_header_basic,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_contains!(message, "unauthorized");
                })),
            },
            TestCase::Ws {
                user_reported_by_system: frontegg_user,
                auth: &WebSocketAuth::Basic {
                    user: (PUBLIC_ROLE_NAME.as_str()).into(),
                    password: Password(frontegg_system_password.to_string()),
                    options: BTreeMap::default(),
                },
                headers: &no_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, CloseCode::Protocol);
                    assert_eq!(message, "unauthorized");
                })),
            },
        ],
    )
    .await;
}

/// Tests OIDC authentication with TLS required.
///
/// This test verifies that users can authenticate using OIDC tokens
/// over TLS connections
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_auth_base_require_tls_oidc() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    let encoding_key = String::from_utf8(ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();

    let kid = "test-key-1".to_string();
    let oidc_server = OidcMockServer::start(
        None,
        encoding_key,
        kid,
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let oidc_user = "user@example.com";
    let issuer = oidc_server.issuer.clone();
    let jwt_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            ..Default::default()
        },
    );
    let expired_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            exp: Some(0),
            ..Default::default()
        },
    );
    let wrong_user_token = oidc_server.generate_jwt(
        "other@example.com",
        GenerateJwtOptions {
            ..Default::default()
        },
    );
    let wrong_issuer_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            issuer: Some("https://wrong-issuer.com"),
            ..Default::default()
        },
    );

    let oidc_bearer = Authorization::bearer(&jwt_token).unwrap();
    let oidc_header_bearer = make_header(oidc_bearer);

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(
            Some(oidc_server.issuer),
            Some("sub".to_string()),
            None,
            None,
        )
        .start()
        .await;

    run_tests(
        "TlsMode::Require, OIDC",
        &server,
        &[
            // TLS with valid JWT should succeed.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&jwt_token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // HTTP with Bearer auth should succeed.
            TestCase::Http {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                scheme: Scheme::HTTPS,
                headers: &oidc_header_bearer,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Ws with bearer token should succeed.
            TestCase::Ws {
                user_reported_by_system: oidc_user,
                auth: &WebSocketAuth::Bearer {
                    token: jwt_token.clone(),
                    options: BTreeMap::default(),
                },
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
                headers: &HeaderMap::new(),
            },
            // No TLS should fail when server requires it.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&jwt_token)),
                ssl_mode: SslMode::Disable,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(
                        *err.code(),
                        SqlState::SQLSERVER_REJECTED_ESTABLISHMENT_OF_SQLCONNECTION
                    );
                    assert_eq!(err.message(), "TLS encryption is required");
                })),
            },
            // HTTP without TLS should be rejected.
            TestCase::Http {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                scheme: Scheme::HTTP,
                headers: &oidc_header_bearer,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: assert_http_rejected(),
            },
            // Invalid JWT should fail.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(
                    "eyJhbGciOiJSUzI1NiIsImtpZCI6InRlc3Qta2V5LTEifQ.eyJzdWIiOiJ1c2VyQGV4YW1wbGUuY29tIn0.invalidsig",
                )),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "failed to validate JWT");
                    assert_eq!(*err.code(), SqlState::INVALID_AUTHORIZATION_SPECIFICATION);
                })),
            },
            // Expired JWT should fail.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&expired_token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "authentication credentials have expired");
                    assert_eq!(*err.code(), SqlState::INVALID_AUTHORIZATION_SPECIFICATION);
                })),
            },
            // JWT for wrong user should fail.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&wrong_user_token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "wrong user");
                    assert_eq!(*err.code(), SqlState::INVALID_AUTHORIZATION_SPECIFICATION);
                })),
            },
            // JWT with wrong issuer should fail.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&wrong_issuer_token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "invalid issuer");
                    assert_eq!(*err.code(), SqlState::INVALID_AUTHORIZATION_SPECIFICATION);
                    assert_contains!(
                        err.detail().unwrap(),
                        format!("Expected issuer \"{issuer}\" in the JWT.")
                    );
                })),
            },
        ],
    )
    .await;
}

/// Tests OIDC audience validation.
///
/// This test verifies that when an audience is configured, only JWTs with
/// matching `aud` claims are accepted.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_auth_oidc_audience_validation() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    let encoding_key = String::from_utf8(ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();

    let kid = "test-key-1".to_string();
    let oidc_server = OidcMockServer::start(
        None,
        encoding_key,
        kid,
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let expected_audiences = vec!["app-client-1".to_string(), "app-client-2".to_string()];

    let oidc_user = "user@example.com";
    // Token with all expected audiences
    let valid_all_aud_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            aud: Some(AudClaim::Multiple(expected_audiences.clone())),
            ..Default::default()
        },
    );

    // Token with at least one of the expected audiences
    let valid_one_aud_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            aud: Some(AudClaim::Single(expected_audiences[0].clone())),
            ..Default::default()
        },
    );
    // Token with the wrong audience
    let wrong_aud_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            aud: Some(AudClaim::Single("wrong-app".to_string())),
            ..Default::default()
        },
    );
    // Token with no audience
    let no_aud_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            ..Default::default()
        },
    );

    let wrong_aud_headers = make_header(Authorization::bearer(&wrong_aud_token).unwrap());
    let no_aud_headers = make_header(Authorization::bearer(&no_aud_token).unwrap());

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(
            Some(oidc_server.issuer),
            Some("sub".to_string()),
            Some(expected_audiences.clone()),
            None,
        )
        .start()
        .await;

    run_tests(
        "OIDC Audience Validation",
        &server,
        &[
            // JWT that contains all expected audiences should succeed.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&valid_all_aud_token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // JWT with at least one of the expected audiences should succeed.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&valid_one_aud_token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // JWT with no expected audiences should fail.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&wrong_aud_token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "invalid audience");
                    assert_eq!(*err.code(), SqlState::INVALID_AUTHORIZATION_SPECIFICATION);
                    assert_contains!(
                        err.detail().unwrap(),
                        format!("Expected one of audiences {:?}", &expected_audiences)
                    );
                })),
            },
            // HTTP variant of the wrong-audience case: the response body
            // should be the sanitized `OidcError::Display` so the console
            // can render it on the login page.
            TestCase::Http {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                scheme: Scheme::HTTPS,
                headers: &wrong_aud_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_eq!(message, "invalid audience");
                })),
            },
            // JWT with no audience should fail when audience is required.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&no_aud_token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "invalid audience");
                    assert_eq!(*err.code(), SqlState::INVALID_AUTHORIZATION_SPECIFICATION);
                })),
            },
            // HTTP variant of the no-audience case.
            TestCase::Http {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                scheme: Scheme::HTTPS,
                headers: &no_aud_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_eq!(message, "invalid audience");
                })),
            },
        ],
    )
    .await;
}

/// Tests OIDC where we don't validate the audience claim.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_auth_oidc_audience_optional() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    let encoding_key = String::from_utf8(ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();

    let kid = "test-key-1".to_string();
    let oidc_server = OidcMockServer::start(
        None,
        encoding_key,
        kid,
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let oidc_user = "user@example.com";
    // Token with no audience
    let no_aud_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            ..Default::default()
        },
    );

    // Token with any audience
    let valid_aud_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            aud: Some(AudClaim::Multiple(vec!["my-app-client-id".to_string()])),
            ..Default::default()
        },
    );

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(
            Some(oidc_server.issuer),
            Some("sub".to_string()),
            None,
            None,
        )
        .start()
        .await;

    run_tests(
        "OIDC no audience validation",
        &server,
        &[
            // JWT with no audience should succeed.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&no_aud_token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // JWT with any audience should succeed.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&valid_aud_token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
        ],
    )
    .await;
}

/// Tests password authentication when OIDC system parameters are also configured.
///
/// The harness `with_password_auth` call configures the SQL listener as
/// `AuthenticatorKind::Password` even though OIDC issuer/claim system params are
/// set; this test verifies that password auth still works in that combined
/// configuration.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
async fn test_auth_oidc_password_fallback() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let encoding_key = String::from_utf8(ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let kid = "test-key-1".to_string();
    let oidc_server = OidcMockServer::start(
        None,
        encoding_key,
        kid,
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let oidc_user = "user@example.com";
    let user_password = "secure_password";

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(
            Some(oidc_server.issuer),
            Some("sub".to_string()),
            None,
            Some(Password("mz_system_password".to_owned())),
        )
        .start()
        .await;

    let admin_client = server
        .connect()
        .user("mz_system")
        .password("mz_system_password")
        .ssl_mode(SslMode::Require)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();
    admin_client
        .batch_execute(&format!(
            "CREATE ROLE \"{}\" LOGIN PASSWORD '{}'",
            oidc_user, user_password
        ))
        .await
        .unwrap();

    let oidc_header_basic = make_header(Authorization::basic(oidc_user, user_password));

    run_tests(
        "Password auth with OIDC params configured",
        &server,
        &[
            // SQL Password auth should work when password isn't a JWT.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(user_password)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Invalid password should fail
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed("wrong_password")),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "invalid password");
                    assert_eq!(*err.code(), SqlState::INVALID_PASSWORD);
                })),
            },
            // HTTP with basic username/password should use password authentication
            TestCase::Http {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                scheme: Scheme::HTTPS,
                headers: &oidc_header_basic,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Ws with basic username/password should use password authentication
            TestCase::Ws {
                user_reported_by_system: oidc_user,
                auth: &WebSocketAuth::Basic {
                    user: oidc_user.to_string(),
                    password: Password(user_password.to_string()),
                    options: BTreeMap::default(),
                },
                headers: &HeaderMap::new(),
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
        ],
    )
    .await;
}

/// This test verifies that OIDC authentication correctly respects
/// runtime changes to the oidc_issuer and oidc_audience system parameters.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
async fn test_auth_oidc_issuer_and_audience_switch() {
    let ca1 = Ca::new_root("test ca 1").unwrap();
    let (server_cert, server_key) = ca1
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    // Start first OIDC server
    let encoding_key1 = String::from_utf8(ca1.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let oidc_server1 = OidcMockServer::start(
        None,
        encoding_key1,
        "key-1".to_string(),
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    // Start second OIDC server
    let encoding_key2 = String::from_utf8(ca1.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let oidc_server2 = OidcMockServer::start(
        None,
        encoding_key2,
        "key-2".to_string(),
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let oidc_user = "user@example.com";
    let audience1 = "app-client-1";
    let audience2 = "app-client-2";

    // Generate tokens from each server
    let token1 = oidc_server1.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            aud: Some(AudClaim::Single(audience1.to_string())),
            ..Default::default()
        },
    );
    let token2 = oidc_server2.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            aud: Some(AudClaim::Single(audience2.to_string())),
            ..Default::default()
        },
    );

    // Start test server configured with first OIDC server
    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(
            Some(oidc_server1.issuer.clone()),
            Some("sub".to_string()),
            Some(vec![audience1.to_string()]),
            None,
        )
        .start()
        .await;

    let admin_client = server.connect().internal().await.unwrap();

    let make_tls = || {
        make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        }))
    };

    // Verify authentication works with first OIDC server's token
    println!("Testing: first OIDC server token should succeed");
    let client1 = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(oidc_user)
        .password(&token1)
        .with_tls(make_tls())
        .await;
    assert!(
        client1.is_ok(),
        "Should authenticate with first OIDC server: {:?}",
        client1.err()
    );

    // Verify authentication fails with second OIDC server's token (wrong issuer)
    println!("Testing: second OIDC server token should fail before switch");
    let client2_before = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(oidc_user)
        .password(&token2)
        .with_tls(make_tls())
        .await;
    assert!(
        client2_before.is_err(),
        "Should fail with second OIDC server before switch"
    );

    // Switch to second OIDC server
    println!("Switching OIDC configuration to second server");
    admin_client
        .batch_execute(&format!(
            "ALTER SYSTEM SET oidc_issuer = '{}'",
            oidc_server2.issuer
        ))
        .await
        .unwrap();
    admin_client
        .batch_execute(&format!(
            "ALTER SYSTEM SET oidc_audience = '[\"{}\"]'",
            audience2
        ))
        .await
        .unwrap();

    // Verify authentication now works with second OIDC server's token
    println!("Testing: second OIDC server token should succeed after switch");
    let client2_after = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(oidc_user)
        .password(&token2)
        .with_tls(make_tls())
        .await;
    assert!(
        client2_after.is_ok(),
        "Should authenticate with second OIDC server after switch: {:?}",
        client2_after.err()
    );

    // Verify authentication now fails with first OIDC server's token
    println!("Testing: first OIDC server token should fail after switch");
    let client1_after = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(oidc_user)
        .password(&token1)
        .with_tls(make_tls())
        .await;
    assert!(
        client1_after.is_err(),
        "Should fail with first OIDC server after switch"
    );
}

/// This test verifies that changing the OIDC authentication claim causes a new user
/// to be created. With claim "sub", the sub value is used as the username. After
/// switching to "email", the same token authenticates as the email value instead,
/// creating a distinct new user.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
async fn test_auth_oidc_authentication_claim_switch() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    let encoding_key = String::from_utf8(ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let oidc_server = OidcMockServer::start(
        None,
        encoding_key,
        "key-1".to_string(),
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let sub_user = "sub-user-123";
    let email_user = "user@example.com";

    // Generate a token that carries both a "sub" claim and an "email" claim.
    let token = oidc_server.generate_jwt(
        sub_user,
        GenerateJwtOptions {
            extra_claims: Some(BTreeMap::from([(
                "email".to_string(),
                serde_json::Value::String(email_user.to_string()),
            )])),
            ..Default::default()
        },
    );

    // Start server using "sub" as the authentication claim.
    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(
            Some(oidc_server.issuer.clone()),
            Some("sub".to_string()),
            None,
            None,
        )
        .start()
        .await;

    let admin_client = server.connect().internal().await.unwrap();

    // "sub" claim — user is created as sub_user.
    run_tests(
        "OIDC Authentication Claim Switch - sub claim",
        &server,
        &[TestCase::Pgwire {
            user_to_auth_as: sub_user,
            user_reported_by_system: sub_user,
            password: Some(Cow::Borrowed(&token)),
            ssl_mode: SslMode::Require,
            options: None,
            configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
            assert: Assert::Success,
        }],
    )
    .await;

    // Switch authentication claim to "email".
    admin_client
        .batch_execute("ALTER SYSTEM SET oidc_authentication_claim = 'email'")
        .await
        .unwrap();

    // "email" claim — the same token now authenticates as email_user,
    // which is a new, distinct user identity.
    run_tests(
        "OIDC Authentication Claim Switch - email claim",
        &server,
        &[TestCase::Pgwire {
            user_to_auth_as: email_user,
            user_reported_by_system: email_user,
            password: Some(Cow::Borrowed(&token)),
            ssl_mode: SslMode::Require,
            options: None,
            configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
            assert: Assert::Success,
        }],
    )
    .await;
}

/// This test verifies that we return an error when the OIDC issuer is not set.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)]
async fn test_auth_oidc_required_issuer() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    let encoding_key = String::from_utf8(ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();

    let kid = "test-key-1".to_string();
    let oidc_server = OidcMockServer::start(
        None,
        encoding_key,
        kid,
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let oidc_user = "user@example.com";

    let token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            ..Default::default()
        },
    );

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(None, Some("sub".to_string()), None, None)
        .start()
        .await;

    run_tests(
        "OIDC Issuer Validation",
        &server,
        &[
            // JWT with no issuer should fail.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "OIDC issuer is not configured");
                    assert_eq!(*err.code(), SqlState::INVALID_AUTHORIZATION_SPECIFICATION);
                    assert_eq!(
                        err.hint(),
                        Some("Configure the OIDC issuer using the oidc_issuer system variable.")
                    );
                })),
            },
        ],
    )
    .await;
}

/// This test verifies that we return an error when the OIDC authentication claim is not set.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)]
async fn test_auth_oidc_no_matching_authentication_claim() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    let encoding_key = String::from_utf8(ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();

    let kid = "test-key-1".to_string();
    let oidc_server = OidcMockServer::start(
        None,
        encoding_key,
        kid,
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let oidc_user = "user@example.com";
    let invalid_claim = "invalid_claim";
    let token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            ..Default::default()
        },
    );

    let token_headers = make_header(Authorization::bearer(&token).unwrap());

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(
            Some(oidc_server.issuer),
            Some(invalid_claim.to_string()),
            None,
            None,
        )
        .start()
        .await;

    run_tests(
        "OIDC Issuer Validation",
        &server,
        &[
            // JWT with no claim 'invalid_claim' should fail.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(
                        err.message(),
                        "no matching authentication claim found in the JWT"
                    );
                    assert_eq!(*err.code(), SqlState::INVALID_AUTHORIZATION_SPECIFICATION);
                    assert_eq!(
                        err.detail(),
                        Some(
                            format!(
                                "Expected authentication claim \"{}\" in the JWT.",
                                invalid_claim
                            )
                            .as_str()
                        )
                    );
                })),
            },
            // HTTP variant: response body should be the sanitized
            // `OidcError::Display` for the no-matching-claim error.
            TestCase::Http {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                scheme: Scheme::HTTPS,
                headers: &token_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_eq!(message, "no matching authentication claim found in the JWT");
                })),
            },
        ],
    )
    .await;
}

/// Tests OIDC authentication when the issuer's JWKS endpoint is unreachable.
///
/// This verifies that when the issuer is configured and the JWT issuer matches,
/// but the OIDC provider cannot be reached, authentication fails with an
/// appropriate error.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)]
async fn test_auth_oidc_fetch_error() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    let encoding_key = String::from_utf8(ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let kid = "test-key-1".to_string();
    let oidc_server = OidcMockServer::start(
        None,
        encoding_key,
        kid,
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let oidc_user = "user@example.com";
    // Point the issuer at a loopback port that is guaranteed to refuse
    // connections instead of at the mock server's just-freed ephemeral port.
    // Under high test parallelism (`--test-threads=48`) the OS could reassign
    // that freed port to another OIDC test's mock server before environmentd
    // performed the discovery fetch. environmentd would then fetch a valid JWKS
    // for the shared `kid` ("test-key-1") from the wrong server and fail JWT
    // signature validation, so this assertion intermittently saw "failed to
    // validate JWT" instead of the expected fetch error. Port 1 is privileged
    // and is never bound by the ephemeral-port mock servers, so it cannot be
    // hijacked.
    let unreachable_issuer = "http://127.0.0.1:1";

    // Mint a validly-signed JWT whose issuer matches the (unreachable)
    // configured issuer. The mock server is only needed to sign the token; the
    // discovery fetch fails before the signature or issuer is ever checked.
    let jwt_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            issuer: Some(unreachable_issuer),
            ..Default::default()
        },
    );

    // The mock server has served its purpose; shut it down.
    oidc_server.handle.abort_and_wait().await;

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(
            Some(unreachable_issuer.to_string()),
            Some("sub".to_string()),
            None,
            None,
        )
        .start()
        .await;

    run_tests(
        "OIDC Fetch Error",
        &server,
        &[
            // The issuer matches but the OIDC server is down, so JWKS fetch fails.
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&jwt_token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "failed to fetch OIDC provider configuration");
                    assert_eq!(*err.code(), SqlState::INVALID_AUTHORIZATION_SPECIFICATION);
                })),
            },
        ],
    )
    .await;
}

#[allow(clippy::unit_arg)]
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_auth_base_disable_tls() {
    let no_headers = HeaderMap::new();

    // Test TLS modes with a server that does not support TLS.
    let server = test_util::TestHarness::default().start().await;
    run_tests(
        "TlsMode::Disable",
        &server,
        &[
            // Explicitly disabling TLS should succeed.
            TestCase::Pgwire {
                user_to_auth_as: "materialize",
                user_reported_by_system: "materialize",
                password: None,
                ssl_mode: SslMode::Disable,
                options: None,
                configure: Box::new(|_| Ok(())),
                assert: Assert::Success,
            },
            TestCase::Http {
                user_to_auth_as: &*HTTP_DEFAULT_USER.name,
                user_reported_by_system: &*HTTP_DEFAULT_USER.name,
                scheme: Scheme::HTTP,
                headers: &no_headers,
                configure: Box::new(|_| Ok(())),
                assert: Assert::Success,
            },
            // Preferring TLS should fall back to no TLS.
            TestCase::Pgwire {
                user_to_auth_as: "materialize",
                user_reported_by_system: "materialize",
                password: None,
                ssl_mode: SslMode::Prefer,
                options: None,
                configure: Box::new(|_| Ok(())),
                assert: Assert::Success,
            },
            // Requiring TLS should fail.
            TestCase::Pgwire {
                user_to_auth_as: "materialize",
                user_reported_by_system: "materialize",
                password: None,
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|_| Ok(())),
                assert: Assert::Err(Box::new(|err| {
                    assert_eq!(
                        err.to_string_with_causes(),
                        "error performing TLS handshake: server does not support TLS",
                    )
                })),
            },
            TestCase::Http {
                user_to_auth_as: &*HTTP_DEFAULT_USER.name,
                user_reported_by_system: &*HTTP_DEFAULT_USER.name,
                scheme: Scheme::HTTPS,
                headers: &no_headers,
                configure: Box::new(|_| Ok(())),
                assert: Assert::Err(Box::new(|code, message| {
                    // Connecting to an HTTP server via HTTPS does not yield
                    // a graceful error message. This could plausibly change
                    // due to OpenSSL or Hyper refactorings.
                    assert_none!(code);
                    assert_contains!(message, "wrong version number");
                })),
            },
            // System user cannot login via external ports.
            TestCase::Pgwire {
                user_to_auth_as: &*SYSTEM_USER.name,
                user_reported_by_system: &*SYSTEM_USER.name,
                password: None,
                ssl_mode: SslMode::Disable,
                options: None,
                configure: Box::new(|_| Ok(())),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_contains!(
                        err.to_string_with_causes(),
                        "unauthorized login to user 'mz_system'"
                    );
                })),
            },
        ],
    )
    .await;
}

#[allow(clippy::unit_arg)]
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_auth_base_require_tls() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let frontegg_user = "uSeR@_.com";
    let frontegg_password = &format!("mzp_{client_id}{secret}");
    let frontegg_basic = Authorization::basic(frontegg_user, frontegg_password);
    let frontegg_header_basic = make_header(frontegg_basic);

    let no_headers = HeaderMap::new();

    // Test TLS modes with a server that requires TLS.
    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .start()
        .await;

    run_tests(
        "TlsMode::Require",
        &server,
        &[
            // Non-existent role will be created.
            TestCase::Pgwire {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                password: Some(Cow::Borrowed(frontegg_password)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Test that specifies a username/password in the mzcloud header should use the username
            TestCase::Http {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &frontegg_header_basic,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Test that has no headers should use the default user
            TestCase::Http {
                user_to_auth_as: &*HTTP_DEFAULT_USER.name,
                user_reported_by_system: &*HTTP_DEFAULT_USER.name,
                scheme: Scheme::HTTPS,
                headers: &no_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Disabling TLS should fail.
            TestCase::Pgwire {
                user_to_auth_as: "materialize",
                user_reported_by_system: "materialize",
                password: None,
                ssl_mode: SslMode::Disable,
                options: None,
                configure: Box::new(|_| Ok(())),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(
                        *err.code(),
                        SqlState::SQLSERVER_REJECTED_ESTABLISHMENT_OF_SQLCONNECTION
                    );
                    assert_eq!(err.message(), "TLS encryption is required");
                })),
            },
            TestCase::Http {
                user_to_auth_as: &*HTTP_DEFAULT_USER.name,
                user_reported_by_system: &*HTTP_DEFAULT_USER.name,
                scheme: Scheme::HTTP,
                headers: &no_headers,
                configure: Box::new(|_| Ok(())),
                assert: assert_http_rejected(),
            },
            // Preferring TLS should succeed.
            TestCase::Pgwire {
                user_to_auth_as: "materialize",
                user_reported_by_system: "materialize",
                password: None,
                ssl_mode: SslMode::Prefer,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // Requiring TLS should succeed.
            TestCase::Pgwire {
                user_to_auth_as: "materialize",
                user_reported_by_system: "materialize",
                password: None,
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            TestCase::Http {
                user_to_auth_as: &*HTTP_DEFAULT_USER.name,
                user_reported_by_system: &*HTTP_DEFAULT_USER.name,
                scheme: Scheme::HTTPS,
                headers: &no_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            // System user cannot login via external ports.
            TestCase::Pgwire {
                user_to_auth_as: &*SYSTEM_USER.name,
                user_reported_by_system: &*SYSTEM_USER.name,
                password: None,
                ssl_mode: SslMode::Prefer,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_contains!(
                        err.to_string_with_causes(),
                        "unauthorized login to user 'mz_system'"
                    );
                })),
            },
        ],
    )
    .await;
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_auth_intermediate_ca_no_intermediary() {
    // Create a CA, an intermediate CA, and a server key pair signed by the
    // intermediate CA.
    let ca = Ca::new_root("test ca").unwrap();
    let intermediate_ca = ca.request_ca("intermediary").unwrap();
    let (server_cert, server_key) = intermediate_ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    // When the server presents only its own certificate, without the
    // intermediary, the client should fail to verify the chain.
    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .start()
        .await;

    run_tests(
        "TlsMode::Require",
        &server,
        &[
            TestCase::Pgwire {
                user_to_auth_as: "materialize",
                user_reported_by_system: "materialize",
                password: None,
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| b.set_ca_file(ca.ca_cert_path())),
                assert: Assert::Err(Box::new(|err| {
                    assert_contains!(
                        err.to_string_with_causes(),
                        "unable to get local issuer certificate"
                    );
                })),
            },
            TestCase::Http {
                user_to_auth_as: &*HTTP_DEFAULT_USER.name,
                user_reported_by_system: &*HTTP_DEFAULT_USER.name,
                scheme: Scheme::HTTPS,
                headers: &HeaderMap::new(),
                configure: Box::new(|b| b.set_ca_file(ca.ca_cert_path())),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_none!(code);
                    assert_contains!(message, "unable to get local issuer certificate");
                })),
            },
        ],
    )
    .await;
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_auth_intermediate_ca() {
    // Create a CA, an intermediate CA, and a server key pair signed by the
    // intermediate CA.
    let ca = Ca::new_root("test ca").unwrap();
    let intermediate_ca = ca.request_ca("intermediary").unwrap();
    let (server_cert, server_key) = intermediate_ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    // Create a certificate chain bundle that contains the server's certificate
    // and the intermediate CA's certificate.
    let server_cert_chain = {
        let path = intermediate_ca.dir.path().join("server.chain.crt");
        let mut buf = vec![];
        File::open(server_cert)
            .unwrap()
            .read_to_end(&mut buf)
            .unwrap();
        File::open(intermediate_ca.ca_cert_path())
            .unwrap()
            .read_to_end(&mut buf)
            .unwrap();
        fs::write(&path, buf).unwrap();
        path
    };

    // When the server is configured to present the entire certificate chain,
    // the client should be able to verify the chain even though it only knows
    // about the root CA.
    let server = test_util::TestHarness::default()
        .with_tls(server_cert_chain, server_key)
        .start()
        .await;

    run_tests(
        "TlsMode::Require",
        &server,
        &[
            TestCase::Pgwire {
                user_to_auth_as: "materialize",
                user_reported_by_system: "materialize",
                password: None,
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| b.set_ca_file(ca.ca_cert_path())),
                assert: Assert::Success,
            },
            TestCase::Http {
                user_to_auth_as: &*HTTP_DEFAULT_USER.name,
                user_reported_by_system: &*HTTP_DEFAULT_USER.name,
                scheme: Scheme::HTTPS,
                headers: &HeaderMap::new(),
                configure: Box::new(|b| b.set_ca_file(ca.ca_cert_path())),
                assert: Assert::Success,
            },
        ],
    )
    .await;
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_auth_admin_non_superuser() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let password = Uuid::new_v4().to_string();
    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let admin_password = Uuid::new_v4().to_string();
    let admin_client_id = Uuid::new_v4();
    let admin_secret = Uuid::new_v4();

    let frontegg_user = "user@_.com";
    let admin_frontegg_user = "admin@_.com";
    let created_at = Utc::now();

    let admin_role = "MaterializePlatformAdmin";

    let users = BTreeMap::from([
        (
            frontegg_user.to_string(),
            UserConfig {
                id: Uuid::new_v4(),
                email: frontegg_user.to_string(),
                password,
                tenant_id,
                initial_api_tokens: vec![ApiToken {
                    client_id,
                    secret,
                    description: None,
                    created_at,
                }],
                roles: vec!["MaterializePlatform".to_string()],
                auth_provider: None,
                verified: None,
                metadata: None,
            },
        ),
        (
            admin_frontegg_user.to_string(),
            UserConfig {
                id: Uuid::new_v4(),
                email: admin_frontegg_user.to_string(),
                password: admin_password,
                tenant_id,
                initial_api_tokens: vec![ApiToken {
                    client_id: admin_client_id,
                    secret: admin_secret,
                    description: None,
                    created_at: Utc::now(),
                }],
                roles: vec![admin_role.to_string()],
                auth_provider: None,
                verified: None,
                metadata: None,
            },
        ),
    ]);
    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();
    let now = SYSTEM_TIME.clone();

    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        now.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
        None,
        None,
    )
    .await
    .unwrap();

    let password_prefix = "mzp_";
    let frontegg_auth = FronteggAuthentication::new(
        FronteggConfig {
            admin_api_token_url: frontegg_server.auth_api_token_url(),
            decoding_key: DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap(),
            tenant_id: Some(tenant_id),
            now,
            refresh_drop_lru_size: DEFAULT_REFRESH_DROP_LRU_CACHE_SIZE,
            refresh_drop_factor: DEFAULT_REFRESH_DROP_FACTOR,
        },
        mz_frontegg_auth::Client::default(),
        &metrics_registry,
    );

    let frontegg_password = &format!("{password_prefix}{client_id}{secret}");
    let frontegg_basic = Authorization::basic(frontegg_user, frontegg_password);
    let frontegg_header_basic = make_header(frontegg_basic);

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    run_tests(
        "Non-superuser",
        &server,
        &[
            TestCase::Pgwire {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                password: Some(Cow::Borrowed(frontegg_password)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::SuccessSuperuserCheck(false),
            },
            TestCase::Http {
                user_to_auth_as: frontegg_user,
                user_reported_by_system: frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &frontegg_header_basic,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::SuccessSuperuserCheck(false),
            },
            TestCase::Ws {
                user_reported_by_system: frontegg_user,
                auth: &WebSocketAuth::Basic {
                    user: frontegg_user.to_string(),
                    password: Password(frontegg_password.to_string()),
                    options: BTreeMap::default(),
                },
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::SuccessSuperuserCheck(false),
                headers: &HeaderMap::new(),
            },
        ],
    )
    .await;
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_auth_required_permission() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let admin_role = "mzadmin";
    let member_role = "member";
    let billing_role = "billing";

    // (user, role, client_id, secret)
    let accounts = [
        ("member@_.com", member_role),
        ("billing@_.com", billing_role),
        ("admin@_.com", admin_role),
    ]
    .map(|(user, role)| (user, role, Uuid::new_v4(), Uuid::new_v4()));
    let users = accounts
        .iter()
        .map(|(user, role, client_id, secret)| {
            (
                user.to_string(),
                UserConfig {
                    id: Uuid::new_v4(),
                    email: user.to_string(),
                    password: Uuid::new_v4().to_string(),
                    tenant_id,
                    initial_api_tokens: vec![ApiToken {
                        client_id: *client_id,
                        secret: *secret,
                        description: None,
                        created_at: Utc::now(),
                    }],
                    roles: vec![role.to_string()],
                    auth_provider: None,
                    verified: None,
                    metadata: None,
                },
            )
        })
        .collect();
    // The billing role carries an unrelated permission, so its rejection hinges on
    // `REQUIRED_PERMISSION` specifically.
    let role_permissions = BTreeMap::from([
        (
            admin_role.to_string(),
            vec![
                REQUIRED_PERMISSION.to_string(),
                SUPERUSER_PERMISSION.to_string(),
            ],
        ),
        (
            member_role.to_string(),
            vec![REQUIRED_PERMISSION.to_string()],
        ),
        (
            billing_role.to_string(),
            vec!["materialize.invoice.read".to_string()],
        ),
    ]);
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();
    let now = SYSTEM_TIME.clone();

    let frontegg_server = FronteggMockServer::start(
        None,
        "frontegg-mock".to_owned(),
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        Some(role_permissions),
        now.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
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
            now,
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

    for (user, role, client_id, secret) in accounts {
        let password = format!("mzp_{client_id}{secret}");
        let headers = make_header(Authorization::basic(user, &password));
        let ws_auth = WebSocketAuth::Basic {
            user: user.to_string(),
            password: Password(password.clone()),
            options: BTreeMap::new(),
        };
        let superuser = role == admin_role;
        let rejected = role == billing_role;
        run_tests(
            role,
            &server,
            &[
                TestCase::Pgwire {
                    user_to_auth_as: user,
                    user_reported_by_system: user,
                    password: Some(Cow::Borrowed(&password)),
                    ssl_mode: SslMode::Require,
                    options: None,
                    configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                    assert: if rejected {
                        Assert::DbErr(Box::new(|err| {
                            assert_eq!(err.message(), "invalid password");
                            assert_eq!(*err.code(), SqlState::INVALID_PASSWORD);
                        }))
                    } else {
                        Assert::SuccessSuperuserCheck(superuser)
                    },
                },
                TestCase::Http {
                    user_to_auth_as: user,
                    user_reported_by_system: user,
                    scheme: Scheme::HTTPS,
                    headers: &headers,
                    configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                    assert: if rejected {
                        Assert::Err(Box::new(|code, message| {
                            assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                            assert_eq!(message, "unauthorized");
                        }))
                    } else {
                        Assert::SuccessSuperuserCheck(superuser)
                    },
                },
                TestCase::Ws {
                    user_reported_by_system: user,
                    auth: &ws_auth,
                    headers: &HeaderMap::new(),
                    configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                    assert: if rejected {
                        Assert::Err(Box::new(|code, message| {
                            assert_eq!(code, CloseCode::Protocol);
                            assert_eq!(message, "unauthorized");
                        }))
                    } else {
                        Assert::SuccessSuperuserCheck(superuser)
                    },
                },
            ],
        )
        .await;
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_auth_admin_superuser() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let password = Uuid::new_v4().to_string();
    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let admin_password = Uuid::new_v4().to_string();
    let admin_client_id = Uuid::new_v4();
    let admin_secret = Uuid::new_v4();

    let frontegg_user = "user@_.com";
    let admin_frontegg_user = "admin@_.com";
    let created_at = Utc::now();

    let admin_role = "MaterializePlatformAdmin";

    let users = BTreeMap::from([
        (
            frontegg_user.to_string(),
            UserConfig {
                id: Uuid::new_v4(),
                email: frontegg_user.to_string(),
                password,
                tenant_id,
                initial_api_tokens: vec![ApiToken {
                    client_id,
                    secret,
                    description: None,
                    created_at,
                }],
                roles: vec!["MaterializePlatform".to_string()],
                auth_provider: None,
                verified: None,
                metadata: None,
            },
        ),
        (
            admin_frontegg_user.to_string(),
            UserConfig {
                id: Uuid::new_v4(),
                email: admin_frontegg_user.to_string(),
                password: admin_password,
                tenant_id,
                initial_api_tokens: vec![ApiToken {
                    client_id: admin_client_id,
                    secret: admin_secret,
                    description: None,
                    created_at: Utc::now(),
                }],
                roles: vec![admin_role.to_string()],
                auth_provider: None,
                verified: None,
                metadata: None,
            },
        ),
    ]);
    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();
    let now = SYSTEM_TIME.clone();

    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        now.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
        None,
        None,
    )
    .await
    .unwrap();

    let password_prefix = "mzp_";
    let frontegg_auth = FronteggAuthentication::new(
        FronteggConfig {
            admin_api_token_url: frontegg_server.auth_api_token_url(),
            decoding_key: DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap(),
            tenant_id: Some(tenant_id),
            now,
            refresh_drop_lru_size: DEFAULT_REFRESH_DROP_LRU_CACHE_SIZE,
            refresh_drop_factor: DEFAULT_REFRESH_DROP_FACTOR,
        },
        mz_frontegg_auth::Client::default(),
        &metrics_registry,
    );

    let admin_frontegg_password = &format!("{password_prefix}{admin_client_id}{admin_secret}");
    let admin_frontegg_basic = Authorization::basic(admin_frontegg_user, admin_frontegg_password);
    let admin_frontegg_header_basic = make_header(admin_frontegg_basic);

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    run_tests(
        "Superuser",
        &server,
        &[
            TestCase::Pgwire {
                user_to_auth_as: admin_frontegg_user,
                user_reported_by_system: admin_frontegg_user,
                password: Some(Cow::Borrowed(admin_frontegg_password)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::SuccessSuperuserCheck(true),
            },
            TestCase::Http {
                user_to_auth_as: admin_frontegg_user,
                user_reported_by_system: admin_frontegg_user,
                scheme: Scheme::HTTPS,
                headers: &admin_frontegg_header_basic,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::SuccessSuperuserCheck(true),
            },
            TestCase::Ws {
                user_reported_by_system: admin_frontegg_user,
                auth: &WebSocketAuth::Basic {
                    user: admin_frontegg_user.to_string(),
                    password: Password(admin_frontegg_password.to_string()),
                    options: BTreeMap::default(),
                },
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::SuccessSuperuserCheck(true),
                headers: &HeaderMap::new(),
            },
        ],
    )
    .await;
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_auth_admin_superuser_revoked() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let password = Uuid::new_v4().to_string();
    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let admin_password = Uuid::new_v4().to_string();
    let admin_client_id = Uuid::new_v4();
    let admin_secret = Uuid::new_v4();

    let frontegg_user = "user@_.com";
    let admin_frontegg_user = "admin@_.com";
    let created_at = Utc::now();

    let admin_role = "MaterializePlatformAdmin";

    let users = BTreeMap::from([
        (
            frontegg_user.to_string(),
            UserConfig {
                id: Uuid::new_v4(),
                email: frontegg_user.to_string(),
                password,
                tenant_id,
                initial_api_tokens: vec![ApiToken {
                    client_id,
                    secret,
                    description: None,
                    created_at,
                }],
                roles: vec!["MaterializePlatform".to_string()],
                auth_provider: None,
                verified: None,
                metadata: None,
            },
        ),
        (
            admin_frontegg_user.to_string(),
            UserConfig {
                id: Uuid::new_v4(),
                email: admin_frontegg_user.to_string(),
                password: admin_password,
                tenant_id,
                initial_api_tokens: vec![ApiToken {
                    client_id: admin_client_id,
                    secret: admin_secret,
                    description: None,
                    created_at: Utc::now(),
                }],
                roles: vec![admin_role.to_string()],
                auth_provider: None,
                verified: None,
                metadata: None,
            },
        ),
    ]);
    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();
    let now = SYSTEM_TIME.clone();

    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        now.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
        None,
        None,
    )
    .await
    .unwrap();

    let password_prefix = "mzp_";
    let frontegg_auth = FronteggAuthentication::new(
        FronteggConfig {
            admin_api_token_url: frontegg_server.auth_api_token_url(),
            decoding_key: DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap(),
            tenant_id: Some(tenant_id),
            now,
            refresh_drop_lru_size: DEFAULT_REFRESH_DROP_LRU_CACHE_SIZE,
            refresh_drop_factor: DEFAULT_REFRESH_DROP_FACTOR,
        },
        mz_frontegg_auth::Client::default(),
        &metrics_registry,
    );

    let frontegg_password = &format!("{password_prefix}{client_id}{secret}");

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    let pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(frontegg_password)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    assert_eq!(
        pg_client
            .query_one("SHOW is_superuser", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        "off"
    );

    frontegg_server
        .role_updates_tx
        .send((frontegg_user.to_string(), vec![admin_role.to_string()]))
        .unwrap();
    frontegg_server.wait_for_auth(EXPIRES_IN_SECS);

    assert_eq!(
        pg_client
            .query_one("SHOW is_superuser", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        "on"
    );

    frontegg_server
        .role_updates_tx
        .send((
            frontegg_user.to_string(),
            vec!["MaterializePlatform".to_string()],
        ))
        .unwrap();
    frontegg_server.wait_for_auth(EXPIRES_IN_SECS);

    assert_eq!(
        pg_client
            .query_one("SHOW is_superuser", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        "off"
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_auth_deduplication() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let password = Uuid::new_v4().to_string();
    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let created_at = Utc::now();

    let frontegg_user = "user@_.com";

    let users = BTreeMap::from([(
        frontegg_user.to_string(),
        UserConfig {
            id: Uuid::new_v4(),
            email: frontegg_user.to_string(),
            password,
            tenant_id,
            initial_api_tokens: vec![ApiToken {
                client_id,
                secret,
                description: None,
                created_at,
            }],
            roles: vec!["MaterializePlatform".to_string()],
            auth_provider: None,
            verified: None,
            metadata: None,
        },
    )]);
    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();
    let now = SYSTEM_TIME.clone();

    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        now.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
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
    let frontegg_user = "user@_.com";
    let frontegg_password = &format!("mzp_{client_id}{secret}");

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 0);

    let pg_client_1_fut = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(frontegg_password)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .into_future();

    let pg_client_2_fut = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(frontegg_password)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .into_future();

    let (client_1_result, client_2_result) =
        futures::future::join(pg_client_1_fut, pg_client_2_fut).await;
    let pg_client_1 = client_1_result.unwrap();
    let pg_client_2 = client_2_result.unwrap();

    // We should have de-duplicated the request and only actually sent 1.
    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 1);

    let frontegg_user_client_1 = pg_client_1
        .query_one("SELECT current_user", &[])
        .await
        .unwrap()
        .get::<_, String>(0);
    assert_eq!(frontegg_user_client_1, frontegg_user);

    let frontegg_user_client_2 = pg_client_2
        .query_one("SELECT current_user", &[])
        .await
        .unwrap()
        .get::<_, String>(0);
    assert_eq!(frontegg_user_client_2, frontegg_user);

    // Wait for a refresh to occur.
    frontegg_server.wait_for_auth(10);
    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 2);

    // Our metrics should reflect we attached to a pending session.
    let metrics = server.metrics_registry.gather();
    let mut metrics: Vec<_> = metrics
        .into_iter()
        .filter(|family| family.name() == "mz_auth_session_request_count")
        .collect();
    assert_eq!(metrics.len(), 1);
    let metric = metrics.pop().unwrap();

    let metrics = metric.get_metric();
    assert_eq!(metrics.len(), 2);

    let metric = &metrics[0];
    assert_eq!(metric.get_counter().value(), 1.0);
    let labels = metric.get_label();
    assert_eq!(labels.len(), 1);
    let reason_1 = labels[0].value().to_string();

    let metric = &metrics[1];
    assert_eq!(metric.get_counter().value(), 1.0);
    let labels = metric.get_label();
    assert_eq!(labels.len(), 1);
    let reason_2 = labels[0].value().to_string();

    // One reason should indicate a new session, while the other indicates joining an existing session.
    assert_ne!(reason_1, reason_2);

    // Both clients should still be queryable.
    let frontegg_user_client_1_post_refresh = pg_client_1
        .query_one("SELECT current_user", &[])
        .await
        .unwrap()
        .get::<_, String>(0);
    assert_eq!(frontegg_user_client_1_post_refresh, frontegg_user);

    let frontegg_user_client_2_post_refresh = pg_client_2
        .query_one("SELECT current_user", &[])
        .await
        .unwrap()
        .get::<_, String>(0);
    assert_eq!(frontegg_user_client_2_post_refresh, frontegg_user);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_refresh_task_metrics() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let password = Uuid::new_v4().to_string();
    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let created_at = Utc::now();

    let frontegg_user = "user@_.com";

    let users = BTreeMap::from([(
        frontegg_user.to_string(),
        UserConfig {
            id: Uuid::new_v4(),
            email: frontegg_user.to_string(),
            password,
            tenant_id,
            initial_api_tokens: vec![ApiToken {
                client_id,
                secret,
                description: None,
                created_at,
            }],
            roles: vec!["MaterializePlatform".to_string()],
            auth_provider: None,
            verified: None,
            metadata: None,
        },
    )]);
    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();
    let now = SYSTEM_TIME.clone();

    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        now.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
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
    let frontegg_user = "user@_.com";
    let frontegg_password = &format!("mzp_{client_id}{secret}");

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "log_filter".to_string(),
            "mz_frontegg_auth=debug,info".to_string(),
        )
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    let pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(frontegg_password)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    assert_eq!(
        pg_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        frontegg_user
    );

    // Make sure our guage indicates there is one refresh task running.
    let metrics = server.metrics_registry.gather();
    let mut metrics: Vec<_> = metrics
        .into_iter()
        .filter(|family| family.name() == "mz_auth_refresh_tasks_active")
        .collect();
    assert_eq!(metrics.len(), 1);
    let metric = metrics.pop().unwrap();
    let metric = &metric.get_metric()[0];
    assert_eq!(metric.get_gauge().value(), 1.0);

    drop(pg_client);

    // The refresh task won't shut down until the auth has expired, so we need to wait for that to
    // occur.
    sleep(Duration::from_secs(EXPIRES_IN_SECS)).await;

    // Client is dropped, auth has expired, we should not have any refresh tasks running.
    let metrics = server.metrics_registry.gather();
    let mut metrics: Vec<_> = metrics
        .into_iter()
        .filter(|family| family.name() == "mz_auth_refresh_tasks_active")
        .collect();

    let metric = metrics.pop().unwrap();
    let metric = &metric.get_metric()[0];

    let guage_value = metric.get_gauge().value();
    assert_eq!(guage_value, 0.0);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_superuser_can_alter_cluster() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let password = Uuid::new_v4().to_string();
    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let admin_password = Uuid::new_v4().to_string();
    let admin_client_id = Uuid::new_v4();
    let admin_secret = Uuid::new_v4();
    let created_at = Utc::now();

    let frontegg_user = "user@_.com";
    let admin_frontegg_user = "admin@_.com";

    let admin_role = "MaterializePlatformAdmin";

    let users = BTreeMap::from([
        (
            frontegg_user.to_string(),
            UserConfig {
                id: Uuid::new_v4(),
                email: frontegg_user.to_string(),
                password,
                tenant_id,
                initial_api_tokens: vec![ApiToken {
                    client_id,
                    secret,
                    description: None,
                    created_at,
                }],
                roles: vec!["MaterializePlatform".to_string()],
                auth_provider: None,
                verified: None,
                metadata: None,
            },
        ),
        (
            admin_frontegg_user.to_string(),
            UserConfig {
                id: Uuid::new_v4(),
                email: admin_frontegg_user.to_string(),
                password: admin_password.clone(),
                tenant_id,
                initial_api_tokens: vec![ApiToken {
                    client_id: admin_client_id,
                    secret: admin_secret,
                    description: None,
                    created_at: Utc::now(),
                }],
                roles: vec![admin_role.to_string()],
                auth_provider: None,
                verified: None,
                metadata: None,
            },
        ),
    ]);
    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();
    let now = SYSTEM_TIME.clone();

    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        now.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
        None,
        None,
    )
    .await
    .unwrap();

    let password_prefix = "mzp_";
    let frontegg_auth = FronteggAuthentication::new(
        FronteggConfig {
            admin_api_token_url: frontegg_server.auth_api_token_url(),
            decoding_key: DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap(),
            tenant_id: Some(tenant_id),
            now,
            refresh_drop_lru_size: DEFAULT_REFRESH_DROP_LRU_CACHE_SIZE,
            refresh_drop_factor: DEFAULT_REFRESH_DROP_FACTOR,
        },
        mz_frontegg_auth::Client::default(),
        &metrics_registry,
    );

    let admin_frontegg_password = format!("{password_prefix}{admin_client_id}{admin_secret}");
    let frontegg_user_password = format!("{password_prefix}{client_id}{secret}");

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    let tls = make_pg_tls(|b| Ok(b.set_verify(SslVerifyMode::NONE)));
    let superuser = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(admin_frontegg_user)
        .password(&admin_frontegg_password)
        .with_tls(tls.clone())
        .await
        .unwrap();

    let default_cluster = superuser
        .query_one("SHOW cluster", &[])
        .await
        .unwrap()
        .get::<_, String>(0);
    assert_eq!(default_cluster, "quickstart");

    // External admins should be able to modify the system default cluster.
    superuser
        .execute("ALTER SYSTEM SET cluster TO foo_bar", &[])
        .await
        .unwrap();

    // New system defaults only take effect for new sessions.
    let regular_user = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(&frontegg_user_password)
        .with_tls(tls)
        .await
        .unwrap();

    let new_default_cluster = regular_user
        .query_one("SHOW cluster", &[])
        .await
        .unwrap()
        .get::<_, String>(0);
    assert_eq!(new_default_cluster, "foo_bar");
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_refresh_dropped_session() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let password = Uuid::new_v4().to_string();
    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let created_at = Utc::now();

    let frontegg_user = "user@_.com";

    let users = BTreeMap::from([(
        frontegg_user.to_string(),
        UserConfig {
            id: Uuid::new_v4(),
            email: frontegg_user.to_string(),
            password,
            tenant_id,
            initial_api_tokens: vec![ApiToken {
                client_id,
                secret,
                description: None,
                created_at,
            }],
            roles: vec!["MaterializePlatform".to_string()],
            auth_provider: None,
            verified: None,
            metadata: None,
        },
    )]);
    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();
    let now = SYSTEM_TIME.clone();

    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        now.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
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
            // Make the refresh window very large so it's easy to test.
            refresh_drop_factor: 1.0,
        },
        mz_frontegg_auth::Client::default(),
        &metrics_registry,
    );
    let frontegg_user = "user@_.com";
    let frontegg_password = &format!("mzp_{client_id}{secret}");

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "log_filter".to_string(),
            "mz_frontegg_auth=debug,info".to_string(),
        )
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 0);

    // Connect once.
    let pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(frontegg_password)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    assert_eq!(
        pg_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        frontegg_user
    );
    drop(pg_client);

    // We should have a single authentication request.
    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 1);

    // Wait for the token to expire.
    sleep(Duration::from_secs(EXPIRES_IN_SECS + 5)).await;

    // Check that our metrics indicate we're refreshing because of a recent drop.
    let metrics = server.metrics_registry.gather();
    let mut metrics: Vec<_> = metrics
        .into_iter()
        .filter(|family| family.name() == "mz_auth_session_refresh_count")
        .collect();
    assert_eq!(metrics.len(), 1);
    let metric = metrics.pop().unwrap();
    let metric = &metric.get_metric()[0];
    assert_eq!(metric.get_counter().value(), 1.0);

    let labels = metric.get_label();
    assert_eq!(
        (labels[0].name(), labels[0].value()),
        ("outstanding_receivers", "false")
    );
    assert_eq!(
        (labels[1].name(), labels[1].value()),
        ("recent_drop", "true")
    );

    // We should have automatically refreshed the token, even though there are not any active
    // handles!
    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 2);

    // Start a second session.
    let pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(frontegg_password)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    assert_eq!(
        pg_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        frontegg_user
    );

    // We should not have issued another auth request, because we should have attached to the
    // pre-emptively refreshed session.
    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 2);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_refresh_dropped_session_lru() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let mut users: BTreeMap<String, UserConfig> = BTreeMap::new();

    let mut make_user = |email: &str| -> (Uuid, Uuid) {
        let password = Uuid::new_v4().to_string();
        let client_id = Uuid::new_v4();
        let secret = Uuid::new_v4();
        let created_at = Utc::now();

        let user = UserConfig {
            id: Uuid::new_v4(),
            email: email.to_string(),
            password,
            tenant_id,
            initial_api_tokens: vec![ApiToken {
                client_id,
                secret,
                description: None,
                created_at,
            }],
            roles: vec!["MaterializePlatform".to_string()],
            auth_provider: None,
            verified: None,
            metadata: None,
        };
        users.insert(email.to_string(), user);

        (client_id, secret)
    };

    let user_a = "user_a@_.com";
    let (client_id_a, secret_a) = make_user(user_a);
    let password_a = &format!("mzp_{client_id_a}{secret_a}");

    let user_b = "user_b@_.com";
    let (client_id_b, secret_b) = make_user(user_b);
    let password_b = &format!("mzp_{client_id_b}{secret_b}");

    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();
    let now = SYSTEM_TIME.clone();

    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        now.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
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
            // Make the refresh LRU cache very small, and the window size very large so it's easy
            // to test.
            refresh_drop_lru_size: NonZeroUsize::new(1).expect("known non-zero"),
            refresh_drop_factor: 1.0,
        },
        mz_frontegg_auth::Client::default(),
        &metrics_registry,
    );

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "log_filter".to_string(),
            "mz_frontegg_auth=debug,info".to_string(),
        )
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 0);

    // Connect with user_a.
    let pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(user_a)
        .password(password_a)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    assert_eq!(
        pg_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        user_a
    );
    drop(pg_client);

    // Connect with user_b.
    let pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(user_b)
        .password(password_b)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    assert_eq!(
        pg_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        user_b
    );
    drop(pg_client);

    // We should have a single authentication request.
    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 2);

    // Wait for the token to expire.
    sleep(Duration::from_secs(EXPIRES_IN_SECS + 5)).await;

    // We should have refreshed one auth session, but not both.
    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 3);

    // We should be able to reconnect with user_b without incurring another auth request, its
    // session should have been refreshed.
    let pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(user_b)
        .password(password_b)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    assert_eq!(
        pg_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        user_b
    );
    // Re-connecting as `user_b` should not result in another auth request.
    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 3);
    drop(pg_client);

    let pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(user_a)
        .password(password_a)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    assert_eq!(
        pg_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        user_a
    );
    // Re-connecting with user_a should cause another auth request because we won't have an active
    // session, since its drop time was pushed out of the LRU.
    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 4);
    drop(pg_client);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_transient_auth_failures() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let password = Uuid::new_v4().to_string();
    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let created_at = Utc::now();

    let frontegg_user = "user@_.com";

    let users = BTreeMap::from([(
        frontegg_user.to_string(),
        UserConfig {
            id: Uuid::new_v4(),
            email: frontegg_user.to_string(),
            password,
            tenant_id,
            initial_api_tokens: vec![ApiToken {
                client_id,
                secret,
                description: None,
                created_at,
            }],
            roles: vec!["MaterializePlatform".to_string()],
            auth_provider: None,
            verified: None,
            metadata: None,
        },
    )]);
    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();
    let now = SYSTEM_TIME.clone();

    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        now.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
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
    let frontegg_user = "user@_.com";
    let frontegg_password = &format!("mzp_{client_id}{secret}");

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "log_filter".to_string(),
            "mz_frontegg_auth=debug,info".to_string(),
        )
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    // Disable auth.
    frontegg_server.enable_auth.store(false, Ordering::Relaxed);

    // Try connecting once, we should fail.
    let result = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(frontegg_password)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await;
    assert_err!(result);

    // Re-enable auth.
    frontegg_server.enable_auth.store(true, Ordering::Relaxed);

    let pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(frontegg_password)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    assert_eq!(
        pg_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        frontegg_user
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_transient_auth_failure_on_refresh() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let password = Uuid::new_v4().to_string();
    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let created_at = Utc::now();

    let frontegg_user = "user@_.com";

    let users = BTreeMap::from([(
        frontegg_user.to_string(),
        UserConfig {
            id: Uuid::new_v4(),
            email: frontegg_user.to_string(),
            password,
            tenant_id,
            initial_api_tokens: vec![ApiToken {
                client_id,
                secret,
                description: None,
                created_at,
            }],
            roles: vec!["MaterializePlatform".to_string()],
            auth_provider: None,
            verified: None,
            metadata: None,
        },
    )]);
    let issuer = "frontegg-mock".to_owned();
    let encoding_key =
        EncodingKey::from_rsa_pem(&ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let decoding_key = DecodingKey::from_rsa_pem(&ca.pkey.public_key_to_pem().unwrap()).unwrap();
    let now = SYSTEM_TIME.clone();

    let frontegg_server = FronteggMockServer::start(
        None,
        issuer,
        encoding_key,
        decoding_key,
        users,
        BTreeMap::new(),
        None,
        now.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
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
    let frontegg_user = "user@_.com";
    let frontegg_password = &format!("mzp_{client_id}{secret}");

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "log_filter".to_string(),
            "mz_frontegg_auth=debug,info".to_string(),
        )
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    // Connect once.
    let pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(frontegg_password)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    assert_eq!(
        pg_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        frontegg_user
    );
    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 1);

    // Disable auth.
    frontegg_server.enable_auth.store(false, Ordering::Relaxed);

    // Wait for refresh to occur.
    frontegg_server.wait_for_auth(EXPIRES_IN_SECS);
    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 2);

    // Our client should have been closed since auth refresh failed.
    assert_err!(pg_client.query_one("SELECT 1", &[]).await);

    // Re-enable auth.
    frontegg_server.enable_auth.store(true, Ordering::Relaxed);

    // We should be able to reconnect.
    let pg_client2 = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(frontegg_password)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();
    assert_ok!(pg_client2.query_one("SELECT 1", &[]).await);
    assert_eq!(*frontegg_server.auth_requests.lock().unwrap(), 3);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_password_auth() {
    let metrics_registry = MetricsRegistry::new();

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "log_filter".to_string(),
            "mz_frontegg_auth=debug,info".to_string(),
        )
        .with_system_parameter_default("enable_password_auth".to_string(), "true".to_string())
        .with_password_auth(Password("mz_system_password".to_owned()))
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    let mz_system_client = server
        .connect()
        .no_tls()
        .user("mz_system")
        .password("mz_system_password")
        .await
        .unwrap();

    mz_system_client
        .execute("ALTER SYSTEM SET scram_iterations to 9999", &[])
        .await
        .unwrap();

    mz_system_client
        .execute("CREATE ROLE foo WITH LOGIN PASSWORD 'bar'", &[])
        .await
        .unwrap();

    let external_client = server
        .connect()
        .no_tls()
        .user("foo")
        .password("bar")
        .await
        .unwrap();

    assert_eq!(
        external_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        "foo"
    );

    assert_eq!(
        external_client
            .query_one("SELECT mz_is_superuser()", &[])
            .await
            .unwrap()
            .get::<_, bool>(0),
        false
    );

    // Validate hash iterations.
    // change the iteratoins, ensure that login works
    // from the prior role and a new role
    mz_system_client
        .execute("ALTER SYSTEM SET scram_iterations to 9998", &[])
        .await
        .unwrap();

    mz_system_client
        .execute("CREATE ROLE foo_2 WITH LOGIN PASSWORD 'bar'", &[])
        .await
        .unwrap();

    server
        .connect()
        .no_tls()
        .user("foo")
        .password("bar")
        .await
        .unwrap();

    server
        .connect()
        .no_tls()
        .user("foo_2")
        .password("bar")
        .await
        .unwrap();
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_sasl_auth() {
    let metrics_registry = MetricsRegistry::new();

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "log_filter".to_string(),
            "mz_frontegg_auth=debug,info".to_string(),
        )
        .with_system_parameter_default("enable_password_auth".to_string(), "true".to_string())
        .with_sasl_scram_auth(Password("mz_system_password".to_owned()))
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    let mz_system_client = server
        .connect()
        .no_tls()
        .user("mz_system")
        .password("mz_system_password")
        .await
        .unwrap();
    mz_system_client
        .execute("CREATE ROLE foo WITH LOGIN PASSWORD 'bar'", &[])
        .await
        .unwrap();

    let external_client = server
        .connect()
        .no_tls()
        .user("foo")
        .password("bar")
        .await
        .unwrap();

    assert_eq!(
        external_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        "foo"
    );

    assert_eq!(
        external_client
            .query_one("SELECT mz_is_superuser()", &[])
            .await
            .unwrap()
            .get::<_, bool>(0),
        false
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_sasl_auth_failure() {
    let metrics_registry = MetricsRegistry::new();

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "log_filter".to_string(),
            "mz_frontegg_auth=debug,info".to_string(),
        )
        .with_system_parameter_default("enable_password_auth".to_string(), "true".to_string())
        .with_sasl_scram_auth(Password("mz_system_password".to_owned()))
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    let mz_system_client = server
        .connect()
        .no_tls()
        .user("mz_system")
        .password("mz_system_password")
        .await
        .unwrap();
    mz_system_client
        .execute("CREATE ROLE foo WITH LOGIN PASSWORD 'bar'", &[])
        .await
        .unwrap();

    let external_client = server
        .connect()
        .no_tls()
        .user("foo")
        .password("wrong_password")
        .await;
    assert_err!(external_client);

    let external_client = server
        .connect()
        .no_tls()
        .user("no_user")
        .password("wrong_password")
        .await;

    assert_err!(external_client);
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_password_auth_superuser() {
    let metrics_registry = MetricsRegistry::new();

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "log_filter".to_string(),
            "mz_frontegg_auth=debug,info".to_string(),
        )
        .with_system_parameter_default("enable_password_auth".to_string(), "true".to_string())
        .with_password_auth(Password("password".to_owned()))
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    let mz_system_client = server
        .connect()
        .no_tls()
        .user("mz_system")
        .password("password")
        .await
        .unwrap();
    mz_system_client
        .execute("CREATE ROLE foo WITH LOGIN SUPERUSER PASSWORD 'bar'", &[])
        .await
        .unwrap();

    let external_client = server
        .connect()
        .no_tls()
        .user("foo")
        .password("bar")
        .await
        .unwrap();

    assert_eq!(
        external_client
            .query_one("SELECT current_user", &[])
            .await
            .unwrap()
            .get::<_, String>(0),
        "foo"
    );

    assert_eq!(
        external_client
            .query_one("SELECT mz_is_superuser()", &[])
            .await
            .unwrap()
            .get::<_, bool>(0),
        true
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_password_auth_alter_role() {
    let metrics_registry = MetricsRegistry::new();

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "log_filter".to_string(),
            "mz_frontegg_auth=debug,info".to_string(),
        )
        .with_system_parameter_default("enable_password_auth".to_string(), "true".to_string())
        .with_password_auth(Password("mz_system_password".to_owned()))
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    let mz_system_client = server
        .connect()
        .no_tls()
        .user("mz_system")
        .password("mz_system_password")
        .await
        .unwrap();
    mz_system_client
        .execute("CREATE ROLE foo WITH LOGIN PASSWORD 'bar'", &[])
        .await
        .unwrap();

    {
        let external_client = server
            .connect()
            .no_tls()
            .user("foo")
            .password("bar")
            .await
            .unwrap();

        assert_eq!(
            external_client
                .query_one("SELECT current_user", &[])
                .await
                .unwrap()
                .get::<_, String>(0),
            "foo"
        );

        assert_eq!(
            external_client
                .query_one("SELECT mz_is_superuser()", &[])
                .await
                .unwrap()
                .get::<_, bool>(0),
            false
        );
    }

    mz_system_client
        .execute("ALTER ROLE foo WITH SUPERUSER PASSWORD 'baz'", &[])
        .await
        .unwrap();

    {
        let external_client = server
            .connect()
            .no_tls()
            .user("foo")
            .password("baz")
            .await
            .unwrap();

        assert_eq!(
            external_client
                .query_one("SELECT current_user", &[])
                .await
                .unwrap()
                .get::<_, String>(0),
            "foo"
        );

        assert_eq!(
            external_client
                .query_one("SELECT mz_is_superuser()", &[])
                .await
                .unwrap()
                .get::<_, bool>(0),
            true
        );
    }

    mz_system_client
        .execute("ALTER ROLE foo WITH SUPERUSER PASSWORD NULL", &[])
        .await
        .unwrap();

    {
        assert_err!(server.connect().no_tls().user("foo").password("baz").await);
    }

    mz_system_client
        .execute("ALTER ROLE foo WITH SUPERUSER PASSWORD 'baz'", &[])
        .await
        .unwrap();

    {
        let external_client = server
            .connect()
            .no_tls()
            .user("foo")
            .password("baz")
            .await
            .unwrap();

        assert_eq!(
            external_client
                .query_one("SELECT current_user", &[])
                .await
                .unwrap()
                .get::<_, String>(0),
            "foo"
        );

        assert_eq!(
            external_client
                .query_one("SELECT mz_is_superuser()", &[])
                .await
                .unwrap()
                .get::<_, bool>(0),
            true
        );
    }
    mz_system_client
        .execute("ALTER ROLE foo WITH NOLOGIN", &[])
        .await
        .unwrap();

    {
        assert_err!(server.connect().no_tls().user("foo").password("baz").await);
    }
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_password_auth_http() {
    let metrics_registry = MetricsRegistry::new();

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "log_filter".to_string(),
            "mz_frontegg_auth=debug,info".to_string(),
        )
        .with_system_parameter_default("enable_password_auth".to_string(), "true".to_string())
        .with_password_auth(Password("mz_system_password".to_owned()))
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    let ws_url: Uri = format!("ws://{}/api/experimental/sql", server.http_local_addr())
        .parse()
        .unwrap();
    let login_url: Uri = format!("http://{}/api/login", server.http_local_addr())
        .parse()
        .unwrap();
    let http_url: Uri = format!("http://{}/api/sql", server.http_local_addr())
        .parse()
        .unwrap();

    let query = r#"{"query":"SELECT current_user"}"#;
    let ws_options_msg = Message::Text(r#"{"options": {}}"#.to_owned().into());

    let http_client = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(10))
        .build_http();

    // Should fail due to not being logged in.
    assert_eq!(
        http_client
            .request(
                Request::post(http_url.clone())
                    .header("Content-Type", "application/json",)
                    .body(query.to_owned())
                    .unwrap()
            )
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    // Should fail due to not being logged in.
    let ws_request = ClientRequestBuilder::new(ws_url.clone());
    let (mut ws, _resp) = tungstenite::connect(ws_request).unwrap();
    ws.send(ws_options_msg.clone()).unwrap();
    assert_eq!(
        ws.read().unwrap(),
        Message::Close(Some(CloseFrame {
            code: CloseCode::Protocol,
            reason: Utf8Bytes::from_static("unauthorized")
        })),
    );

    // Login. Subsequent requests should be work.
    let login_response = http_client
        .request(
            Request::post(login_url)
                .header("Content-Type", "application/json")
                .body(r#"{"username":"mz_system","password":"mz_system_password"}"#.to_owned())
                .unwrap(),
        )
        .await
        .unwrap();

    // We need to manually add the cookie header to the tungstenite request.
    let session_cookie = login_response
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split("; ")
        .find(|v| v.starts_with("mz_session="))
        .unwrap();

    #[derive(Deserialize)]
    struct Result {
        rows: Vec<Vec<String>>,
    }
    #[derive(Deserialize)]
    struct Response {
        results: Vec<Result>,
    }
    let body = http_client
        .request(
            Request::post(http_url)
                .header("Content-Type", "application/json")
                .header(COOKIE, session_cookie)
                .body(query.to_owned())
                .unwrap(),
        )
        .await
        .unwrap()
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert_eq!(
        serde_json::from_slice::<Response>(&body).unwrap().results[0].rows[0][0],
        "mz_system"
    );

    let ws_request = ClientRequestBuilder::new(ws_url).with_header("Cookie", session_cookie);
    let (mut ws, _resp) = tungstenite::connect(ws_request).unwrap();
    ws.send(ws_options_msg.clone()).unwrap();
    // Websockets send a bunch of unrelated stuff before getting to the query and rows
    let mut messages = Vec::with_capacity(100);
    loop {
        let resp = ws.read().unwrap();
        match resp {
            Message::Text(msg) => {
                let msg: WebSocketResponse = serde_json::from_str(&msg).unwrap();
                match msg {
                    WebSocketResponse::ReadyForQuery(_) => {
                        ws.send(Message::Text(query.to_owned().into())).unwrap();
                    }
                    WebSocketResponse::Row(rows) => {
                        assert_eq!(&rows, &[serde_json::Value::from("mz_system".to_owned())]);
                        break;
                    }
                    _ => {
                        messages.push(msg);
                        if messages.len() >= 100 {
                            panic!("giving up after many unexpected messages: {:#?}", messages);
                        }
                    }
                }
            }
            Message::Ping(_) => continue,
            _ => panic!("unexpected response: {:?}", resp),
        }
    }
}

/// Tests that the superuser flag is correctly propagated through HTTP/WebSocket authentication.
/// This is a regression test for a bug where WebSocket connections always had superuser=false
/// because internal_user_metadata was hardcoded to None.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_password_auth_http_superuser() {
    let metrics_registry = MetricsRegistry::new();

    let server = test_util::TestHarness::default()
        .with_system_parameter_default(
            "log_filter".to_string(),
            "mz_frontegg_auth=debug,info".to_string(),
        )
        .with_system_parameter_default("enable_password_auth".to_string(), "true".to_string())
        .with_password_auth(Password("mz_system_password".to_owned()))
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    let mz_system_client = server
        .connect()
        .no_tls()
        .user("mz_system")
        .password("mz_system_password")
        .await
        .unwrap();
    mz_system_client
        .execute(
            "CREATE ROLE superuser_role WITH LOGIN SUPERUSER PASSWORD 'super_pass'",
            &[],
        )
        .await
        .unwrap();
    mz_system_client
        .execute(
            "CREATE ROLE normal_role WITH LOGIN PASSWORD 'normal_pass'",
            &[],
        )
        .await
        .unwrap();

    let ws_url: Uri = format!("ws://{}/api/experimental/sql", server.http_local_addr())
        .parse()
        .unwrap();
    let login_url: Uri = format!("http://{}/api/login", server.http_local_addr())
        .parse()
        .unwrap();

    let http_client = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(10))
        .build_http();

    fn check_superuser_via_ws_basic(ws_url: &Uri, user: &str, password: &str) -> bool {
        let ws_request = ClientRequestBuilder::new(ws_url.clone());
        let (mut ws, _resp) = tungstenite::connect(ws_request).unwrap();

        let auth = WebSocketAuth::Basic {
            user: user.to_string(),
            password: Password(password.to_string()),
            options: BTreeMap::default(),
        };
        ws.send(Message::Text(serde_json::to_string(&auth).unwrap().into()))
            .unwrap();

        loop {
            let resp = ws.read().unwrap();
            if let Message::Text(msg) = resp {
                let msg: WebSocketResponse = serde_json::from_str(&msg).unwrap();
                if matches!(msg, WebSocketResponse::ReadyForQuery(_)) {
                    break;
                }
            }
        }

        ws.send(Message::Text(
            r#"{"query": "SHOW is_superuser"}"#.to_owned().into(),
        ))
        .unwrap();

        loop {
            let resp = ws.read().unwrap();
            if let Message::Text(msg) = resp {
                let msg: WebSocketResponse = serde_json::from_str(&msg).unwrap();
                if let WebSocketResponse::Row(row) = msg {
                    let value = row[0].as_str().unwrap();
                    return value == "on";
                }
            }
        }
    }

    async fn check_superuser_via_ws_session(
        http_client: &hyper_util::client::legacy::Client<
            hyper_util::client::legacy::connect::HttpConnector,
            String,
        >,
        login_url: &Uri,
        ws_url: &Uri,
        user: &str,
        password: &str,
    ) -> bool {
        let login_body = format!(r#"{{"username":"{}","password":"{}"}}"#, user, password);
        let login_response = http_client
            .request(
                Request::post(login_url.clone())
                    .header("Content-Type", "application/json")
                    .body(login_body)
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(login_response.status(), StatusCode::OK);

        let session_cookie = login_response
            .headers()
            .get(SET_COOKIE)
            .unwrap()
            .to_str()
            .unwrap()
            .split("; ")
            .find(|v| v.starts_with("mz_session="))
            .unwrap();

        let ws_request =
            ClientRequestBuilder::new(ws_url.clone()).with_header("Cookie", session_cookie);
        let (mut ws, _resp) = tungstenite::connect(ws_request).unwrap();

        ws.send(Message::Text(r#"{"options": {}}"#.to_owned().into()))
            .unwrap();

        loop {
            let resp = ws.read().unwrap();
            if let Message::Text(msg) = resp {
                let msg: WebSocketResponse = serde_json::from_str(&msg).unwrap();
                if matches!(msg, WebSocketResponse::ReadyForQuery(_)) {
                    break;
                }
            }
        }

        ws.send(Message::Text(
            r#"{"query": "SHOW is_superuser"}"#.to_owned().into(),
        ))
        .unwrap();

        loop {
            let resp = ws.read().unwrap();
            if let Message::Text(msg) = resp {
                let msg: WebSocketResponse = serde_json::from_str(&msg).unwrap();
                if let WebSocketResponse::Row(row) = msg {
                    let value = row[0].as_str().unwrap();
                    return value == "on";
                }
            }
        }
    }

    // Superuser via WebSocket with Basic auth should have is_superuser=on
    assert!(
        check_superuser_via_ws_basic(&ws_url, "superuser_role", "super_pass"),
        "superuser_role should have is_superuser=on via WebSocket Basic auth"
    );

    // Non-superuser via WebSocket with Basic auth should have is_superuser=off
    assert!(
        !check_superuser_via_ws_basic(&ws_url, "normal_role", "normal_pass"),
        "normal_role should have is_superuser=off via WebSocket Basic auth"
    );

    // Superuser via WebSocket with session cookie should have is_superuser=on
    assert!(
        check_superuser_via_ws_session(
            &http_client,
            &login_url,
            &ws_url,
            "superuser_role",
            "super_pass"
        )
        .await,
        "superuser_role should have is_superuser=on via WebSocket session auth"
    );

    // Non-superuser via WebSocket with session cookie should have is_superuser=off
    assert!(
        !check_superuser_via_ws_session(
            &http_client,
            &login_url,
            &ws_url,
            "normal_role",
            "normal_pass"
        )
        .await,
        "normal_role should have is_superuser=off via WebSocket session auth"
    );

    // mz_system (internal user) via Basic auth should have is_superuser=on
    assert!(
        check_superuser_via_ws_basic(&ws_url, "mz_system", "mz_system_password"),
        "mz_system should have is_superuser=on via WebSocket Basic auth"
    );
}

/// Tests that session authentication does not override explicit credentials.
///
/// A session cookie for `password_user` is present in every request below.
/// When no additional credentials are supplied the session should be used and
/// `current_user` should equal `password_user`. When an OIDC bearer token for
/// `oidc_user` is also included the explicit credential must win, so
/// `current_user` should equal `oidc_user`.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_session_auth_does_not_override_credentials() {
    let ca = Ca::new_root("test ca").unwrap();
    let encoding_key = String::from_utf8(ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    let oidc_server = OidcMockServer::start(
        None,
        encoding_key,
        "test-key-1".to_string(),
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let oidc_user = "oidc_user@example.com";
    let oidc_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            ..Default::default()
        },
    );

    let password_user = "password_user";
    let password_user_password = "password_user_password";

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(
            Some(oidc_server.issuer),
            Some("sub".to_string()),
            None,
            None,
        )
        .with_system_parameter_default("enable_password_auth".to_string(), "true".to_string())
        .start()
        .await;

    // Create password_user with a password
    let admin_client = server.connect().internal().await.unwrap();
    admin_client
        .batch_execute(&format!(
            "CREATE ROLE \"{password_user}\" LOGIN PASSWORD '{password_user_password}'"
        ))
        .await
        .unwrap();

    let login_url: Uri = format!("https://{}/api/login", server.http_local_addr())
        .parse()
        .unwrap();

    let http_client = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
        .pool_idle_timeout(Duration::from_secs(10))
        .build(make_http_tls(|b| Ok(b.set_verify(SslVerifyMode::NONE))));

    // password_user logs in via /api/login and receives a session cookie.
    let login_response = http_client
        .request(
            Request::post(login_url)
                .header("Content-Type", "application/json")
                .body(format!(
                    r#"{{"username":"{password_user}","password":"{password_user_password}"}}"#
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login_response.status(), StatusCode::OK);

    let session_cookie = login_response
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split("; ")
        .find(|v| v.starts_with("mz_session="))
        .unwrap()
        .to_owned();

    let mut session_only_headers = HeaderMap::new();
    session_only_headers.insert(COOKIE, HeaderValue::from_str(&session_cookie).unwrap());

    run_tests(
        "session cookie and no explicit credentials should authenticate as password_user",
        &server,
        &[
            TestCase::Http {
                user_to_auth_as: password_user,
                user_reported_by_system: password_user,
                scheme: Scheme::HTTPS,
                headers: &session_only_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            TestCase::Ws {
                user_reported_by_system: password_user,
                headers: &session_only_headers,
                auth: &WebSocketAuth::OptionsOnly {
                    options: BTreeMap::default(),
                },
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
        ],
    )
    .await;

    // session cookie + OIDC bearer token -> oidc_user wins.
    let mut session_and_token_headers = HeaderMap::new();
    session_and_token_headers.insert(COOKIE, HeaderValue::from_str(&session_cookie).unwrap());
    session_and_token_headers.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {oidc_token}")).unwrap(),
    );

    run_tests(
        "session cookie and an OIDC bearer token should authenticate as oidc_user",
        &server,
        &[
            TestCase::Http {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                scheme: Scheme::HTTPS,
                headers: &session_and_token_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
            TestCase::Ws {
                user_reported_by_system: oidc_user,
                headers: &session_only_headers,
                auth: &WebSocketAuth::Bearer {
                    token: oidc_token.clone(),
                    options: BTreeMap::default(),
                },
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Success,
            },
        ],
    )
    .await;
}

/// Logs in via `/api/login` and returns the session cookie.
async fn login_for_session_cookie(
    server: &test_util::TestServer,
    user: &str,
    password: &str,
) -> String {
    let response = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
        .build_http()
        .request(
            Request::post(format!("http://{}/api/login", server.http_local_addr()))
                .header("Content-Type", "application/json")
                .body(json!({ "username": user, "password": password }).to_string())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    response
        .headers()
        .get(SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split("; ")
        .find(|v| v.starts_with("mz_session="))
        .unwrap()
        .to_owned()
}

/// Runs a query over HTTP, authenticated only by the session cookie.
async fn http_status_for_session_cookie(
    server: &test_util::TestServer,
    cookie: &str,
) -> StatusCode {
    hyper_util::client::legacy::Client::builder(TokioExecutor::new())
        .build_http()
        .request(
            Request::post(format!("http://{}/api/sql", server.http_local_addr()))
                .header("Content-Type", "application/json")
                .header(COOKIE, cookie)
                .body(json!({ "query": "SELECT 1" }).to_string())
                .unwrap(),
        )
        .await
        .unwrap()
        .status()
}

/// Opens a WebSocket with the session cookie, without sending the first message
/// that starts the SQL session. Returns the HTTP status if the server refuses the
/// upgrade.
fn ws_open_with_session_cookie(
    server: &test_util::TestServer,
    cookie: &str,
) -> Result<tungstenite::WebSocket<tungstenite::stream::MaybeTlsStream<TcpStream>>, StatusCode> {
    let uri: Uri = format!("ws://{}/api/experimental/sql", server.http_local_addr())
        .parse()
        .unwrap();
    let request = ClientRequestBuilder::new(uri).with_header("Cookie", cookie);
    match tungstenite::connect(request) {
        Ok((ws, _resp)) => Ok(ws),
        Err(tungstenite::Error::Http(response)) => Err(response.status()),
        Err(e) => panic!("unexpected error: {e}"),
    }
}

/// Starts the SQL session on a WebSocket without sending credentials. Returns
/// the close frame if the server refuses.
fn ws_start_session(ws: &mut tungstenite::WebSocket<impl Read + Write>) -> Result<(), CloseFrame> {
    ws.send(Message::Text(r#"{"options": {}}"#.into())).unwrap();
    loop {
        match ws.read().unwrap() {
            Message::Text(msg) => {
                let msg: WebSocketResponse = serde_json::from_str(&msg).unwrap();
                if matches!(msg, WebSocketResponse::ReadyForQuery(_)) {
                    return Ok(());
                }
            }
            Message::Close(Some(frame)) => return Err(frame),
            Message::Ping(_) => continue,
            resp => panic!("unexpected response: {resp:?}"),
        }
    }
}

/// Opens a WebSocket with the session cookie and starts the SQL session. Returns
/// the HTTP status if the server refuses the upgrade.
fn ws_connect_with_session_cookie(
    server: &test_util::TestServer,
    cookie: &str,
) -> Result<(), StatusCode> {
    let mut ws = ws_open_with_session_cookie(server, cookie)?;
    ws_start_session(&mut ws).unwrap();
    Ok(())
}

/// Tests that a login session ends when its role can no longer log in, is
/// replaced, or has its password changed, and survives other changes.
#[allow(clippy::disallowed_methods)]
async fn check_login_session_follows_role(server: &test_util::TestServer) {
    let admin_client = server
        .connect()
        .no_tls()
        .user("mz_system")
        .password("mz_system_password")
        .await
        .unwrap();

    // The password of `mz_system` comes from the environment, not the durable
    // catalog.
    let cookie = login_for_session_cookie(server, "mz_system", "mz_system_password").await;
    assert_eq!(
        http_status_for_session_cookie(server, &cookie).await,
        StatusCode::OK
    );
    assert_eq!(ws_connect_with_session_cookie(server, &cookie), Ok(()));

    for (change, role_exists) in [
        ("ALTER ROLE session_role PASSWORD 'new_password'", true),
        // Setting the same password again counts as a change.
        ("ALTER ROLE session_role PASSWORD 'old_password'", true),
        ("ALTER ROLE session_role PASSWORD NULL", true),
        ("ALTER ROLE session_role NOLOGIN", true),
        ("DROP ROLE session_role", false),
        (
            "DROP ROLE session_role; \
             CREATE ROLE session_role LOGIN PASSWORD 'old_password'",
            true,
        ),
    ] {
        println!("==> {change}");
        admin_client
            .batch_execute("CREATE ROLE session_role LOGIN PASSWORD 'old_password'")
            .await
            .unwrap();

        // A refused request deletes the session, so HTTP and WebSocket each need
        // their own.
        let http_cookie = login_for_session_cookie(server, "session_role", "old_password").await;
        let ws_cookie = login_for_session_cookie(server, "session_role", "old_password").await;

        // A change that affects neither login nor password keeps the session.
        admin_client
            .batch_execute("ALTER ROLE session_role SET cluster TO quickstart")
            .await
            .unwrap();
        assert_eq!(
            http_status_for_session_cookie(server, &http_cookie).await,
            StatusCode::OK
        );
        assert_eq!(ws_connect_with_session_cookie(server, &ws_cookie), Ok(()));

        // This WebSocket passes the check at the upgrade, but only starts its SQL
        // session after the change.
        let mut waiting_ws = ws_open_with_session_cookie(server, &ws_cookie).unwrap();

        // Statements run one at a time because role DDL can't share a transaction.
        for stmt in change.split("; ") {
            admin_client.batch_execute(stmt).await.unwrap();
        }

        assert_eq!(
            http_status_for_session_cookie(server, &http_cookie).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            ws_connect_with_session_cookie(server, &ws_cookie),
            Err(StatusCode::UNAUTHORIZED)
        );
        // The session is gone for good.
        assert_eq!(
            http_status_for_session_cookie(server, &http_cookie).await,
            StatusCode::UNAUTHORIZED
        );

        assert_eq!(
            ws_start_session(&mut waiting_ws),
            Err(CloseFrame {
                code: CloseCode::Protocol,
                reason: Utf8Bytes::from_static("unauthorized"),
            })
        );

        // The refused requests did not create the role again.
        let count: i64 = admin_client
            .query_one(
                "SELECT count(*) FROM mz_roles WHERE name = 'session_role'",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, i64::from(role_exists));

        admin_client
            .batch_execute("DROP ROLE IF EXISTS session_role")
            .await
            .unwrap();
    }

    // After a password change, logging in with the new password works.
    admin_client
        .batch_execute("CREATE ROLE session_role LOGIN PASSWORD 'old_password'")
        .await
        .unwrap();
    admin_client
        .batch_execute("ALTER ROLE session_role PASSWORD 'new_password'")
        .await
        .unwrap();
    let cookie = login_for_session_cookie(server, "session_role", "new_password").await;
    assert_eq!(
        http_status_for_session_cookie(server, &cookie).await,
        StatusCode::OK
    );
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_login_session_follows_role_password_auth() {
    let server = test_util::TestHarness::default()
        .with_system_parameter_default("enable_password_auth".to_string(), "true".to_string())
        .with_password_auth(Password("mz_system_password".to_owned()))
        .start()
        .await;
    check_login_session_follows_role(&server).await;
}

#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
async fn test_login_session_follows_role_oidc_auth() {
    // Only password logins are used, so no OIDC issuer is needed.
    let server = test_util::TestHarness::default()
        .with_system_parameter_default("enable_password_auth".to_string(), "true".to_string())
        .with_oidc_auth(
            None,
            None,
            None,
            Some(Password("mz_system_password".to_owned())),
        )
        .start()
        .await;
    check_login_session_follows_role(&server).await;
}

/// Tests that session startup creates a missing role only for authenticators
/// that don't need the role to exist.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_startup_missing_role() {
    let server = test_util::TestHarness::default().start().await;
    let adapter_client = server.inner.adapter_client();
    let internal_client = server.connect().internal().await.unwrap();

    for (authenticator_kind, creates_role) in [
        (AuthenticatorKind::Password, false),
        (AuthenticatorKind::Sasl, false),
        (AuthenticatorKind::None, true),
    ] {
        let session = adapter_client.new_session(
            SessionConfig {
                conn_id: adapter_client.new_conn_id().unwrap(),
                uuid: Uuid::new_v4(),
                user: "missing_role".to_string(),
                client_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
                external_metadata_rx: None,
                helm_chart_version: None,
                authenticator_kind,
                groups: None,
            },
            Authenticated,
        );
        match adapter_client.startup(session).await {
            Ok(_) => assert!(creates_role, "{authenticator_kind:?}"),
            Err(AdapterError::AuthenticationError(AuthenticationError::RoleNotFound)) => {
                assert!(!creates_role, "{authenticator_kind:?}")
            }
            Err(e) => panic!("unexpected error for {authenticator_kind:?}: {e}"),
        }

        let count: i64 = internal_client
            .query_one(
                "SELECT count(*) FROM mz_roles WHERE name = 'missing_role'",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, i64::from(creates_role), "{authenticator_kind:?}");
    }
}

/// Tests that auto-provisioning a role via Frontegg authentication records
/// `auto_provision_source = 'frontegg'` in `mz_audit_events`.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
async fn test_auth_autoprovision_frontegg_audit_log() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();
    let metrics_registry = MetricsRegistry::new();

    let tenant_id = Uuid::new_v4();
    let email = "user@autoprovision.com".to_string();
    let password = Uuid::new_v4().to_string();
    let client_id = Uuid::new_v4();
    let secret = Uuid::new_v4();
    let users = BTreeMap::from([(
        email.clone(),
        UserConfig {
            id: Uuid::new_v4(),
            email,
            password,
            tenant_id,
            initial_api_tokens: vec![ApiToken {
                client_id: client_id.clone(),
                secret: secret.clone(),
                description: None,
                created_at: Utc::now(),
            }],
            roles: vec!["MaterializePlatform".to_string()],
            auth_provider: None,
            verified: None,
            metadata: None,
        },
    )]);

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
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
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

    let frontegg_user = "user@autoprovision.com";
    let frontegg_password = &format!("mzp_{client_id}{secret}");

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_frontegg_auth(&frontegg_auth)
        .with_metrics_registry(metrics_registry)
        .start()
        .await;

    // Connect as the Frontegg user to trigger auto-provisioning.
    let _pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(frontegg_user)
        .password(frontegg_password)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    // Create a role manually for comparison.
    let admin_client = server.connect().internal().await.unwrap();
    admin_client
        .batch_execute("CREATE ROLE manual_role_frontegg")
        .await
        .unwrap();

    // Verify auto_provision_source in audit log for auto-provisioned role.
    let rows = admin_client
        .query(
            "SELECT event_type, object_type, details \
             FROM mz_audit_events \
             WHERE event_type = 'create' AND object_type = 'role' \
             ORDER BY id",
            &[],
        )
        .await
        .unwrap();

    // Find the auto-provisioned and manually created role events.
    let auto_provisioned: Vec<_> = rows
        .iter()
        .filter(|r| {
            let details = r.get::<_, serde_json::Value>("details");
            details["name"] == "user@autoprovision.com"
        })
        .collect();
    let manual: Vec<_> = rows
        .iter()
        .filter(|r| {
            let details = r.get::<_, serde_json::Value>("details");
            details["name"] == "manual_role_frontegg"
        })
        .collect();

    assert_eq!(auto_provisioned.len(), 1);
    let details = auto_provisioned[0].get::<_, serde_json::Value>("details");
    assert_eq!(
        details["auto_provision_source"].as_str(),
        Some("frontegg"),
        "Frontegg auto-provisioned role should have auto_provision_source = 'frontegg' in audit log"
    );

    assert_eq!(manual.len(), 1);
    let details = manual[0].get::<_, serde_json::Value>("details");
    assert!(
        details["auto_provision_source"].is_null(),
        "manually created role should have no auto_provision_source in audit log"
    );
}

/// Tests that auto-provisioning a role via OIDC authentication records
/// `auto_provision_source = 'oidc'` in `mz_audit_events`.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)]
#[allow(clippy::disallowed_methods)]
async fn test_auth_autoprovision_oidc_audit_log() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    let encoding_key = String::from_utf8(ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let kid = "test-key-1".to_string();
    let oidc_server = OidcMockServer::start(
        None,
        encoding_key,
        kid,
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let oidc_user = "user@autoprovision-oidc.example.com";
    let jwt_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            ..Default::default()
        },
    );

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(
            Some(oidc_server.issuer),
            Some("sub".to_string()),
            None,
            None,
        )
        .start()
        .await;

    // Connect as the OIDC user to trigger auto-provisioning.
    let _pg_client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(oidc_user)
        .password(&jwt_token)
        .with_tls(make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
            Ok(b.set_verify(SslVerifyMode::NONE))
        })))
        .await
        .unwrap();

    // Create a role manually for comparison.
    let admin_client = server.connect().internal().await.unwrap();
    admin_client
        .batch_execute("CREATE ROLE manual_role_oidc")
        .await
        .unwrap();

    // Verify auto_provision_source in audit log for OIDC auto-provisioned role.
    let rows = admin_client
        .query(
            "SELECT event_type, object_type, details \
             FROM mz_audit_events \
             WHERE event_type = 'create' AND object_type = 'role' \
             ORDER BY id",
            &[],
        )
        .await
        .unwrap();

    // Find the auto-provisioned and manually created role events.
    let auto_provisioned: Vec<_> = rows
        .iter()
        .filter(|r| {
            let details = r.get::<_, serde_json::Value>("details");
            details["name"] == "user@autoprovision-oidc.example.com"
        })
        .collect();
    let manual: Vec<_> = rows
        .iter()
        .filter(|r| {
            let details = r.get::<_, serde_json::Value>("details");
            details["name"] == "manual_role_oidc"
        })
        .collect();

    let details = auto_provisioned[0].get::<_, serde_json::Value>("details");
    assert_eq!(
        details["auto_provision_source"].as_str(),
        Some("oidc"),
        "OIDC auto-provisioned role should have auto_provision_source = 'oidc' in audit log"
    );

    let details = manual[0].get::<_, serde_json::Value>("details");
    assert!(
        details["auto_provision_source"].is_null(),
        "manually created role should have no auto_provision_source in audit log"
    );
}

/// Tests that OIDC authentication is rejected for a role without the LOGIN
/// attribute, and succeeds after granting LOGIN.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `OPENSSL_init_ssl` on OS `linux`
#[allow(clippy::disallowed_methods)]
async fn test_auth_oidc_non_login_role() {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    let encoding_key = String::from_utf8(ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();
    let kid = "test-key-1".to_string();
    let oidc_server = OidcMockServer::start(
        None,
        encoding_key,
        kid,
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let oidc_user = "user@example.com";
    let jwt_token = oidc_server.generate_jwt(
        oidc_user,
        GenerateJwtOptions {
            ..Default::default()
        },
    );

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(
            Some(oidc_server.issuer),
            Some("sub".to_string()),
            None,
            None,
        )
        .start()
        .await;

    // Pre-create the role without LOGIN so auto-provisioning is bypassed.
    let admin_client = server.connect().internal().await.unwrap();
    admin_client
        .batch_execute(&format!("CREATE ROLE \"{}\" NOLOGIN", oidc_user))
        .await
        .unwrap();

    let jwt_headers = make_header(Authorization::bearer(&jwt_token).unwrap());

    // 1. Login should fail: role exists but has no LOGIN attribute.
    run_tests(
        "OIDC Non-Login Role - login rejected",
        &server,
        &[
            TestCase::Pgwire {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                password: Some(Cow::Borrowed(&jwt_token)),
                ssl_mode: SslMode::Require,
                options: None,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::DbErr(Box::new(|err| {
                    assert_eq!(err.message(), "role is not allowed to login");
                    assert_eq!(*err.code(), SqlState::INVALID_AUTHORIZATION_SPECIFICATION);
                    assert_eq!(
                        err.detail(),
                        Some("The role does not have the LOGIN attribute.")
                    );
                })),
            },
            // HTTP variant: same sanitized message in the response body.
            TestCase::Http {
                user_to_auth_as: oidc_user,
                user_reported_by_system: oidc_user,
                scheme: Scheme::HTTPS,
                headers: &jwt_headers,
                configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
                assert: Assert::Err(Box::new(|code, message| {
                    assert_eq!(code, Some(StatusCode::UNAUTHORIZED));
                    assert_eq!(message, "role is not allowed to login");
                })),
            },
        ],
    )
    .await;

    // Grant LOGIN to the role.
    admin_client
        .batch_execute(&format!("ALTER ROLE \"{}\" LOGIN", oidc_user))
        .await
        .unwrap();

    // 2. Login should now succeed.
    run_tests(
        "OIDC Non-Login Role - login succeeds after granting LOGIN",
        &server,
        &[TestCase::Pgwire {
            user_to_auth_as: oidc_user,
            user_reported_by_system: oidc_user,
            password: Some(Cow::Borrowed(&jwt_token)),
            ssl_mode: SslMode::Require,
            options: None,
            configure: Box::new(|b| Ok(b.set_verify(SslVerifyMode::NONE))),
            assert: Assert::Success,
        }],
    )
    .await;
}

/// Fetches the role names a user is a member of, sorted alphabetically.
#[allow(clippy::disallowed_methods)]
async fn fetch_user_role_memberships(
    client: &tokio_postgres::Client,
    user_name: &str,
) -> Vec<String> {
    let rows = client
        .query(
            "SELECT r.name FROM mz_role_members rm
             JOIN mz_roles r ON rm.role_id = r.id
             JOIN mz_roles m ON rm.member = m.id
             WHERE m.name = $1
             ORDER BY r.name",
            &[&user_name],
        )
        .await
        .unwrap();
    rows.iter().map(|r| r.get(0)).collect()
}

/// Sets up a test harness with OIDC auth, creates roles, and enables group sync.
/// Returns the server, admin client, OIDC mock server, and a TLS factory closure.
#[allow(clippy::disallowed_methods)]
async fn setup_group_sync_test() -> (
    test_util::TestServer,
    tokio_postgres::Client,
    OidcMockServer,
) {
    let ca = Ca::new_root("test ca").unwrap();
    let (server_cert, server_key) = ca
        .request_cert("server", vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        .unwrap();

    let encoding_key = String::from_utf8(ca.pkey.private_key_to_pem_pkcs8().unwrap()).unwrap();

    let oidc_server = OidcMockServer::start(
        None,
        encoding_key,
        "test-key-1".to_string(),
        SYSTEM_TIME.clone(),
        i64::try_from(EXPIRES_IN_SECS).unwrap(),
    )
    .await
    .unwrap();

    let server = test_util::TestHarness::default()
        .with_tls(server_cert, server_key)
        .with_oidc_auth(
            Some(oidc_server.issuer.clone()),
            Some("sub".to_string()),
            None,
            None,
        )
        .start()
        .await;

    let admin_client = server.connect().internal().await.unwrap();

    admin_client
        .batch_execute("CREATE ROLE analytics")
        .await
        .unwrap();
    admin_client
        .batch_execute("CREATE ROLE platform_eng")
        .await
        .unwrap();
    admin_client
        .batch_execute("CREATE ROLE data_eng")
        .await
        .unwrap();

    admin_client
        .batch_execute("ALTER SYSTEM SET oidc_group_role_sync_enabled = true")
        .await
        .unwrap();

    (server, admin_client, oidc_server)
}

const GROUP_SYNC_USER: &str = "alice@example.com";

fn make_insecure_tls() -> postgres_openssl::MakeTlsConnector {
    make_pg_tls(Box::new(|b: &mut SslConnectorBuilder| {
        Ok(b.set_verify(SslVerifyMode::NONE))
    }))
}

/// Helper: connect as the OIDC user with the given token.
async fn oidc_connect(
    server: &test_util::TestServer,
    token: &str,
) -> Result<tokio_postgres::Client, anyhow::Error> {
    server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(GROUP_SYNC_USER)
        .password(token)
        .with_tls(make_insecure_tls())
        .await
        .map_err(|e| anyhow::anyhow!(e))
}

/// Helper: generate a JWT with the given groups claim.
fn jwt_with_groups(oidc_server: &OidcMockServer, groups: serde_json::Value) -> String {
    oidc_server.generate_jwt(
        GROUP_SYNC_USER,
        GenerateJwtOptions {
            extra_claims: Some(BTreeMap::from([("groups".to_string(), groups)])),
            ..Default::default()
        },
    )
}

/// First login grants roles from JWT groups, with correct grantor and audit log entries.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `TLS_method`
#[allow(clippy::disallowed_methods)]
async fn test_oidc_group_sync_first_login() {
    let (server, admin_client, oidc_server) = setup_group_sync_test().await;

    let token = jwt_with_groups(
        &oidc_server,
        serde_json::json!(["analytics", "platform_eng"]),
    );
    let _client = oidc_connect(&server, &token)
        .await
        .expect("login should succeed");

    let role_names = fetch_user_role_memberships(&admin_client, GROUP_SYNC_USER).await;
    assert_eq!(
        role_names,
        vec!["analytics", "platform_eng"],
        "first login should grant analytics and platform_eng"
    );

    // Verify grantor is mz_jwt_sync.
    let rows = admin_client
        .query(
            "SELECT g.name as grantor
             FROM mz_role_members rm
             JOIN mz_roles m ON rm.member = m.id
             JOIN mz_roles g ON rm.grantor = g.id
             WHERE m.name = $1
             ORDER BY g.name",
            &[&GROUP_SYNC_USER],
        )
        .await
        .unwrap();
    for row in &rows {
        let grantor: String = row.get(0);
        assert_eq!(grantor, "mz_jwt_sync", "grantor should be mz_jwt_sync");
    }
}

/// A JWT groups claim containing the user's own role name (common when an IdP
/// echoes the username/email into groups) must not fail with CircularRoleMembership.
/// The self-referential group should be silently skipped; other valid groups apply.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `TLS_method`
#[allow(clippy::disallowed_methods)]
async fn test_oidc_group_sync_self_named_group() {
    let (server, admin_client, oidc_server) = setup_group_sync_test().await;
    admin_client
        .batch_execute("ALTER SYSTEM SET oidc_group_role_sync_strict = true")
        .await
        .unwrap();
    // "Alice@Example.com" normalizes to "alice@example.com" == GROUP_SYNC_USER,
    // so it resolves to the user's own role. It should be skipped; "analytics"
    // should still be granted.
    let token = jwt_with_groups(
        &oidc_server,
        serde_json::json!(["Alice@Example.com", "analytics"]),
    );
    oidc_connect(&server, &token).await.unwrap();
    assert_eq!(
        fetch_user_role_memberships(&admin_client, GROUP_SYNC_USER).await,
        vec!["analytics"],
    );
}

/// HTTP Bearer auth triggers group sync the same as pgwire.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `TLS_method`
async fn test_oidc_group_sync_http() {
    let (server, admin_client, oidc_server) = setup_group_sync_test().await;

    let token = jwt_with_groups(&oidc_server, serde_json::json!(["analytics"]));

    let uri = Uri::builder()
        .scheme("https")
        .authority(format!(
            "{}:{}",
            Ipv4Addr::LOCALHOST,
            server.http_local_addr().port()
        ))
        .path_and_query("/api/sql")
        .build()
        .unwrap();

    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );

    let resp = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
        .build(make_http_tls(|b| Ok(b.set_verify(SslVerifyMode::NONE))))
        .request({
            let mut req = Request::post(&uri);
            for (k, v) in headers.iter() {
                req.headers_mut().unwrap().insert(k, v.clone());
            }
            req.headers_mut()
                .unwrap()
                .insert("Content-Type", HeaderValue::from_static("application/json"));
            req.body(json!({ "query": "SELECT current_user()" }).to_string())
                .unwrap()
        })
        .await
        .expect("HTTP request should succeed");

    assert_eq!(resp.status(), StatusCode::OK);

    assert_eq!(
        fetch_user_role_memberships(&admin_client, GROUP_SYNC_USER).await,
        vec!["analytics"],
        "HTTP login should sync groups"
    );
}

/// WebSocket Bearer auth triggers group sync the same as pgwire.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `TLS_method`
async fn test_oidc_group_sync_ws() {
    let (server, admin_client, oidc_server) = setup_group_sync_test().await;

    let token = jwt_with_groups(&oidc_server, serde_json::json!(["analytics"]));

    let uri = Uri::builder()
        .scheme("wss")
        .authority(format!(
            "{}:{}",
            Ipv4Addr::LOCALHOST,
            server.http_local_addr().port()
        ))
        .path_and_query("/api/experimental/sql")
        .build()
        .unwrap();

    let request = ClientRequestBuilder::new(uri.clone());
    let stream = make_ws_tls(&uri, |b| Ok(b.set_verify(SslVerifyMode::NONE)));
    let (mut ws, _resp) = tungstenite::client(request, stream).unwrap();

    let auth = WebSocketAuth::Bearer {
        token: token.clone(),
        options: BTreeMap::default(),
    };
    ws.send(Message::Text(serde_json::to_string(&auth).unwrap().into()))
        .unwrap();
    ws.send(Message::Text(
        r#"{"query": "SELECT current_user()"}"#.into(),
    ))
    .unwrap();

    // Drain messages until we see CommandComplete, confirming the query ran.
    loop {
        let msg = ws.read().unwrap();
        if let Message::Text(text) = msg {
            let resp: WebSocketResponse = serde_json::from_str(&text).unwrap();
            if matches!(resp, WebSocketResponse::CommandComplete(_)) {
                break;
            }
        }
    }

    assert_eq!(
        fetch_user_role_memberships(&admin_client, GROUP_SYNC_USER).await,
        vec!["analytics"],
        "WebSocket login should sync groups"
    );
}

/// Trigger a circular-membership catalog error to force sync_jwt_groups to fail.
///
/// Setup: grant alice's own role to r_cycle, so r_cycle is a member of alice.
/// Then a JWT with group "r_cycle" makes sync try to grant r_cycle to alice,
/// which would create a cycle (alice → r_cycle → alice).
#[allow(clippy::disallowed_methods)]
async fn setup_circular_group(
    admin_client: &tokio_postgres::Client,
    oidc_server: &OidcMockServer,
    server: &test_util::TestServer,
) {
    // First login (no groups) to auto-provision alice's role.
    let token = oidc_server.generate_jwt(GROUP_SYNC_USER, GenerateJwtOptions::default());
    oidc_connect(server, &token)
        .await
        .expect("first login should succeed");

    admin_client
        .batch_execute("CREATE ROLE r_cycle")
        .await
        .unwrap();
    // r_cycle becomes a member of alice; granting r_cycle back to alice is circular.
    admin_client
        .batch_execute(r#"GRANT "alice@example.com" TO r_cycle"#)
        .await
        .unwrap();
}

/// In strict mode, a sync error rejects the login entirely.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `TLS_method`
#[allow(clippy::disallowed_methods)]
async fn test_oidc_group_sync_strict_rejects_on_error() {
    let (server, admin_client, oidc_server) = setup_group_sync_test().await;
    setup_circular_group(&admin_client, &oidc_server, &server).await;

    admin_client
        .batch_execute("ALTER SYSTEM SET oidc_group_role_sync_strict = true")
        .await
        .unwrap();

    let token = jwt_with_groups(&oidc_server, serde_json::json!(["r_cycle"]));
    let err = oidc_connect(&server, &token)
        .await
        .expect_err("strict mode should reject login on sync error");

    // oidc_connect wraps tokio_postgres::Error in anyhow; downcast to get the DbError message.
    let db_err = err
        .downcast_ref::<tokio_postgres::Error>()
        .and_then(|e| e.as_db_error())
        .unwrap_or_else(|| panic!("expected a DbError, got: {err}"));

    assert!(
        db_err.message().contains("OIDC group-to-role sync failed"),
        "unexpected error message: {}",
        db_err.message()
    );
}

/// In fail-open mode (default), a sync error lets login succeed and delivers a warning notice.
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `TLS_method`
async fn test_oidc_group_sync_fail_open_sends_notice() {
    let (server, admin_client, oidc_server) = setup_group_sync_test().await;
    setup_circular_group(&admin_client, &oidc_server, &server).await;

    let token = jwt_with_groups(&oidc_server, serde_json::json!(["r_cycle"]));

    // Notice delivery happens in a background task (see test_util.rs ConnectBuilder), so we use a
    // channel to await it rather than reading a Mutex immediately after connect.
    let (notice_tx, mut notice_rx) = tokio::sync::mpsc::unbounded_channel();
    let _client = server
        .connect()
        .ssl_mode(SslMode::Require)
        .user(GROUP_SYNC_USER)
        .password(&token)
        .notice_callback(move |n| notice_tx.send(n).expect("notice channel open"))
        .with_tls(make_insecure_tls())
        .await
        .expect("fail-open: login should succeed despite sync error");

    let notice = tokio::time::timeout(Duration::from_secs(5), notice_rx.recv())
        .await
        .expect("timed out waiting for sync-error notice")
        .expect("notice channel closed");

    assert!(
        notice.message().contains("OIDC group-to-role sync failed"),
        "unexpected notice message: {}",
        notice.message()
    );
}

/// JWT group-to-role matching must be case-sensitive. A JWT group "Admin" must
/// not grant the privileges of the distinct "admin" role (SQL-276).
#[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 1))]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `TLS_method`
#[allow(clippy::disallowed_methods)]
async fn test_oidc_group_sync_case_sensitive() {
    let (server, admin_client, oidc_server) = setup_group_sync_test().await;

    // Create two roles that differ only by case, grant privileges to the lowercase one.
    admin_client
        .batch_execute("CREATE ROLE admin")
        .await
        .unwrap();
    admin_client
        .batch_execute(r#"CREATE ROLE "Admin""#)
        .await
        .unwrap();
    admin_client
        .batch_execute("CREATE TABLE case_test_data (data TEXT)")
        .await
        .unwrap();
    admin_client
        .batch_execute("INSERT INTO case_test_data VALUES ('top-secret')")
        .await
        .unwrap();
    admin_client
        .batch_execute("GRANT SELECT ON case_test_data TO admin")
        .await
        .unwrap();

    // JWT with "Admin" (capitalized) should grant only the "Admin" role, not "admin".
    // "Admin" has no SELECT privilege on secrets, so the query must fail.
    let token_wrong_case = jwt_with_groups(&oidc_server, serde_json::json!(["Admin"]));
    let client = oidc_connect(&server, &token_wrong_case)
        .await
        .expect("login should succeed even with wrong-case group");

    let err = client
        .query("SELECT data FROM case_test_data", &[])
        .await
        .expect_err("capitalized 'Admin' group must not inherit lowercase 'admin' privileges");
    assert!(
        err.as_db_error()
            .map(|e| e.message().contains("permission denied"))
            .unwrap_or(false),
        "expected permission denied, got: {err}"
    );

    // JWT with "admin" (lowercase) should grant the privileged role and succeed.
    let token_exact = jwt_with_groups(&oidc_server, serde_json::json!(["admin"]));
    let client = oidc_connect(&server, &token_exact)
        .await
        .expect("login should succeed with exact-case group");

    let rows = client
        .query("SELECT data FROM case_test_data", &[])
        .await
        .expect("exact 'admin' group should grant SELECT on secrets");
    let val: String = rows[0].get(0);
    assert_eq!(val, "top-secret");
}
