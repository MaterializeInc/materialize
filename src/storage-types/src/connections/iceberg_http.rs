// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! External-address enforcement for requests to Iceberg catalogs and their token endpoints.
//!
//! No single hook sees the address of every request, so enforcement has three parts:
//!
//!   * [`external_only_client`] resolves hostnames through [`mz_ore::netio::resolve_address`], so
//!     the addresses that are checked are the addresses that are dialed. It also checks redirect
//!     targets.
//!   * [`ExternalAddressAuthenticator`] checks the URL of each catalog request. reqwest does not
//!     consult its resolver for IP literals, and a catalog can replace the configured URI in its
//!     `/v1/config` response.
//!   * [`ensure_external_url`] checks a configured URL before it is used, which covers IP literals
//!     in requests that do not go through the catalog client and gives a clear error early.
//!
//! None of this is used unless external addresses are enforced.

use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use iceberg_catalog_rest::RequestAuthenticator;
use mz_ore::netio::{DnsResolutionError, ensure_url_ip_global, resolve_address};
use reqwest_0_12::dns::{Addrs, Name, Resolve, Resolving};
use reqwest_0_12::redirect::Policy;
use reqwest_0_12::{Client, Request};
use url::{Host, Url};

/// A reqwest DNS resolver that fails unless every address of a name is global.
///
/// Only the IP resolution step is overridden. reqwest still uses the original hostname for SNI and
/// TLS certificate validation.
#[derive(Debug)]
struct ExternalAddressResolver;

impl Resolve for ExternalAddressResolver {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let ips = resolve_address(name.as_str(), true).await?;
            // reqwest replaces port 0 with the port of the URL.
            let addrs: Addrs = Box::new(ips.into_iter().map(|ip| SocketAddr::new(ip, 0)));
            Ok(addrs)
        })
    }
}

/// Builds an HTTP client that connects only to hostnames with global addresses.
///
/// Redirects are followed as the default client follows them, except that a redirect to an IP
/// literal that is not global is an error. Hostnames in redirects go through the resolver.
///
/// NOTE: the client cannot check an IP literal in the URL of the original request. Callers must do
/// that, with [`ensure_external_url`] or [`ExternalAddressAuthenticator`].
pub(super) fn external_only_client() -> Result<Client, reqwest_0_12::Error> {
    let default_policy = Policy::default();
    Client::builder()
        .dns_resolver(Arc::new(ExternalAddressResolver))
        .redirect(Policy::custom(move |attempt| {
            match ensure_url_ip_global(attempt.url()) {
                Ok(()) => default_policy.redirect(attempt),
                Err(e) => attempt.error(e),
            }
        }))
        .build()
}

/// Returns an error unless the host of `url` is, or resolves to, only global addresses.
pub(super) async fn ensure_external_url(url: &Url) -> Result<(), DnsResolutionError> {
    match url.host() {
        Some(Host::Domain(host)) => {
            resolve_address(host, true).await?;
            Ok(())
        }
        Some(Host::Ipv4(_) | Host::Ipv6(_)) | None => ensure_url_ip_global(url),
    }
}

/// Wraps a [`RequestAuthenticator`] to reject requests to IP literals that are not global.
///
/// The catalog client authenticates every request right before sending it, so this sees the final
/// URL, including one the catalog supplied. The check comes first, so a rejected request is never
/// given credentials.
#[derive(Debug)]
pub(super) struct ExternalAddressAuthenticator {
    inner: Arc<dyn RequestAuthenticator>,
}

impl ExternalAddressAuthenticator {
    pub(super) fn new(inner: Arc<dyn RequestAuthenticator>) -> Self {
        Self { inner }
    }
}

#[async_trait]
impl RequestAuthenticator for ExternalAddressAuthenticator {
    async fn authenticate_request(&self, req: &mut Request) -> iceberg::Result<()> {
        ensure_url_ip_global(req.url()).map_err(|e| {
            iceberg::Error::new(
                iceberg::ErrorKind::DataInvalid,
                "Iceberg catalog request refused",
            )
            .with_context("url", req.url().to_string())
            .with_source(e)
        })?;
        self.inner.authenticate_request(req).await
    }

    async fn invalidate_cache(&self) -> iceberg::Result<()> {
        self.inner.invalidate_cache().await
    }

    async fn regenerate_cache(&self) -> iceberg::Result<()> {
        self.inner.regenerate_cache().await
    }
}

#[cfg(test)]
mod tests {
    use iceberg_catalog_rest::{BearerTokenAuthenticator, StaticTokenProvider};
    use mz_ore::error::ErrorExt;
    use reqwest_0_12::{Method, StatusCode};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    fn url(url: &str) -> Url {
        Url::parse(url).expect("valid URL")
    }

    /// Serves `response` to every request on a loopback port, and returns its address.
    async fn serve(response: String) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("can bind");
        let addr = listener.local_addr().expect("has an address");
        mz_ore::task::spawn(|| "iceberg_http_test_server", async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0; 4096];
                let _ = stream.read(&mut buf).await;
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        addr
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn resolver_rejects_private_addresses() {
        // Use IP literals so the test does not depend on /etc/hosts or DNS.
        for name in ["127.0.0.1", "10.0.0.1", "169.254.169.254"] {
            let err = ExternalAddressResolver
                .resolve(name.parse().expect("valid name"))
                .await
                .err()
                .expect("private address should be rejected");
            assert!(
                matches!(
                    err.downcast_ref::<DnsResolutionError>(),
                    Some(DnsResolutionError::PrivateAddress)
                ),
                "got {err:?}"
            );
        }
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn resolver_allows_public_addresses() {
        let Ok(addrs) = ExternalAddressResolver
            .resolve("8.8.8.8".parse().expect("valid name"))
            .await
        else {
            panic!("public address should resolve");
        };
        assert_eq!(
            addrs.collect::<Vec<_>>(),
            [SocketAddr::from(([8, 8, 8, 8], 0))]
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn client_checks_redirect_targets() {
        let target = serve("HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n".into()).await;
        let origin = serve(format!(
            "HTTP/1.1 302 Found\r\nlocation: http://{target}/\r\n\
             content-length: 0\r\nconnection: close\r\n\r\n"
        ))
        .await;

        // The client does not check the literal in the original URL, which lets this test serve the
        // redirect from loopback.
        let err = external_only_client()
            .expect("can build client")
            .get(format!("http://{origin}/"))
            .send()
            .await
            .expect_err("redirect to a private address should be rejected");
        assert!(err.is_redirect(), "got {err:?}");
        assert!(
            err.to_string_with_causes().contains("private IP"),
            "got {}",
            err.display_with_causes()
        );

        // The default client, used when external addresses are not enforced, follows it.
        let response = Client::new()
            .get(format!("http://{origin}/"))
            .send()
            .await
            .expect("redirect should be followed");
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn ensure_external_url_checks_ip_literals() {
        for private in [
            "http://127.0.0.1:6878/",
            "http://2130706433/",
            "http://[::1]/",
            "http://[::ffff:127.0.0.1]/",
            "http://169.254.169.254/",
        ] {
            let result = ensure_external_url(&url(private)).await;
            assert!(
                matches!(result, Err(DnsResolutionError::PrivateAddress)),
                "{private}: got {result:?}"
            );
        }
        for public in ["https://8.8.8.8/", "https://[2001:4860:4860::8888]/"] {
            ensure_external_url(&url(public))
                .await
                .expect("public address should be accepted");
        }
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn authenticator_checks_ip_literals() {
        let authenticator = ExternalAddressAuthenticator::new(Arc::new(
            BearerTokenAuthenticator::new(Arc::new(StaticTokenProvider::new("token"))),
        ));

        let mut req = Request::new(Method::GET, url("http://127.0.0.1:6878/v1/namespaces"));
        let err = authenticator
            .authenticate_request(&mut req)
            .await
            .expect_err("private address should be rejected");
        assert!(err.to_string().contains("private IP"), "got {err}");
        assert!(req.headers().is_empty());

        // Other requests reach the wrapped authenticator. Hostnames are left to the resolver.
        for allowed in [
            "https://8.8.8.8/v1/namespaces",
            "https://catalog.example/v1/namespaces",
        ] {
            let mut req = Request::new(Method::GET, url(allowed));
            authenticator
                .authenticate_request(&mut req)
                .await
                .expect("request should be allowed");
            assert_eq!(req.headers()["authorization"], "Bearer token");
        }
    }
}
