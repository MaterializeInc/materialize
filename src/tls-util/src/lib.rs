// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! A tiny utility library for making TLS connectors.

use std::fmt;
use std::future::Future;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;
use std::task::{Context, Poll};

use anyhow::{Context as _, anyhow};
use mz_ore::secure::{Zeroize, Zeroizing};
use openssl::pkcs12::Pkcs12;
use openssl::pkey::PKey;
use openssl::ssl::{SslConnector, SslMethod, SslVerifyMode};
use openssl::stack::Stack;
use openssl::x509::X509;
use postgres_openssl::MakeTlsConnector;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, WebPkiSupportedAlgorithms};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, InvalidDnsNameError, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::{CertificateError, DigitallySignedStruct, RootCertStore, SignatureScheme};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_postgres::config::SslMode;
use tokio_postgres::tls::ChannelBinding;
use tokio_rustls::TlsConnector;
use x509_cert::Certificate;
use x509_cert::der::Decode;
use x509_cert::ext::pkix::name::GeneralName;
use x509_cert::ext::pkix::{NameConstraints, SubjectAltName};

macro_rules! bail_generic {
    ($err:expr $(,)?) => {
        return Err(TlsError::Generic(anyhow::anyhow!($err)))
    };
}

/// An error representing tls failures.
#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    /// Any other error we bail on.
    #[error(transparent)]
    Generic(#[from] anyhow::Error),
    /// Error setting up postgres ssl.
    #[error(transparent)]
    OpenSsl(#[from] openssl::error::ErrorStack),
}

/// Creates a TLS connector for the given [`Config`](tokio_postgres::Config).
pub fn make_tls(config: &tokio_postgres::Config) -> Result<MakeTlsConnector, TlsError> {
    let mut builder = SslConnector::builder(SslMethod::tls_client())?;
    // The mode dictates whether we verify peer certs and hostnames. By default, Postgres is
    // pretty relaxed and recommends SslMode::VerifyCa or SslMode::VerifyFull for security.
    //
    // For more details, check out Table 33.1. SSL Mode Descriptions in
    // https://postgresql.org/docs/current/libpq-ssl.html#LIBPQ-SSL-PROTECTION.
    let (verify_mode, verify_hostname) = match config.get_ssl_mode() {
        SslMode::Disable | SslMode::Prefer => (SslVerifyMode::NONE, false),
        SslMode::Require => match config.get_ssl_root_cert() {
            // If a root CA file exists, the behavior of sslmode=require will be the same as
            // that of verify-ca, meaning the server certificate is validated against the CA.
            //
            // For more details, check out the note about backwards compatibility in
            // https://postgresql.org/docs/current/libpq-ssl.html#LIBQ-SSL-CERTIFICATES.
            Some(_) => (SslVerifyMode::PEER, false),
            None => (SslVerifyMode::NONE, false),
        },
        SslMode::VerifyCa => (SslVerifyMode::PEER, false),
        SslMode::VerifyFull => (SslVerifyMode::PEER, true),
        mode => bail_generic!(format!("unexpected sslmode {mode:?}")),
    };

    // Configure peer verification
    builder.set_verify(verify_mode);

    // Configure certificates
    match (config.get_ssl_cert(), config.get_ssl_key()) {
        (Some(ssl_cert), Some(ssl_key)) => {
            builder.set_certificate(&*X509::from_pem(ssl_cert)?)?;
            builder.set_private_key(&*PKey::private_key_from_pem(ssl_key)?)?;
        }
        (None, Some(_)) => {
            bail_generic!("must provide both sslcert and sslkey, but only provided sslkey")
        }
        (Some(_), None) => {
            bail_generic!("must provide both sslcert and sslkey, but only provided sslcert")
        }
        _ => {}
    }
    if let Some(ssl_root_cert) = config.get_ssl_root_cert() {
        for cert in X509::stack_from_pem(ssl_root_cert)? {
            builder.cert_store_mut().add_cert(cert)?;
        }
    }

    let mut tls_connector = MakeTlsConnector::new(builder.build());

    // Configure hostname verification
    match (verify_mode, verify_hostname) {
        (SslVerifyMode::PEER, false) => tls_connector.set_callback(|connect, _| {
            connect.set_verify_hostname(false);
            Ok(())
        }),
        _ => {}
    }

    Ok(tls_connector)
}

/// The protocol versions and algorithms a rustls connector offers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TlsProfile {
    /// The aws-lc-rs provider defaults, with TLS 1.2 and 1.3.
    #[default]
    Default,
    /// TLS 1.3 only, preferring AES-256-GCM, with X25519MLKEM768 key exchange
    /// first and classical P-384 and X25519 as fallbacks. The handshake fails
    /// against a server without TLS 1.3.
    Strict,
}

impl TlsProfile {
    fn provider_and_versions(
        self,
    ) -> (
        CryptoProvider,
        &'static [&'static rustls::SupportedProtocolVersion],
    ) {
        let mut provider = rustls::crypto::aws_lc_rs::default_provider();
        match self {
            TlsProfile::Default => (provider, rustls::DEFAULT_VERSIONS),
            TlsProfile::Strict => {
                use rustls::crypto::aws_lc_rs::kx_group;
                provider
                    .cipher_suites
                    .retain(|s| s.version() == &rustls::version::TLS13);
                // A stable sort, so the other TLS 1.3 suites keep the provider's order.
                provider
                    .cipher_suites
                    .sort_by_key(|s| s.suite() != rustls::CipherSuite::TLS13_AES_256_GCM_SHA384);
                provider.kx_groups = vec![
                    kx_group::X25519MLKEM768,
                    kx_group::SECP384R1,
                    kx_group::X25519,
                ];
                static TLS13_ONLY: &[&rustls::SupportedProtocolVersion] =
                    &[&rustls::version::TLS13];
                (provider, TLS13_ONLY)
            }
        }
    }
}

impl FromStr for TlsProfile {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "default" => Ok(TlsProfile::Default),
            "strict" => Ok(TlsProfile::Strict),
            _ => Err(anyhow!(
                "invalid TLS profile {s:?}, expected \"default\" or \"strict\""
            )),
        }
    }
}

impl fmt::Display for TlsProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            TlsProfile::Default => "default",
            TlsProfile::Strict => "strict",
        })
    }
}

/// Creates a rustls TLS connector for the given
/// [`Config`](tokio_postgres::Config), verifying the server as [`make_tls`]
/// does for each `sslmode`.
///
/// The connector always uses the aws-lc-rs provider, independent of any
/// process-default rustls provider.
pub fn make_tls_rustls(config: &tokio_postgres::Config) -> Result<MakeRustlsConnect, TlsError> {
    make_tls_rustls_with_profile(config, TlsProfile::Default)
}

/// Like [`make_tls_rustls`], offering only the protocol versions and
/// algorithms of `profile`.
pub fn make_tls_rustls_with_profile(
    config: &tokio_postgres::Config,
    profile: TlsProfile,
) -> Result<MakeRustlsConnect, TlsError> {
    let (provider, versions) = profile.provider_and_versions();
    let provider = Arc::new(provider);

    // See `make_tls` for how each mode maps to peer and hostname verification.
    let (verify_peer, verify_hostname) = match config.get_ssl_mode() {
        SslMode::Disable | SslMode::Prefer => (false, false),
        SslMode::Require => (config.get_ssl_root_cert().is_some(), false),
        SslMode::VerifyCa => (true, false),
        SslMode::VerifyFull => (true, true),
        mode => bail_generic!(format!("unexpected sslmode {mode:?}")),
    };

    let verifier: Arc<dyn ServerCertVerifier> = if verify_peer {
        let mut root_store = rustls::RootCertStore::empty();
        let mut pinned = Vec::new();
        if let Some(ssl_root_cert) = config.get_ssl_root_cert() {
            for cert in CertificateDer::pem_slice_iter(ssl_root_cert) {
                let cert = cert.map_err(|e| anyhow!("failed to parse sslrootcert: {e}"))?;
                root_store
                    .add(cert.clone())
                    .map_err(|e| anyhow!("invalid sslrootcert: {e}"))?;
                pinned.push(cert);
            }
        } else if verify_hostname {
            // Without an sslrootcert, verify-full trusts the platform roots, as
            // libpq's `sslrootcert=system` does. Never combine them with a
            // pinned CA or a mode that skips the hostname: any publicly issued
            // certificate would then pass.
            let native = rustls_native_certs::load_native_certs();
            for error in &native.errors {
                tracing::warn!("failed to load native root certs: {error}");
            }
            root_store.add_parsable_certificates(native.certs);
        }
        if root_store.is_empty() {
            bail_generic!(format!(
                "sslmode {:?} requires sslrootcert or platform root certificates",
                config.get_ssl_mode()
            ));
        }
        let webpki = WebPkiServerVerifier::builder_with_provider(
            Arc::new(root_store),
            Arc::clone(&provider),
        )
        .build()
        .map_err(|e| anyhow!("failed to build certificate verifier: {e}"))?;
        // webpki checks name constraints against SANs only, so a CN match is
        // unsafe below a constrained CA. Platform roots never get the
        // fallback: publicly trusted leaves must carry a SAN.
        let cn_fallback = !pinned.is_empty() && !pinned.iter().any(has_name_constraints);
        Arc::new(PostgresServerVerifier {
            webpki,
            pinned,
            verify_hostname,
            cn_fallback,
        })
    } else {
        Arc::new(NoVerifier(provider.signature_verification_algorithms))
    };

    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .map_err(|e| anyhow!("failed to configure TLS protocol versions: {e}"))?
        .dangerous()
        .with_custom_certificate_verifier(verifier);

    let mut tls_config = match (config.get_ssl_cert(), config.get_ssl_key()) {
        (Some(ssl_cert), Some(ssl_key)) => {
            let certs = CertificateDer::pem_slice_iter(ssl_cert)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| anyhow!("failed to parse sslcert: {e}"))?;
            let key = PrivateKeyDer::from_pem_slice(ssl_key)
                .map_err(|e| anyhow!("failed to parse sslkey: {e}"))?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| anyhow!("failed to configure client certificate: {e}"))?
        }
        (None, Some(_)) => {
            bail_generic!("must provide both sslcert and sslkey, but only provided sslkey")
        }
        (Some(_), None) => {
            bail_generic!("must provide both sslcert and sslkey, but only provided sslcert")
        }
        (None, None) => builder.with_no_client_auth(),
    };
    // The openssl connector never resumes sessions. A resumed session skips
    // the verifier and trusts the certificate checked on the first handshake.
    tls_config.resumption = rustls::client::Resumption::disabled();

    Ok(MakeRustlsConnect {
        config: Arc::new(tls_config),
    })
}

/// A [`MakeTlsConnect`](tokio_postgres::tls::MakeTlsConnect) backed by rustls.
#[derive(Clone)]
pub struct MakeRustlsConnect {
    config: Arc<rustls::ClientConfig>,
}

impl<S> tokio_postgres::tls::MakeTlsConnect<S> for MakeRustlsConnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = RustlsTlsStream<S>;
    type TlsConnect = RustlsConnect;
    type Error = InvalidDnsNameError;

    fn make_tls_connect(&mut self, domain: &str) -> Result<RustlsConnect, InvalidDnsNameError> {
        // tokio-postgres passes the socket path, or an empty string, for Unix
        // socket connections. TLS is never negotiated over those, so any valid
        // name will do.
        let server_name = if domain.is_empty() || domain.starts_with('/') {
            ServerName::try_from("localhost").expect("valid DNS name")
        } else {
            ServerName::try_from(domain.to_owned())?
        };
        Ok(RustlsConnect {
            connector: TlsConnector::from(Arc::clone(&self.config)),
            server_name,
        })
    }
}

/// A [`TlsConnect`](tokio_postgres::tls::TlsConnect) for one server, created
/// by [`MakeRustlsConnect`].
pub struct RustlsConnect {
    connector: TlsConnector,
    server_name: ServerName<'static>,
}

impl<S> tokio_postgres::tls::TlsConnect<S> for RustlsConnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = RustlsTlsStream<S>;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = std::io::Result<RustlsTlsStream<S>>> + Send>>;

    fn connect(self, stream: S) -> Self::Future {
        Box::pin(async move {
            let stream = self.connector.connect(self.server_name, stream).await?;
            Ok(RustlsTlsStream(stream))
        })
    }
}

/// A rustls client stream that implements
/// [`TlsStream`](tokio_postgres::tls::TlsStream).
pub struct RustlsTlsStream<S>(tokio_rustls::client::TlsStream<S>);

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for RustlsTlsStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for RustlsTlsStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> tokio_postgres::tls::TlsStream for RustlsTlsStream<S> {
    fn channel_binding(&self) -> ChannelBinding {
        let (_, session) = self.0.get_ref();
        match session
            .peer_certificates()
            .and_then(|certs| certs.first())
            .and_then(tls_server_end_point)
        {
            Some(hash) => ChannelBinding::tls_server_end_point(hash),
            None => ChannelBinding::none(),
        }
    }
}

/// Computes the RFC 5929 `tls-server-end-point` channel binding for a DER
/// server certificate: its hash under the hash function of its signature
/// algorithm, with MD5 and SHA-1 upgraded to SHA-256.
///
/// Returns `None` for unparseable certificates and for signature algorithms
/// without a single hash function, such as Ed25519 and RSASSA-PSS. The openssl
/// connector reports no channel binding for those either.
fn tls_server_end_point(cert: &CertificateDer<'_>) -> Option<Vec<u8>> {
    use sha2::{Digest, Sha224, Sha256, Sha384, Sha512};
    use x509_cert::der::oid::ObjectIdentifier;
    use x509_cert::der::oid::db::rfc5912::*;

    // Absent from the const-oid database.
    const ECDSA_WITH_SHA_1: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.10045.4.1");

    let der = cert.as_ref();
    let oid = x509_cert::Certificate::from_der(der)
        .ok()?
        .signature_algorithm()
        .oid;
    let hash = match oid {
        MD_5_WITH_RSA_ENCRYPTION
        | SHA_1_WITH_RSA_ENCRYPTION
        | ECDSA_WITH_SHA_1
        | DSA_WITH_SHA_1
        | SHA_256_WITH_RSA_ENCRYPTION
        | ECDSA_WITH_SHA_256
        | DSA_WITH_SHA_256 => Sha256::digest(der).to_vec(),
        SHA_224_WITH_RSA_ENCRYPTION | ECDSA_WITH_SHA_224 | DSA_WITH_SHA_224 => {
            Sha224::digest(der).to_vec()
        }
        SHA_384_WITH_RSA_ENCRYPTION | ECDSA_WITH_SHA_384 => Sha384::digest(der).to_vec(),
        SHA_512_WITH_RSA_ENCRYPTION | ECDSA_WITH_SHA_512 => Sha512::digest(der).to_vec(),
        _ => return None,
    };
    Some(hash)
}

/// Verifies the server's certificate chain, and its hostname when
/// `verify_hostname` is set, accepting the certificate shapes that the openssl
/// connector accepts and webpki rejects.
#[derive(Debug)]
struct PostgresServerVerifier {
    webpki: Arc<WebPkiServerVerifier>,
    /// The sslrootcert entries. A server presenting one of these is trusted
    /// directly, which covers self-signed `CA:TRUE` server certificates.
    pinned: Vec<CertificateDer<'static>>,
    verify_hostname: bool,
    /// Whether verify-full may match the subject CN of a chain-validated leaf
    /// that has no DNS SAN.
    cn_fallback: bool,
}

impl ServerCertVerifier for PostgresServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let (result, cn_fallback) = if self.pinned.iter().any(|c| c == end_entity) {
            check_validity(end_entity, now)?;
            if !self.verify_hostname {
                return Ok(ServerCertVerified::assertion());
            }
            let cert = ParsedCertificate::try_from(end_entity)?;
            let result = rustls::client::verify_server_name(&cert, server_name)
                .map(|()| ServerCertVerified::assertion());
            // No issuer sits above a pinned certificate to constrain its name.
            (result, true)
        } else {
            let result = self.webpki.verify_server_cert(
                end_entity,
                intermediates,
                server_name,
                ocsp_response,
                now,
            );
            let constrained = intermediates.iter().any(has_name_constraints);
            (result, self.cn_fallback && !constrained)
        };
        // NOTE: `WebPkiServerVerifier` checks the name only after the chain
        // has validated, so a name error implies an otherwise valid chain.
        match result {
            Err(
                e @ rustls::Error::InvalidCertificate(
                    CertificateError::NotValidForName
                    | CertificateError::NotValidForNameContext { .. },
                ),
            ) => {
                if !self.verify_hostname
                    || (cn_fallback && common_name_matches(end_entity, server_name))
                {
                    Ok(ServerCertVerified::assertion())
                } else {
                    Err(e)
                }
            }
            result => result,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.webpki.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.webpki.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.webpki.supported_verify_schemes()
    }
}

/// Checks the validity period of a certificate that bypasses webpki.
fn check_validity(cert: &CertificateDer<'_>, now: UnixTime) -> Result<(), rustls::Error> {
    let cert = Certificate::from_der(cert)
        .map_err(|_| rustls::Error::InvalidCertificate(CertificateError::BadEncoding))?;
    let validity = cert.tbs_certificate().validity();
    let now = now.as_secs();
    if now < validity.not_before.to_unix_duration().as_secs() {
        return Err(rustls::Error::InvalidCertificate(
            CertificateError::NotValidYet,
        ));
    }
    if now > validity.not_after.to_unix_duration().as_secs() {
        return Err(rustls::Error::InvalidCertificate(CertificateError::Expired));
    }
    Ok(())
}

/// Whether `cert` has a nameConstraints extension. Unparseable certificates
/// count as constrained.
fn has_name_constraints(cert: &CertificateDer<'_>) -> bool {
    match Certificate::from_der(cert) {
        Ok(cert) => cert
            .tbs_certificate()
            .filter_extensions::<NameConstraints>()
            .next()
            .is_some(),
        Err(_) => true,
    }
}

/// Whether `server_name` exactly matches the certificate's subject CN, which
/// OpenSSL checks when the certificate has no DNS subjectAltName. Wildcard CNs
/// are not matched.
fn common_name_matches(cert: &CertificateDer<'_>, server_name: &ServerName<'_>) -> bool {
    let ServerName::DnsName(name) = server_name else {
        return false;
    };
    let Ok(cert) = Certificate::from_der(cert) else {
        return false;
    };
    let tbs = cert.tbs_certificate();
    let has_dns_san = match tbs.get_extension::<SubjectAltName>() {
        Ok(Some((_, san))) => san.0.iter().any(|n| matches!(n, GeneralName::DnsName(_))),
        Ok(None) => false,
        Err(_) => return false,
    };
    if has_dns_san {
        return false;
    }
    match tbs.subject().common_name() {
        Ok(Some(cn)) => cn.value().eq_ignore_ascii_case(name.as_ref()),
        _ => false,
    }
}

/// Accepts any server certificate, as openssl does with
/// `SslVerifyMode::NONE`. Handshake signatures are still checked against the
/// presented certificate's key.
#[derive(Debug)]
struct NoVerifier(WebPkiSupportedAlgorithms);

impl ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.0)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.0)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_schemes()
    }
}

pub struct Pkcs12Archive {
    pub der: Vec<u8>,
    pub pass: String,
}

impl Zeroize for Pkcs12Archive {
    fn zeroize(&mut self) {
        self.der.zeroize();
        self.pass.zeroize();
    }
}

impl Drop for Pkcs12Archive {
    fn drop(&mut self) {
        self.zeroize();
    }
}

impl Pkcs12Archive {
    pub fn into_parts(self) -> (Vec<u8>, String) {
        let mut md = std::mem::ManuallyDrop::new(self);
        let der = std::mem::take(&mut md.der);
        let pass = std::mem::take(&mut md.pass);
        (der, pass)
    }
}

/// Constructs an identity from a PEM-formatted key and certificate using OpenSSL.
pub fn pkcs12der_from_pem(
    key: &[u8],
    cert: &[u8],
) -> Result<Pkcs12Archive, openssl::error::ErrorStack> {
    let mut buf = Zeroizing::new(Vec::new());
    buf.extend(key);
    buf.push(b'\n');
    buf.extend(cert);
    let pem = buf.as_slice();
    let pkey = PKey::private_key_from_pem(pem)?;
    let mut certs = Stack::new()?;

    // `X509::stack_from_pem` in openssl as of at least versions <= 0.10.48
    // does not guarantee that it will either error or return at least 1
    // element; in fact, it doesn't if the `pem` is not a well-formed
    // representation of a PEM file. For example, if the represented file
    // contains a well-formed key but a malformed certificate.
    //
    // To circumvent this issue, if `X509::stack_from_pem` returns no
    // certificates, rely on getting the error message from
    // `X509::from_pem`.
    let mut cert_iter = X509::stack_from_pem(pem)?.into_iter();
    let cert = match cert_iter.next() {
        Some(cert) => cert,
        None => X509::from_pem(pem)?,
    };
    for cert in cert_iter {
        certs.push(cert)?;
    }
    // We build a PKCS #12 archive solely to have something to pass to
    // `reqwest::Identity::from_pkcs12_der`, so the password and friendly
    // name don't matter.
    let pass = String::new();
    let friendly_name = "";
    let der = Pkcs12::builder()
        .name(friendly_name)
        .pkey(&pkey)
        .cert(&cert)
        .ca(certs)
        .build2(&pass)?
        .to_der()?;
    Ok(Pkcs12Archive { der, pass })
}

/// The environment variable that names the CA bundle trusted by OpenSSL's
/// default verify paths, `openssl-probe` and `rustls-native-certs`.
pub const SSL_CERT_FILE: &str = "SSL_CERT_FILE";

/// Makes TLS clients in this process trust the PEM-encoded CA certificates in
/// `path` in addition to the system's CAs, and returns the path of the merged
/// bundle.
///
/// # Safety
///
/// Sets [`SSL_CERT_FILE`] in the process environment, so it must be called
/// before the process spawns any threads.
pub unsafe fn install_additional_trust_bundle(path: &Path) -> Result<PathBuf, anyhow::Error> {
    let additional = std::fs::read(path)
        .with_context(|| format!("reading additional trust bundle {}", path.display()))?;
    // Reads `SSL_CERT_FILE` and `SSL_CERT_DIR` when either is set, and the
    // platform's store otherwise. Once `SSL_CERT_FILE` points at the merged
    // bundle, clients stop reading the platform's store, so a certificate
    // that fails to load here would silently stop being trusted.
    let system = rustls_native_certs::load_native_certs();
    if let Some(err) = system.errors.first() {
        anyhow::bail!(
            "loading system CA certificates: {err} ({} errors)",
            system.errors.len()
        );
    }
    if system.certs.is_empty() {
        anyhow::bail!("no system CA certificates found");
    }
    let merged = merge_trust_bundles(system.certs, &additional)
        .with_context(|| format!("parsing additional trust bundle {}", path.display()))?;
    // The temporary directory may be shared with other users, as under the
    // process orchestrator. Writing to a predictable name there would let
    // another user pre-create the file and keep write access to the CAs this
    // process trusts, so create it exclusively under a random name.
    // NOTE: the clusterd and environmentd entrypoints match this name to remove
    // bundles that earlier runs left in a `/tmp` that outlives restarts.
    let mut file = tempfile::Builder::new()
        .prefix("mz-trust-bundle-")
        .suffix(".pem")
        .tempfile()
        .context("creating merged CA bundle")?;
    file.write_all(merged.as_bytes())
        .with_context(|| format!("writing merged CA bundle {}", file.path().display()))?;
    let (_, merged_path) = file.keep().context("keeping merged CA bundle")?;
    // SAFETY: the caller guarantees that the process has not spawned threads.
    unsafe { std::env::set_var(SSL_CERT_FILE, &merged_path) };
    Ok(merged_path)
}

/// Encodes the `system` certificates followed by the PEM certificates in
/// `additional` as one PEM bundle.
fn merge_trust_bundles(
    system: Vec<CertificateDer<'static>>,
    additional: &[u8],
) -> Result<String, anyhow::Error> {
    let additional = CertificateDer::pem_slice_iter(additional)
        .collect::<Result<Vec<_>, _>>()
        .context("decoding PEM")?;
    if additional.is_empty() {
        anyhow::bail!("no PEM-encoded certificates found");
    }
    // Parse each certificate as a trust anchor, as rustls does when it builds
    // a verifier.
    for cert in &additional {
        RootCertStore::empty().add(cert.clone())?;
    }
    let pems: Vec<_> = system
        .iter()
        .chain(&additional)
        .map(|cert| pem::Pem::new("CERTIFICATE", cert.as_ref()))
        .collect();
    Ok(pem::encode_many(&pems))
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::net::{SocketAddr, TcpListener};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use openssl::asn1::{Asn1Integer, Asn1Time};
    use openssl::bn::{BigNum, MsbOption};
    use openssl::ec::{EcGroup, EcKey};
    use openssl::hash::MessageDigest;
    use openssl::nid::Nid;
    use openssl::pkey::Private;
    use openssl::rsa::Rsa;
    use openssl::ssl::{SslAcceptor, SslAcceptorBuilder, SslVersion};
    use openssl::x509::X509Extension;
    use openssl::x509::X509NameBuilder;
    use openssl::x509::extension::{BasicConstraints, SubjectAlternativeName};
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpStream;
    use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};

    use super::*;

    /// A throwaway CA that can issue leaf certificates.
    struct TestCa {
        cert: X509,
        key: PKey<Private>,
    }

    fn random_serial() -> Asn1Integer {
        let mut bn = BigNum::new().unwrap();
        bn.rand(64, MsbOption::MAYBE_ZERO, false).unwrap();
        bn.to_asn1_integer().unwrap()
    }

    impl TestCa {
        fn new() -> TestCa {
            // OpenSSL finds an issuer by subject name, so CAs that share a
            // name shadow each other in one trust store.
            static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            TestCa::with_cn(&format!("mz-tls-util test CA {id}"))
        }

        /// A self-signed `CA:TRUE` certificate with no subjectAltName, the
        /// shape of PostgreSQL's documented self-signed server certificate.
        fn with_cn(cn: &str) -> TestCa {
            TestCa::build(cn, None, None)
        }

        /// An intermediate CA issued by `self`, permitted to issue only for
        /// names under `permitted_dns`.
        fn constrained_intermediate(&self, permitted_dns: &str) -> TestCa {
            TestCa::build(
                "mz-tls-util test intermediate",
                Some(self),
                Some(permitted_dns),
            )
        }

        fn build(cn: &str, issuer: Option<&TestCa>, permitted_dns: Option<&str>) -> TestCa {
            let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
            let mut name = X509NameBuilder::new().unwrap();
            name.append_entry_by_text("CN", cn).unwrap();
            let name = name.build();
            let mut builder = X509::builder().unwrap();
            builder.set_version(2).unwrap();
            builder.set_serial_number(&random_serial()).unwrap();
            builder.set_subject_name(&name).unwrap();
            builder
                .set_issuer_name(issuer.map_or(&*name, |i| i.cert.subject_name()))
                .unwrap();
            builder.set_pubkey(&key).unwrap();
            builder
                .set_not_before(&Asn1Time::days_from_now(0).unwrap())
                .unwrap();
            builder
                .set_not_after(&Asn1Time::days_from_now(1).unwrap())
                .unwrap();
            builder
                .append_extension(BasicConstraints::new().critical().ca().build().unwrap())
                .unwrap();
            if let Some(dns) = permitted_dns {
                #[allow(deprecated)] // rust-openssl has no nameConstraints builder
                let ext = X509Extension::new_nid(
                    None,
                    None,
                    Nid::NAME_CONSTRAINTS,
                    &format!("critical,permitted;DNS:{dns}"),
                )
                .unwrap();
                builder.append_extension(ext).unwrap();
            }
            builder
                .sign(issuer.map_or(&key, |i| &i.key), MessageDigest::sha256())
                .unwrap();
            TestCa {
                cert: builder.build(),
                key,
            }
        }

        /// Issues a leaf certificate, returning its PEM cert and PKCS#8 key.
        fn issue(&self, cn: &str, dns_san: Option<&str>) -> (Vec<u8>, Vec<u8>) {
            let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
            let mut name = X509NameBuilder::new().unwrap();
            name.append_entry_by_text("CN", cn).unwrap();
            let name = name.build();
            let mut builder = X509::builder().unwrap();
            builder.set_version(2).unwrap();
            builder.set_serial_number(&random_serial()).unwrap();
            builder.set_subject_name(&name).unwrap();
            builder.set_issuer_name(self.cert.subject_name()).unwrap();
            builder.set_pubkey(&key).unwrap();
            builder
                .set_not_before(&Asn1Time::days_from_now(0).unwrap())
                .unwrap();
            builder
                .set_not_after(&Asn1Time::days_from_now(1).unwrap())
                .unwrap();
            if let Some(dns) = dns_san {
                let san = SubjectAlternativeName::new()
                    .dns(dns)
                    .build(&builder.x509v3_context(Some(&self.cert), None))
                    .unwrap();
                builder.append_extension(san).unwrap();
            }
            builder.sign(&self.key, MessageDigest::sha256()).unwrap();
            (
                builder.build().to_pem().unwrap(),
                key.private_key_to_pem_pkcs8().unwrap(),
            )
        }
    }

    /// Starts a blocking OpenSSL TLS server on an ephemeral port, serving
    /// connections one at a time on a background thread. Each connection
    /// receives "ok" once the server side of the handshake has completed. When
    /// `client_ca_pem` is given the server requires a client certificate
    /// signed by that CA, so the "ok" also confirms the client presented one.
    fn run_tls_server(cert_pem: &[u8], key_pem: &[u8], client_ca_pem: Option<&[u8]>) -> SocketAddr {
        serve_tls(tls_acceptor(cert_pem, key_pem, client_ca_pem).build())
    }

    fn tls_acceptor(
        cert_pem: &[u8],
        key_pem: &[u8],
        client_ca_pem: Option<&[u8]>,
    ) -> SslAcceptorBuilder {
        let mut acceptor = SslAcceptor::mozilla_intermediate_v5(SslMethod::tls_server()).unwrap();
        let mut chain = X509::stack_from_pem(cert_pem).unwrap().into_iter();
        acceptor.set_certificate(&chain.next().unwrap()).unwrap();
        for intermediate in chain {
            acceptor.add_extra_chain_cert(intermediate).unwrap();
        }
        acceptor
            .set_private_key(&PKey::private_key_from_pem(key_pem).unwrap())
            .unwrap();
        if let Some(ca_pem) = client_ca_pem {
            for cert in X509::stack_from_pem(ca_pem).unwrap() {
                acceptor.cert_store_mut().add_cert(cert).unwrap();
            }
            acceptor.set_verify(SslVerifyMode::PEER | SslVerifyMode::FAIL_IF_NO_PEER_CERT);
        }
        acceptor
    }

    fn serve_tls(acceptor: SslAcceptor) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            // Server-side errors are ignored so one bad connection can't kill
            // the server thread. The client observes any failure as a missing
            // "ok" in `assert_server_ok`.
            for stream in listener.incoming().flatten() {
                if let Ok(mut tls) = acceptor.accept(stream) {
                    let _ = tls.write_all(b"ok");
                    let _ = tls.shutdown();
                }
            }
        });
        addr
    }

    /// Connects to `addr` and performs a TLS handshake that verifies the
    /// server as `host`.
    async fn handshake<M: MakeTlsConnect<TcpStream>>(
        mut make: M,
        host: &str,
        addr: SocketAddr,
    ) -> Result<M::Stream, Box<dyn std::error::Error + Sync + Send>> {
        let connect = make.make_tls_connect(host).map_err(Into::into)?;
        let tcp = TcpStream::connect(addr).await?;
        connect.connect(tcp).await.map_err(Into::into)
    }

    async fn openssl_connect(
        config: &tokio_postgres::Config,
        host: &str,
        addr: SocketAddr,
    ) -> postgres_openssl::TlsStream<TcpStream> {
        handshake(make_tls(config).unwrap(), host, addr)
            .await
            .expect("openssl handshake failed")
    }

    async fn rustls_connect(
        config: &tokio_postgres::Config,
        host: &str,
        addr: SocketAddr,
    ) -> RustlsTlsStream<TcpStream> {
        handshake(make_tls_rustls(config).unwrap(), host, addr)
            .await
            .expect("rustls handshake failed")
    }

    async fn assert_server_ok<S: AsyncRead + Unpin>(mut tls: S) {
        let mut buf = [0u8; 2];
        tls.read_exact(&mut buf)
            .await
            .expect("server did not complete the handshake");
        assert_eq!(&buf, b"ok");
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // uses the network and openssl FFI
    async fn verify_full_trusts_default_store() {
        let ca = TestCa::new();
        let (server_cert, server_key) = ca.issue("server", Some("localhost"));

        let mut ca_file = tempfile::NamedTempFile::new().unwrap();
        ca_file.write_all(&ca.cert.to_pem().unwrap()).unwrap();
        // SAFETY: the environment is process global. nextest, which CI uses,
        // runs each test in its own process. Under plain `cargo test` this can
        // race with other tests reading the environment.
        unsafe { std::env::set_var("SSL_CERT_FILE", ca_file.path()) };

        let addr = run_tls_server(&server_cert, &server_key, None);
        let mut config = tokio_postgres::Config::new();
        config.ssl_mode(SslMode::VerifyFull);

        assert_server_ok(openssl_connect(&config, "localhost", addr).await).await;
        assert_server_ok(rustls_connect(&config, "localhost", addr).await).await;

        // Platform roots never get the CN fallback.
        let (cn_only_cert, cn_only_key) = ca.issue("localhost", None);
        let addr = run_tls_server(&cn_only_cert, &cn_only_key, None);
        let rustls = make_tls_rustls(&config).unwrap();
        assert_handshake(rustls, "localhost", addr, false, "CN-only leaf").await;
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // uses the network and openssl FFI
    async fn client_certs_accepted() {
        let ca = TestCa::new();
        let (server_cert, server_key) = ca.issue("server", Some("localhost"));
        let (client_cert, client_key) = ca.issue("client", None);
        let ca_pem = ca.cert.to_pem().unwrap();

        let addr = run_tls_server(&server_cert, &server_key, Some(&ca_pem));
        let mut config = tokio_postgres::Config::new();
        config.ssl_mode(SslMode::VerifyFull);
        config.ssl_root_cert(&ca_pem);
        config.ssl_cert(&client_cert);
        config.ssl_key(&client_key);

        assert_server_ok(openssl_connect(&config, "localhost", addr).await).await;
        assert_server_ok(rustls_connect(&config, "localhost", addr).await).await;
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // uses the network and openssl FFI
    async fn ssl_modes_verify_the_same_as_openssl() {
        let ca = TestCa::new();
        let other_ca = TestCa::new();
        let (server_cert, server_key) = ca.issue("server", Some("localhost"));
        let addr = run_tls_server(&server_cert, &server_key, None);

        // (sslmode, sslrootcert, host, expect success)
        let cases = [
            (SslMode::Prefer, None, "wrong.example", true),
            (SslMode::Require, None, "wrong.example", true),
            (SslMode::Require, Some(&ca), "wrong.example", true),
            (SslMode::Require, Some(&other_ca), "localhost", false),
            (SslMode::VerifyCa, Some(&ca), "wrong.example", true),
            (SslMode::VerifyCa, Some(&other_ca), "localhost", false),
            (SslMode::VerifyFull, Some(&ca), "localhost", true),
            (SslMode::VerifyFull, Some(&ca), "wrong.example", false),
        ];
        assert_cases_match_openssl(addr, &cases).await;
    }

    #[mz_ore::test]
    fn strict_profile_offers_only_tls13_and_cnsa_groups() {
        let (provider, versions) = TlsProfile::Strict.provider_and_versions();
        assert_eq!(versions, [&rustls::version::TLS13]);
        let suites: Vec<_> = provider.cipher_suites.iter().map(|s| s.suite()).collect();
        assert_eq!(
            suites.first(),
            Some(&rustls::CipherSuite::TLS13_AES_256_GCM_SHA384)
        );
        assert!(
            provider
                .cipher_suites
                .iter()
                .all(|s| s.version() == &rustls::version::TLS13),
            "non-TLS 1.3 suite offered: {suites:?}"
        );
        let groups: Vec<_> = provider.kx_groups.iter().map(|g| g.name()).collect();
        assert_eq!(
            groups,
            [
                rustls::NamedGroup::X25519MLKEM768,
                rustls::NamedGroup::secp384r1,
                rustls::NamedGroup::X25519,
            ]
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // uses the network and openssl FFI
    async fn strict_profile_negotiates_tls13_and_refuses_tls12() {
        let ca = TestCa::new();
        let (server_cert, server_key) = ca.issue("server", Some("localhost"));
        let mut config = tokio_postgres::Config::new();
        config.ssl_mode(SslMode::VerifyFull);
        config.ssl_root_cert(&ca.cert.to_pem().unwrap());

        let addr = run_tls_server(&server_cert, &server_key, None);
        let make = make_tls_rustls_with_profile(&config, TlsProfile::Strict).unwrap();
        let tls = handshake(make, "localhost", addr).await.unwrap();
        let (_, session) = tls.0.get_ref();
        assert_eq!(
            session.protocol_version(),
            Some(rustls::ProtocolVersion::TLSv1_3)
        );
        assert_eq!(
            session.negotiated_cipher_suite().map(|s| s.suite()),
            Some(rustls::CipherSuite::TLS13_AES_256_GCM_SHA384)
        );
        assert_server_ok(tls).await;

        let mut tls12_only = tls_acceptor(&server_cert, &server_key, None);
        tls12_only
            .set_max_proto_version(Some(SslVersion::TLS1_2))
            .unwrap();
        let addr = serve_tls(tls12_only.build());
        let default = make_tls_rustls(&config).unwrap();
        assert_handshake(default, "localhost", addr, true, "default against TLS 1.2").await;
        let strict = make_tls_rustls_with_profile(&config, TlsProfile::Strict).unwrap();
        assert_handshake(strict, "localhost", addr, false, "strict against TLS 1.2").await;
    }

    /// Certificates made with PostgreSQL's documented `openssl` recipes: a
    /// self-signed `CA:TRUE` certificate used as both server certificate and
    /// sslrootcert, and a CA-issued leaf with only a CN.
    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // uses the network and openssl FFI
    async fn postgres_recipe_certs_verify_the_same_as_openssl() {
        let self_signed = TestCa::with_cn("localhost");
        let addr = run_tls_server(
            &self_signed.cert.to_pem().unwrap(),
            &self_signed.key.private_key_to_pem_pkcs8().unwrap(),
            None,
        );
        let cases = [
            (SslMode::Require, Some(&self_signed), "wrong.example", true),
            (SslMode::VerifyCa, Some(&self_signed), "wrong.example", true),
            (SslMode::VerifyFull, Some(&self_signed), "localhost", true),
            (
                SslMode::VerifyFull,
                Some(&self_signed),
                "wrong.example",
                false,
            ),
        ];
        assert_cases_match_openssl(addr, &cases).await;

        let ca = TestCa::new();
        let (server_cert, server_key) = ca.issue("localhost", None);
        let addr = run_tls_server(&server_cert, &server_key, None);
        let cases = [
            (SslMode::VerifyCa, Some(&ca), "wrong.example", true),
            (SslMode::VerifyFull, Some(&ca), "localhost", true),
            (SslMode::VerifyFull, Some(&ca), "wrong.example", false),
        ];
        assert_cases_match_openssl(addr, &cases).await;
    }

    /// webpki ignores name constraints when matching a subject CN, so the CN
    /// fallback must not let a constrained CA issue for an outside host.
    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // uses the network and openssl FFI
    async fn cn_fallback_respects_name_constraints() {
        let root = TestCa::new();
        let intermediate = root.constrained_intermediate("allowed.example");
        let serve = |cn: &str, san: Option<&str>| {
            let (mut cert, key) = intermediate.issue(cn, san);
            cert.extend(intermediate.cert.to_pem().unwrap());
            run_tls_server(&cert, &key, None)
        };

        let outside_cn = serve("victim.example", None);
        let outside_san = serve("victim.example", Some("victim.example"));
        let inside_san = serve("db.allowed.example", Some("db.allowed.example"));
        let cases = [
            (outside_cn, "victim.example", false),
            (outside_san, "victim.example", false),
            (inside_san, "db.allowed.example", true),
        ];
        for (addr, host, expect_ok) in cases {
            assert_cases_match_openssl(
                addr,
                &[(SslMode::VerifyFull, Some(&root), host, expect_ok)],
            )
            .await;
        }

        // Stricter than openssl, which checks the CN against the constraint:
        // any constrained CA disables the CN fallback.
        let inside_cn = serve("db.allowed.example", None);
        let mut config = tokio_postgres::Config::new();
        config.ssl_mode(SslMode::VerifyFull);
        config.ssl_root_cert(&root.cert.to_pem().unwrap());
        let rustls = make_tls_rustls(&config).unwrap();
        assert_handshake(rustls, "db.allowed.example", inside_cn, false, "inside CN").await;
    }

    /// With an sslrootcert, roots from the default store must not be trusted,
    /// or any publicly issued certificate would pass verify-ca. Only rustls is
    /// checked: the openssl connector's default paths differ between
    /// `cargo test` and the shipped binaries.
    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // uses the network and openssl FFI
    async fn sslrootcert_excludes_default_store() {
        let public_ca = TestCa::new();
        let pinned_ca = TestCa::new();
        let (server_cert, server_key) = public_ca.issue("server", Some("localhost"));

        let mut ca_file = tempfile::NamedTempFile::new().unwrap();
        ca_file
            .write_all(&public_ca.cert.to_pem().unwrap())
            .unwrap();
        // SAFETY: see `verify_full_trusts_default_store`.
        unsafe { std::env::set_var("SSL_CERT_FILE", ca_file.path()) };

        let addr = run_tls_server(&server_cert, &server_key, None);
        for mode in [SslMode::Require, SslMode::VerifyCa, SslMode::VerifyFull] {
            let mut config = tokio_postgres::Config::new();
            config.ssl_mode(mode);
            config.ssl_root_cert(&pinned_ca.cert.to_pem().unwrap());
            let rustls = make_tls_rustls(&config).unwrap();
            assert_handshake(rustls, "localhost", addr, false, &format!("{mode:?}")).await;
        }

        let mut config = tokio_postgres::Config::new();
        config.ssl_mode(SslMode::VerifyCa);
        assert!(
            make_tls_rustls(&config).is_err(),
            "verify-ca without sslrootcert must not trust the default store"
        );
    }

    /// Checks that each (sslmode, sslrootcert, host, expect success) case
    /// against the server at `addr` gives the same result for both connectors.
    async fn assert_cases_match_openssl(
        addr: SocketAddr,
        cases: &[(SslMode, Option<&TestCa>, &str, bool)],
    ) {
        for &(mode, root, host, expect_ok) in cases {
            let mut config = tokio_postgres::Config::new();
            config.ssl_mode(mode);
            if let Some(root) = root {
                config.ssl_root_cert(&root.cert.to_pem().unwrap());
            }
            let case = format!("{mode:?} root={} host={host}", root.is_some());
            let openssl = make_tls(&config).unwrap();
            assert_handshake(openssl, host, addr, expect_ok, &format!("openssl {case}")).await;
            let rustls = make_tls_rustls(&config).unwrap();
            assert_handshake(rustls, host, addr, expect_ok, &format!("rustls {case}")).await;
        }
    }

    async fn assert_handshake<M: MakeTlsConnect<TcpStream>>(
        make: M,
        host: &str,
        addr: SocketAddr,
        expect_ok: bool,
        case: &str,
    ) {
        match handshake(make, host, addr).await {
            Ok(tls) => {
                assert!(expect_ok, "{case}: handshake succeeded");
                // Reading the server's reply also keeps the server from writing
                // to a connection the client has already reset.
                assert_server_ok(tls).await;
            }
            Err(e) => assert!(!expect_ok, "{case}: handshake failed: {e}"),
        }
    }

    /// A minimal certificate whose signature algorithm is `key`'s under `digest`.
    fn signed_der(key: &PKey<Private>, digest: MessageDigest) -> Vec<u8> {
        let mut builder = X509::builder().unwrap();
        builder.set_serial_number(&random_serial()).unwrap();
        builder.set_pubkey(key).unwrap();
        builder
            .set_not_before(&Asn1Time::days_from_now(0).unwrap())
            .unwrap();
        builder
            .set_not_after(&Asn1Time::days_from_now(1).unwrap())
            .unwrap();
        builder.sign(key, digest).unwrap();
        builder.build().to_der().unwrap()
    }

    /// Checks the digest against openssl's `X509_digest`, which is what
    /// postgres-openssl sends.
    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // openssl FFI
    fn tls_server_end_point_digests() {
        let rsa = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let p256 = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).unwrap();
        let ec = PKey::from_ec_key(EcKey::generate(&p256).unwrap()).unwrap();
        let ed = PKey::generate_ed25519().unwrap();
        let (sha1, sha224, sha256, sha384, sha512) = (
            MessageDigest::sha1(),
            MessageDigest::sha224(),
            MessageDigest::sha256(),
            MessageDigest::sha384(),
            MessageDigest::sha512(),
        );
        // (key, signature hash, expected binding hash)
        let cases = [
            (&rsa, sha1, Some(sha256)),
            (&rsa, sha224, Some(sha224)),
            (&rsa, sha256, Some(sha256)),
            (&rsa, sha384, Some(sha384)),
            (&rsa, sha512, Some(sha512)),
            (&ec, sha256, Some(sha256)),
            (&ec, sha384, Some(sha384)),
            (&ed, MessageDigest::null(), None),
        ];
        for (i, (key, sign, expected)) in cases.into_iter().enumerate() {
            let der = signed_der(key, sign);
            let expected =
                expected.map(|md| X509::from_der(&der).unwrap().digest(md).unwrap().to_vec());
            let actual = tls_server_end_point(&CertificateDer::from(der));
            assert_eq!(actual, expected, "case {i}");
        }
    }

    #[mz_ore::test]
    fn tls_server_end_point_rejects_garbage() {
        let garbage = CertificateDer::from(vec![0x30, 0x00]);
        assert_eq!(tls_server_end_point(&garbage), None);
    }

    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // uses openssl FFI
    fn merge_trust_bundles_appends_to_system_bundle() {
        let system = CertificateDer::from_pem_slice(&TestCa::new().cert.to_pem().unwrap()).unwrap();
        let additional = TestCa::new().cert.to_pem().unwrap();

        let merged = merge_trust_bundles(vec![system.clone()], &additional).unwrap();
        let certs = CertificateDer::pem_slice_iter(merged.as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            certs,
            vec![system, CertificateDer::from_pem_slice(&additional).unwrap()]
        );
    }

    #[mz_ore::test]
    #[cfg_attr(miri, ignore)] // uses openssl FFI
    fn merge_trust_bundles_rejects_bundle_without_certificates() {
        let system = CertificateDer::from_pem_slice(&TestCa::new().cert.to_pem().unwrap()).unwrap();
        let not_x509 = b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        for additional in [&b""[..], b"not a certificate", not_x509] {
            assert!(
                merge_trust_bundles(vec![system.clone()], additional).is_err(),
                "accepted {:?}",
                String::from_utf8_lossy(additional)
            );
        }
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // uses the network and openssl FFI
    async fn additional_trust_bundle_keeps_system_roots() {
        let system_ca = TestCa::new();
        let additional_ca = TestCa::new();

        let mut system_file = tempfile::NamedTempFile::new().unwrap();
        system_file
            .write_all(&system_ca.cert.to_pem().unwrap())
            .unwrap();
        let mut additional_file = tempfile::NamedTempFile::new().unwrap();
        additional_file
            .write_all(&additional_ca.cert.to_pem().unwrap())
            .unwrap();
        // SAFETY: the environment is process global. nextest, which CI uses,
        // runs each test in its own process. Under plain `cargo test` this can
        // race with other tests reading the environment.
        let merged_path = unsafe {
            std::env::set_var(SSL_CERT_FILE, system_file.path());
            install_additional_trust_bundle(additional_file.path()).unwrap()
        };
        assert_eq!(
            std::env::var_os(SSL_CERT_FILE),
            Some(merged_path.clone().into())
        );

        let mut config = tokio_postgres::Config::new();
        config.ssl_mode(SslMode::VerifyFull);
        for ca in [&system_ca, &additional_ca] {
            let (server_cert, server_key) = ca.issue("server", Some("localhost"));
            let addr = run_tls_server(&server_cert, &server_key, None);
            assert_server_ok(openssl_connect(&config, "localhost", addr).await).await;
        }
        std::fs::remove_file(merged_path).unwrap();
    }

    #[mz_ore::test]
    fn pkcs12_archive_needs_drop() {
        assert!(std::mem::needs_drop::<Pkcs12Archive>());
    }

    #[mz_ore::test]
    fn pkcs12_archive_zeroize_clears_fields() {
        let mut archive = Pkcs12Archive {
            der: vec![0xDE, 0xAD, 0xBE, 0xEF],
            pass: String::from("hunter2"),
        };

        archive.zeroize();

        assert!(archive.der.is_empty(), "der was not zeroed");
        assert!(archive.pass.is_empty(), "pass was not zeroed");
    }

    #[mz_ore::test]
    fn pkcs12_archive_implements_zeroize() {
        fn assert_zeroize<T: mz_ore::secure::Zeroize>() {}
        assert_zeroize::<Pkcs12Archive>();
    }
}
