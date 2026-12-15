// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Workload identity federation for GCP connections.
//!
//! A connection authenticates with a service-account key or with workload
//! identity federation, which exchanges the deployment's own identity for a
//! short-lived Google access token. [`GcpSubjectTokenSource`] is where the
//! subject token of that exchange comes from:
//!
//! * A signed AWS `GetCallerIdentity` request, made as the AWS connection
//!   role under a session name. Google replays it to learn who signed it.
//! * An OIDC token that the platform keeps fresh in a file, such as a
//!   projected Kubernetes service account token. The file is read on every
//!   exchange, because the platform replaces it before the token in it
//!   expires.
//!
//! It is critical for security that the operator of the Materialize service
//! chooses the source and never a SQL user, who could otherwise present any
//! file or identity the process can reach.
//!
//! A user binds access to the session name of their own connection, so any
//! other session name impersonates another tenant. `UNTRUSTED_SESSION_NAME`
//! contains no environment ID, so a provider that admits it admits every
//! environment that shares the AWS connection role, and a resource its
//! credentials can reach is open to all of them. Validation rejects a
//! connection whose service account that identity can impersonate. Without
//! impersonation a federated token is issued to any identity the provider
//! admits, and only the IAM bindings on each resource decide what it can do.
//! The check for that case belongs to the connection that knows the resource.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;

use anyhow::{Context, anyhow};
use aws_config::sts::AssumeRoleProvider;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use aws_sigv4::http_request::{SignableBody, SignableRequest, SigningSettings, sign};
use aws_sigv4::sign::v4;
use aws_smithy_runtime_api::client::identity::Identity as AwsIdentity;
use google_cloud_auth::credentials::subject_token::{
    Builder as SubjectTokenBuilder, SubjectToken, SubjectTokenProvider,
};
use google_cloud_auth::credentials::{Credentials, external_account};
use google_cloud_auth::errors::SubjectTokenProviderError;
use mz_ore::error::ErrorExt;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::connections::ConnectionContext;
use crate::connections::gcp::GCP_SCOPE;

const AWS_SUBJECT_TOKEN_TYPE: &str = "urn:ietf:params:aws:token-type:aws4_request";

const JWT_SUBJECT_TOKEN_TYPE: &str = "urn:ietf:params:oauth:token-type:jwt";

pub(super) const UNTRUSTED_SESSION_NAME: &str = "materialize-trust-check";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, Hash)]
pub struct GcpWorkloadIdentity {
    /// The resource name of the workload identity pool provider, in the form
    /// `projects/<number>/locations/global/workloadIdentityPools/<pool>/providers/<provider>`.
    pub provider: String,
    /// The service account to impersonate with the federated token.
    pub service_account: Option<String>,
}

/// WARNING: chosen by the operator, never by a SQL user. See the module docs.
#[derive(Debug, Clone)]
pub enum GcpSubjectTokenSource {
    AwsConnectionRole { role_arn: String },
    File(PathBuf),
}

impl GcpWorkloadIdentity {
    /// The audience of the token exchange, which names the provider.
    pub fn audience(&self) -> String {
        format!("//iam.googleapis.com/{}", self.provider)
    }

    /// DANGEROUS: a session name other than the one of the user's own
    /// connection impersonates another tenant, see the module docs.
    pub(super) async fn dangerously_load_credentials(
        &self,
        connection_context: &ConnectionContext,
        session_name: &str,
    ) -> Result<Credentials, anyhow::Error> {
        let builder = match connection_context.gcp_subject_token_source() {
            None => anyhow::bail!(
                "this deployment has no identity to present to a workload identity provider"
            ),
            Some(GcpSubjectTokenSource::File(path)) => {
                external_account::ProgrammaticBuilder::new(Arc::new(FileSubjectTokenProvider {
                    path,
                }))
                .with_subject_token_type(JWT_SUBJECT_TOKEN_TYPE)
            }
            Some(GcpSubjectTokenSource::AwsConnectionRole { role_arn }) => {
                let sdk_config = mz_aws_util::defaults().load().await;
                let region = sdk_config
                    .region()
                    .ok_or_else(|| anyhow!("no AWS region configured"))?
                    .to_string();
                let credentials = AssumeRoleProvider::builder(role_arn)
                    .configure(&sdk_config)
                    .session_name(session_name)
                    .build()
                    .await;
                external_account::ProgrammaticBuilder::new(Arc::new(AwsSubjectTokenProvider {
                    credentials: SharedCredentialsProvider::new(credentials),
                    region,
                    audience: self.audience(),
                }))
                .with_subject_token_type(AWS_SUBJECT_TOKEN_TYPE)
            }
        };
        self.build_credentials(builder)
    }

    fn build_credentials(
        &self,
        builder: external_account::ProgrammaticBuilder,
    ) -> Result<Credentials, anyhow::Error> {
        let mut builder = builder
            .with_audience(self.audience())
            .with_scopes([GCP_SCOPE]);
        if let Some(service_account) = &self.service_account {
            builder = builder.with_target_principal(service_account);
        }
        builder
            .build()
            .context("building workload identity credentials")
    }
}

/// Fetches an access token, which runs the whole exchange.
pub(super) async fn access_token(credentials: &Credentials) -> Result<(), anyhow::Error> {
    credentials
        .headers(http::Extensions::new())
        .await
        .context("fetching an access token")?;
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("{}", .cause.display_with_causes())]
struct SubjectTokenError {
    cause: anyhow::Error,
    transient: bool,
}

impl SubjectTokenProviderError for SubjectTokenError {
    fn is_transient(&self) -> bool {
        self.transient
    }
}

#[derive(Debug)]
struct AwsSubjectTokenProvider {
    credentials: SharedCredentialsProvider,
    region: String,
    audience: String,
}

impl SubjectTokenProvider for AwsSubjectTokenProvider {
    type Error = SubjectTokenError;

    async fn subject_token(&self) -> Result<SubjectToken, SubjectTokenError> {
        let credentials =
            self.credentials
                .provide_credentials()
                .await
                .map_err(|e| SubjectTokenError {
                    cause: anyhow!(e).context("assuming the AWS connection role"),
                    transient: true,
                })?;
        let token = aws_subject_token(
            &credentials.into(),
            &self.region,
            &self.audience,
            SystemTime::now(),
        )
        .map_err(|cause| SubjectTokenError {
            cause,
            transient: false,
        })?;
        Ok(SubjectTokenBuilder::new(token).build())
    }
}

/// Serializes a signed `GetCallerIdentity` request in the form Google's
/// security token service accepts as an AWS subject token.
fn aws_subject_token(
    identity: &AwsIdentity,
    region: &str,
    audience: &str,
    time: SystemTime,
) -> Result<String, anyhow::Error> {
    let host = format!("sts.{region}.amazonaws.com");
    let url = format!("https://{host}/?Action=GetCallerIdentity&Version=2011-06-15");
    // NOTE: Signing the audience binds the request to one provider. Without
    // it, whoever receives this token could present it to a different pool.
    let headers = [
        ("host", host.as_str()),
        ("x-goog-cloud-target-resource", audience),
    ];
    let params = v4::SigningParams::builder()
        .identity(identity)
        .region(region)
        .name("sts")
        .time(time)
        .settings(SigningSettings::default())
        .build()?
        .into();
    let signable =
        SignableRequest::new("POST", &url, headers.into_iter(), SignableBody::Bytes(&[]))?;
    let (instructions, _signature) = sign(signable, &params)?.into_parts();
    let (signed_headers, _query) = instructions.into_parts();
    let headers: Vec<_> = headers
        .into_iter()
        .map(|(key, value)| json!({"key": key, "value": value}))
        .chain(
            signed_headers
                .iter()
                .map(|header| json!({"key": header.name(), "value": header.value()})),
        )
        .collect();
    let request = json!({"url": url, "method": "POST", "headers": headers, "body": ""});
    Ok(url::form_urlencoded::byte_serialize(request.to_string().as_bytes()).collect())
}

#[derive(Debug)]
struct FileSubjectTokenProvider {
    path: PathBuf,
}

impl SubjectTokenProvider for FileSubjectTokenProvider {
    type Error = SubjectTokenError;

    async fn subject_token(&self) -> Result<SubjectToken, SubjectTokenError> {
        Ok(SubjectTokenBuilder::new(self.read().await?).build())
    }
}

impl FileSubjectTokenProvider {
    async fn read(&self) -> Result<String, SubjectTokenError> {
        let token = tokio::fs::read_to_string(&self.path)
            .await
            .map_err(|e| SubjectTokenError {
                cause: anyhow!(e).context(format!("reading {}", self.path.display())),
                transient: false,
            })?;
        Ok(token.trim().to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use aws_credential_types::Credentials as AwsCredentials;

    use super::*;

    const PROVIDER: &str =
        "projects/123/locations/global/workloadIdentityPools/pool/providers/provider";

    fn aws_credentials() -> AwsCredentials {
        AwsCredentials::new(
            "AKIDEXAMPLE",
            "secret",
            Some("session".into()),
            None,
            "test",
        )
    }

    /// Decodes a subject token into its request and a map of its headers.
    fn decode(token: &str) -> (serde_json::Value, BTreeMap<String, String>) {
        let json: String = url::form_urlencoded::parse(format!("t={token}").as_bytes())
            .map(|(_, value)| value.into_owned())
            .collect();
        let request: serde_json::Value = serde_json::from_str(&json).expect("valid JSON");
        let headers = request["headers"]
            .as_array()
            .expect("headers")
            .iter()
            .map(|header| {
                (
                    header["key"].as_str().expect("key").to_lowercase(),
                    header["value"].as_str().expect("value").to_string(),
                )
            })
            .collect();
        (request, headers)
    }

    #[mz_ore::test]
    fn aws_subject_token_carries_every_signed_header() {
        let audience = format!("//iam.googleapis.com/{PROVIDER}");
        // 2024-01-02T03:04:05Z
        let time = SystemTime::UNIX_EPOCH + Duration::from_secs(1_704_164_645);
        let token = aws_subject_token(&aws_credentials().into(), "us-east-1", &audience, time)
            .expect("signs");
        let (request, headers) = decode(&token);

        assert_eq!(request["method"], "POST");
        assert_eq!(
            request["url"],
            "https://sts.us-east-1.amazonaws.com/?Action=GetCallerIdentity&Version=2011-06-15"
        );
        assert_eq!(headers["host"], "sts.us-east-1.amazonaws.com");
        assert_eq!(headers["x-goog-cloud-target-resource"], audience);
        assert_eq!(headers["x-amz-date"], "20240102T030405Z");
        assert_eq!(headers["x-amz-security-token"], "session");

        let authorization = &headers["authorization"];
        assert!(
            authorization.contains("Credential=AKIDEXAMPLE/20240102/us-east-1/sts/aws4_request"),
            "{authorization}"
        );
        let signed = authorization
            .split("SignedHeaders=")
            .nth(1)
            .and_then(|rest| rest.split(',').next())
            .expect("signed headers");
        // Google replays exactly the headers in the token. A signed header that
        // is missing from it makes AWS reject the signature.
        for name in signed.split(';') {
            assert!(
                headers.contains_key(name),
                "signed header {name} is missing"
            );
        }
        assert!(
            signed
                .split(';')
                .any(|name| name == "x-goog-cloud-target-resource"),
            "the audience is not signed: {signed}"
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `socket` on OS `linux`
    async fn workload_identity_exchanges_the_subject_token() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let app = axum::Router::new().route(
            "/v1/token",
            axum::routing::post(
                move |axum::Form(form): axum::Form<BTreeMap<String, String>>| {
                    let tx = tx.clone();
                    async move {
                        tx.send(form).expect("receiver alive");
                        axum::Json(json!({
                            "access_token": "federated",
                            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
                            "token_type": "Bearer",
                            "expires_in": 3600,
                        }))
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binds");
        let address = listener.local_addr().expect("address");
        mz_ore::task::spawn(|| "fake-sts", async move {
            axum::serve(listener, app).await.expect("serves");
        });

        let workload_identity = GcpWorkloadIdentity {
            provider: PROVIDER.into(),
            service_account: None,
        };
        let provider = AwsSubjectTokenProvider {
            credentials: SharedCredentialsProvider::new(aws_credentials()),
            region: "us-east-1".into(),
            audience: workload_identity.audience(),
        };
        let builder = external_account::ProgrammaticBuilder::new(Arc::new(provider))
            .with_subject_token_type(AWS_SUBJECT_TOKEN_TYPE)
            .with_token_url(format!("http://{address}/v1/token"));
        let credentials = workload_identity
            .build_credentials(builder)
            .expect("builds");
        access_token(&credentials).await.expect("exchanges");

        let form = rx.recv().await.expect("one exchange");
        assert_eq!(form["audience"], workload_identity.audience());
        assert_eq!(form["subject_token_type"], AWS_SUBJECT_TOKEN_TYPE);
        assert_eq!(form["scope"], GCP_SCOPE);
        let (_, headers) = decode(&form["subject_token"]);
        assert_eq!(
            headers["x-goog-cloud-target-resource"],
            workload_identity.audience()
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `open` on OS `linux`
    async fn file_subject_token_is_read_on_every_call() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("token");
        let provider = FileSubjectTokenProvider { path: path.clone() };
        assert!(provider.read().await.is_err(), "no file yet");
        for token in ["first", "second"] {
            std::fs::write(&path, format!("{token}\n")).expect("writes");
            assert_eq!(provider.read().await.expect("reads"), token);
        }
    }
}
