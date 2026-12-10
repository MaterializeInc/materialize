// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! GCS multipart uploads. Only the XML API has them, and `google_cloud_storage`
//! uses the JSON and gRPC APIs, so this module sends its own HTTP requests.
//!
//! GCS stores and bills an upload's parts until the upload is completed or
//! aborted. The bucket needs an `AbortIncompleteMultipartUpload` lifecycle
//! rule to clean up after a process that crashed in the middle of an upload.

use std::fmt::Write;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::{Context, anyhow};
use base64::Engine;
use bytes::Bytes;
use google_cloud_auth::credentials::{CacheableResource, Credentials};
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE, ETAG, HeaderMap};
use reqwest::{Client, RequestBuilder, Response, StatusCode};
use serde::Deserialize;
use tracing::debug;
use url::Url;

use crate::cfg::BlobKnobs;
use crate::location::ExternalError;
use crate::metrics::S3BlobMetrics;
use crate::retry::Retry;

/// Returned by `initiate`. Identifies the upload in every later call.
#[derive(Clone, Debug)]
pub(crate) struct UploadId(pub(crate) String);

/// A part's position in the finished object, from 1 to 10000.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct PartNumber(pub(crate) u16);

/// Returned by `upload_part`. Passed back to `complete` to name each part.
#[derive(Clone, Debug)]
pub(crate) struct ETag(pub(crate) String);

const XML_API_ENDPOINT: &str = "https://storage.googleapis.com";

/// How many times a call that retries is tried. This and [INITIAL_BACKOFF] are
/// the AWS SDK's defaults, which [crate::s3::S3Blob] uses.
const MAX_ATTEMPTS: usize = 3;

/// The wait before the first retry. Each later wait doubles.
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);

/// Makes multipart upload calls against one bucket.
///
/// A request fails if it gets no response within the read timeout, or doesn't
/// finish within the attempt timeout. Both are read on every request. The
/// connect timeout is read once, in `new`, because reqwest takes it only per
/// client.
#[derive(Clone, Debug)]
pub(crate) struct GcsXmlClient {
    http: Client,
    credentials: Credentials,
    bucket: String,
    knobs: Arc<dyn BlobKnobs>,
    metrics: S3BlobMetrics,
}

impl GcsXmlClient {
    pub(crate) fn new(
        credentials: Credentials,
        bucket: String,
        knobs: Arc<dyn BlobKnobs>,
        metrics: S3BlobMetrics,
    ) -> Result<Self, ExternalError> {
        let http = Client::builder()
            .connect_timeout(knobs.connect_timeout())
            // reqwest sends concurrent HTTP/2 requests to a host over one
            // connection, which limited persist's GCS read throughput (see
            // `persist_blob_http_pool`). Over HTTP/1.1, each part in flight
            // gets its own connection.
            .http1_only()
            .build()
            .context("GCS XML API HTTP client builder error")?;
        Ok(GcsXmlClient {
            http,
            credentials,
            bucket,
            knobs,
            metrics,
        })
    }

    /// Starts a multipart upload for `key` and returns its ID.
    pub(crate) async fn initiate(&self, key: &str) -> Result<UploadId, ExternalError> {
        const OP: &str = "CreateMultipartUpload";
        let req = self
            .http
            .post(self.object_url(key))
            .query(&[("uploads", "")])
            .header(CONTENT_LENGTH, 0);
        let resp = self.send(OP, req).await?;
        if !resp.status().is_success() {
            return Err(self.status_error(OP, key, resp).await.into());
        }
        let body = resp
            .text()
            .await
            .map_err(|e| anyhow!("GCS {OP} {key} error reading response: {e}"))?;
        let result: InitiateMultipartUploadResult = quick_xml::de::from_str(&body)
            .map_err(|e| anyhow!("GCS {OP} {key} returned invalid XML ({e}): {body}"))?;
        Ok(UploadId(result.upload_id))
    }

    /// Uploads one part and returns its ETag, which `complete` needs.
    ///
    /// Every part except the last must be at least 5 MiB, or `complete` fails.
    /// GCS rejects the part if `crc32c` is not the CRC32C of the bytes it
    /// received.
    ///
    /// Tries up to [MAX_ATTEMPTS] times if the failure may be temporary.
    pub(crate) async fn upload_part(
        &self,
        key: &str,
        upload_id: &UploadId,
        part_number: PartNumber,
        data: Bytes,
        crc32c: u32,
    ) -> Result<ETag, ExternalError> {
        const OP: &str = "UploadPart";
        let part_number = part_number.0.to_string();
        let crc32c = base64::engine::general_purpose::STANDARD.encode(crc32c.to_be_bytes());
        let resp = self
            .send_with_retries(OP, key, || {
                self.http
                    .put(self.object_url(key))
                    .query(&[
                        ("partNumber", part_number.as_str()),
                        ("uploadId", upload_id.0.as_str()),
                    ])
                    .header("x-goog-hash", format!("crc32c={crc32c}"))
                    .body(data.clone())
            })
            .await?;
        let etag = resp
            .headers()
            .get(ETAG)
            .ok_or_else(|| anyhow!("GCS {OP} {key} response has no ETag"))?
            .to_str()
            .map_err(|e| anyhow!("GCS {OP} {key} response has a non-ASCII ETag: {e}"))?;
        Ok(ETag(etag.to_owned()))
    }

    /// Joins the uploaded parts into the object at `key`. Until then, nothing
    /// is visible at `key`. `parts` must be in ascending part-number order.
    ///
    /// Fails if `crc32c` is not the CRC32C that GCS reports for the object.
    ///
    /// Tries up to [MAX_ATTEMPTS] times if the failure may be temporary.
    ///
    /// NOTE: An error does not mean the object wasn't written. GCS may have
    /// completed the upload without the response reaching us, and a checksum
    /// mismatch is only found after the object is written.
    pub(crate) async fn complete(
        &self,
        key: &str,
        upload_id: &UploadId,
        parts: &[(PartNumber, ETag)],
        crc32c: u32,
    ) -> Result<(), ExternalError> {
        const OP: &str = "CompleteMultipartUpload";
        let mut body = String::from("<CompleteMultipartUpload>");
        for (part_number, etag) in parts {
            write!(
                body,
                "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
                part_number.0,
                quick_xml::escape::partial_escape(etag.0.as_str()),
            )
            .expect("writing to a String cannot fail");
        }
        body.push_str("</CompleteMultipartUpload>");
        let body = Bytes::from(body);
        // NOTE: GCS docs say "completing" an already completed upload gets 404 `NoSuchUpload`,
        // which isn't the behavior we observed during testing.
        //
        // Against a real bucket, repeating this call with the same parts succeeded every time,
        // up to 8 minutes after the first call (the longest we tried).
        let resp = self
            .send_with_retries(OP, key, || {
                self.http
                    .post(self.object_url(key))
                    .query(&[("uploadId", &upload_id.0)])
                    .header(CONTENT_TYPE, "application/xml")
                    .body(body.clone())
            })
            .await?;
        let actual = crc32c_header(resp.headers())
            .ok_or_else(|| anyhow!("GCS {OP} {key} response has no crc32c"))?;
        if actual != crc32c {
            return Err(anyhow!(
                "GCS {OP} {key} checksum mismatch: expected crc32c {crc32c:#010x}, got {actual:#010x}"
            )
            .into());
        }
        Ok(())
    }

    /// Cancels the upload and deletes its parts.
    ///
    /// Aborting an upload that was already aborted succeeds.
    /// Against a real bucket, a repeated abort returned 204.
    ///
    /// Aborting a completed upload succeeds and leaves its object in place.
    pub(crate) async fn abort(&self, key: &str, upload_id: &UploadId) -> Result<(), ExternalError> {
        const OP: &str = "AbortMultipartUpload";
        let req = self
            .http
            .delete(self.object_url(key))
            .query(&[("uploadId", &upload_id.0)])
            .header(CONTENT_LENGTH, 0);
        let resp = self.send(OP, req).await?;
        if resp.status().is_success() || resp.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        Err(self.status_error(OP, key, resp).await.into())
    }

    fn object_url(&self, key: &str) -> Url {
        let mut url = Url::parse(XML_API_ENDPOINT).expect("valid endpoint");
        url.path_segments_mut()
            .expect("endpoint is a base URL")
            .pop_if_empty()
            .push(&self.bucket)
            .extend(key.split('/'));
        url
    }

    /// Sends the request that `make_req` builds, up to [MAX_ATTEMPTS] times if
    /// the failure may be temporary. Returns a response only if its status is
    /// a success.
    async fn send_with_retries(
        &self,
        op: &str,
        key: &str,
        make_req: impl Fn() -> RequestBuilder,
    ) -> Result<Response, ExternalError> {
        let mut retry = Retry {
            initial_backoff: INITIAL_BACKOFF,
            ..Retry::persist_defaults(SystemTime::now())
        }
        .into_retry_stream();
        loop {
            let err = match self.send(op, make_req()).await {
                Ok(resp) if resp.status().is_success() => return Ok(resp),
                Ok(resp) => self.status_error(op, key, resp).await,
                Err(err) => err,
            };
            if !err.transient || retry.attempt() + 1 >= MAX_ATTEMPTS {
                return Err(err.into());
            }
            debug!(
                "GCS {op} {key} failed, retrying in {:?}: {}",
                retry.next_sleep(),
                err.err,
            );
            retry = retry.sleep().await;
        }
    }

    /// Adds auth headers to `req` and sends it. Returns any response it gets,
    /// whatever the status.
    async fn send(&self, op: &str, req: RequestBuilder) -> Result<Response, RequestError> {
        let req = req
            .headers(self.auth_headers(op).await?)
            .timeout(self.knobs.operation_attempt_timeout());
        // `send` returns when the response headers arrive, so for an upload
        // this also times sending the body. The AWS SDK's read timeout covers
        // the same span, which is what retries a stalled S3 part quickly.
        let read_timeout = self.knobs.read_timeout();
        let Ok(res) = tokio::time::timeout(read_timeout, req.send()).await else {
            self.metrics.read_timeouts.inc();
            self.count_error(op, "Timeout");
            return Err(RequestError {
                transient: true,
                err: anyhow!("GCS {op} got no response within {read_timeout:?}").into(),
            });
        };
        res.map_err(|e| {
            let code = if e.is_timeout() {
                "Timeout"
            } else if e.is_connect() {
                "Connect"
            } else {
                "Transport"
            };
            self.count_error(op, code);
            RequestError {
                // A malformed request or a redirect loop fails the same
                // way every time.
                transient: !e.is_builder() && !e.is_redirect(),
                err: anyhow!("GCS {op} error: {e}").into(),
            }
        })
    }

    /// Counts an error under the same `(op, code)` labels as `GcsBlob::error`.
    fn count_error(&self, op: &str, code: &str) {
        self.metrics
            .error_counts
            .with_label_values(&[op, code])
            .inc();
    }

    /// Counts and builds the error for a response with a failing status. The
    /// message includes the response body, where GCS says what went wrong.
    async fn status_error(&self, op: &str, key: &str, resp: Response) -> RequestError {
        let status = resp.status();
        self.count_error(op, &format!("HTTP{}", status.as_u16()));
        let body = resp
            .text()
            .await
            .unwrap_or_else(|e| format!("<unreadable body: {e}>"));
        RequestError {
            // https://cloud.google.com/storage/docs/retry-strategy says to
            // retry these statuses.
            transient: status == StatusCode::REQUEST_TIMEOUT
                || status == StatusCode::TOO_MANY_REQUESTS
                || status.is_server_error(),
            err: anyhow!("GCS {op} {key} failed with {status}: {body}").into(),
        }
    }

    async fn auth_headers(&self, op: &str) -> Result<HeaderMap, RequestError> {
        // `headers` returns `NotModified` only when the extensions carry an
        // entity tag from an earlier call, and these are empty.
        let (transient, err) = match self.credentials.headers(http::Extensions::new()).await {
            Ok(CacheableResource::New { data, .. }) => return Ok(data),
            Ok(CacheableResource::NotModified) => (
                false,
                anyhow!("GCS {op} credentials returned NotModified without an entity tag"),
            ),
            Err(e) => (e.is_transient(), anyhow!("GCS {op} credentials error: {e}")),
        };
        self.count_error(op, "Authentication");
        Err(RequestError {
            transient,
            err: err.into(),
        })
    }
}

/// A request that failed.
struct RequestError {
    err: ExternalError,
    /// Whether repeating the request might succeed.
    transient: bool,
}

impl From<RequestError> for ExternalError {
    fn from(e: RequestError) -> Self {
        e.err
    }
}

/// Reads the CRC32C from a response's `x-goog-hash` headers. Accepts one hash
/// per header or several in one header, separated by commas.
fn crc32c_header(headers: &HeaderMap) -> Option<u32> {
    let encoded = headers
        .get_all("x-goog-hash")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .find_map(|hash| hash.trim().strip_prefix("crc32c="))?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()?;
    Some(u32::from_be_bytes(bytes.try_into().ok()?))
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct InitiateMultipartUploadResult {
    upload_id: String,
}

#[cfg(test)]
mod tests {
    use futures_util::future::try_join_all;
    use tracing::info;

    use crate::gcs::{GcsBlob, GcsBlobConfig, MULTIPART_THRESHOLD};
    use crate::location::Blob;

    use super::*;

    /// The smallest size GCS accepts for a part that isn't the last.
    const MIN_PART: usize = 5 * 1024 * 1024;

    /// Returns a blob for reading back and cleaning up what the XML client
    /// writes, or `None` if the test bucket isn't configured.
    async fn setup() -> Result<Option<(GcsBlob, GcsXmlClient)>, ExternalError> {
        let Some(config) = GcsBlobConfig::new_for_test(MULTIPART_THRESHOLD).await? else {
            info!(
                "{} env not set: skipping test that uses external service",
                GcsBlobConfig::EXTERNAL_TESTS_GCS_BUCKET
            );
            return Ok(None);
        };
        let credentials = google_cloud_auth::credentials::Builder::default()
            .build()
            .map_err(|e| anyhow!("GCS credentials builder error: {e}"))?;
        let client = GcsXmlClient::new(
            credentials,
            config.bucket.clone(),
            Arc::clone(&config.knobs),
            config.metrics.clone(),
        )?;
        let blob = GcsBlob::open(config).await?;
        Ok(Some((blob, client)))
    }

    fn data(len: usize, seed: u8) -> Bytes {
        (0..len)
            .map(|i| u8::try_from(i % 251).unwrap().wrapping_add(seed))
            .collect()
    }

    async fn upload(
        client: &GcsXmlClient,
        path: &str,
        upload_id: &UploadId,
        number: u16,
        data: Bytes,
    ) -> Result<(PartNumber, ETag), ExternalError> {
        let crc = crc32c::crc32c(&data);
        let etag = client
            .upload_part(path, upload_id, PartNumber(number), data, crc)
            .await?;
        Ok((PartNumber(number), etag))
    }

    #[cfg_attr(miri, ignore)] // Miri can't run OpenSSL, which this test needs to reach GCS.
    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn gcs_multipart_round_trip() -> Result<(), ExternalError> {
        let Some((blob, client)) = setup().await? else {
            return Ok(());
        };
        let path = blob.get_path("k");
        let chunks = [data(MIN_PART, 0), data(MIN_PART, 1), data(17, 2)];

        let upload_id = client.initiate(&path).await?;
        // Upload the parts out of order. The object must still come out in
        // part-number order.
        let mut parts = try_join_all(chunks.iter().enumerate().rev().map(|(i, chunk)| {
            let number = u16::try_from(i + 1).unwrap();
            upload(&client, &path, &upload_id, number, chunk.clone())
        }))
        .await?;
        assert_eq!(blob.get("k").await?, None, "visible before complete");

        parts.sort_by_key(|(number, _)| *number);
        let object = chunks.concat();
        client
            .complete(&path, &upload_id, &parts, crc32c::crc32c(&object))
            .await?;

        let got = blob.get("k").await?.map(|b| b.into_contiguous());
        assert!(got == Some(object), "object differs from parts");
        blob.delete("k").await?;
        Ok(())
    }

    /// A retried `complete` hits this when an earlier attempt already worked.
    #[cfg_attr(miri, ignore)] // Miri can't run OpenSSL, which this test needs to reach GCS.
    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn gcs_multipart_complete_twice_succeeds() -> Result<(), ExternalError> {
        let Some((blob, client)) = setup().await? else {
            return Ok(());
        };
        let path = blob.get_path("k");

        let upload_id = client.initiate(&path).await?;
        let parts = vec![upload(&client, &path, &upload_id, 1, data(100, 0)).await?];
        let crc = crc32c::crc32c(&data(100, 0));
        client.complete(&path, &upload_id, &parts, crc).await?;
        client.complete(&path, &upload_id, &parts, crc).await?;

        let got = blob.get("k").await?.map(|b| b.into_contiguous());
        assert!(
            got == Some(data(100, 0).to_vec()),
            "object differs from part"
        );
        blob.delete("k").await?;
        Ok(())
    }

    #[cfg_attr(miri, ignore)] // Miri can't run OpenSSL, which this test needs to reach GCS.
    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn gcs_multipart_complete_rejects_bad_crc32c() -> Result<(), ExternalError> {
        let Some((blob, client)) = setup().await? else {
            return Ok(());
        };
        let path = blob.get_path("k");
        let wrong_crc = crc32c::crc32c(&data(100, 0)) ^ 1;

        let upload_id = client.initiate(&path).await?;
        let parts = vec![upload(&client, &path, &upload_id, 1, data(100, 0)).await?];
        let err = client
            .complete(&path, &upload_id, &parts, wrong_crc)
            .await
            .expect_err("completed with the wrong crc32c");
        assert!(err.to_string().contains("checksum mismatch"), "{err}");
        // The mismatch is found after GCS writes the object.
        blob.delete("k").await?;
        Ok(())
    }

    #[cfg_attr(miri, ignore)] // Miri can't run OpenSSL, which this test needs to reach GCS.
    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn gcs_multipart_rejects_bad_crc32c() -> Result<(), ExternalError> {
        let Some((blob, client)) = setup().await? else {
            return Ok(());
        };
        let path = blob.get_path("k");
        let chunk = data(100, 0);
        let wrong_crc = crc32c::crc32c(&chunk) ^ 1;

        let upload_id = client.initiate(&path).await?;
        let err = client
            .upload_part(&path, &upload_id, PartNumber(1), chunk, wrong_crc)
            .await
            .expect_err("part with wrong crc32c was accepted");
        assert!(err.to_string().contains("BadDigest"), "{err}");
        client.abort(&path, &upload_id).await?;
        Ok(())
    }

    #[cfg_attr(miri, ignore)] // Miri can't run OpenSSL, which this test needs to reach GCS.
    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn gcs_multipart_abort() -> Result<(), ExternalError> {
        let Some((blob, client)) = setup().await? else {
            return Ok(());
        };
        let path = blob.get_path("k");

        let upload_id = client.initiate(&path).await?;
        let parts = vec![upload(&client, &path, &upload_id, 1, data(100, 0)).await?];
        client.abort(&path, &upload_id).await?;
        client.abort(&path, &upload_id).await?;
        let err = client
            .complete(&path, &upload_id, &parts, crc32c::crc32c(&data(100, 0)))
            .await
            .expect_err("completed an aborted upload");
        assert!(err.to_string().contains("NoSuchUpload"), "{err}");
        assert_eq!(blob.get("k").await?, None);
        Ok(())
    }

    /// An abort after a failed `complete` hits this when GCS completed the
    /// upload and only the response was lost.
    #[cfg_attr(miri, ignore)] // Miri can't run OpenSSL, which this test needs to reach GCS.
    #[mz_ore::test(tokio::test(flavor = "multi_thread"))]
    async fn gcs_multipart_abort_after_complete_keeps_object() -> Result<(), ExternalError> {
        let Some((blob, client)) = setup().await? else {
            return Ok(());
        };
        let path = blob.get_path("k");
        let object = data(100, 0);

        let upload_id = client.initiate(&path).await?;
        let parts = vec![upload(&client, &path, &upload_id, 1, object.clone()).await?];
        client
            .complete(&path, &upload_id, &parts, crc32c::crc32c(&object))
            .await?;
        client.abort(&path, &upload_id).await?;

        let got = blob.get("k").await?.map(|b| b.into_contiguous());
        assert!(
            got == Some(object.to_vec()),
            "object is gone or changed after the abort"
        );
        blob.delete("k").await?;
        Ok(())
    }
}
