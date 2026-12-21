// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{borrow::Cow, fmt, io, num::NonZero, sync::Arc, time::Duration};

use azure_core::{
    Error,
    error::ErrorKind,
    http::{
        AsyncRawResponse, ClientOptions, Context, Request, StatusCode, Transport,
        headers::{CONTENT_LENGTH, Headers},
        policies::{Policy, PolicyResult},
    },
};
use azure_storage_blob::{
    BlobClient, BlobContainerClient,
    models::{BlobClientDownloadOptions, HttpRange},
};
use futures::StreamExt;

mod azblob;
pub use azblob::{AzureStorage, Config};

pub mod connection_string;
pub mod token_credentials;

/// Match the legacy SDK's normalization of the final blob name. Interior
/// slashes are part of the object key, including consecutive slashes.
pub fn blob_client(container: &BlobContainerClient, name: &str) -> BlobClient {
    container.blob_client(name.trim_matches('/'))
}

/// Use sequential ranges with separate deadlines for each request and body.
/// The SDK can keep a range worker alive after the caller drops its reader.
pub fn download_options(
    range: Option<HttpRange>,
    dispatch: Duration,
    body: Duration,
) -> BlobClientDownloadOptions<'static> {
    BlobClientDownloadOptions {
        range,
        parallel: NonZero::new(1),
        partition_size: NonZero::new(16 * 1024 * 1024),
        method_options: azure_core::http::ClientMethodOptions {
            context: Context::default().with_value(DownloadTimeouts { dispatch, body }),
        },
        ..Default::default()
    }
}

/// Builds the Blob transport with native TLS and a bounded connection setup.
///
/// Blob operations must enforce their own deadlines. The SDK's default
/// 60-second read timeout also covers sending a request body, cutting short
/// slow uploads before the backup or DFS operation deadline.
pub fn blob_client_options() -> io::Result<ClientOptions> {
    let client = reqwest::Client::builder()
        .tls_backend_native()
        .connect_timeout(Duration::from_secs(20))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(io::Error::other)?;
    Ok(ClientOptions {
        transport: Some(Transport::new(Arc::new(client))),
        per_call_policies: vec![Arc::new(BlobRequestPolicy)],
        per_try_policies: vec![Arc::new(ValidateBlobRange)],
        ..Default::default()
    })
}

// Only promote diagnostics we created. Other causes can contain SAS URLs or
// raw authentication responses hidden by the SDK's retry policy.
#[derive(Debug)]
struct BlobDiagnostic(Cow<'static, str>);

impl fmt::Display for BlobDiagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BlobDiagnostic {}

fn restore_diagnostic(error: Error) -> Error {
    let mut cause = std::error::Error::source(&error);
    while let Some(err) = cause {
        if let Some(message) = err.downcast_ref::<BlobDiagnostic>() {
            return Error::with_message(error.kind().clone(), message.0.clone());
        }
        cause = err.source();
    }
    error
}

#[derive(Clone, Debug)]
struct DownloadTimeouts {
    dispatch: Duration,
    body: Duration,
}

#[derive(Debug)]
struct BlobRequestPolicy;

#[async_trait::async_trait]
impl Policy for BlobRequestPolicy {
    #[allow(elided_lifetimes_in_paths)]
    async fn send(
        &self,
        ctx: &Context,
        request: &mut Request,
        next: &[Arc<dyn Policy>],
    ) -> PolicyResult {
        let send = next[0].send(ctx, request, &next[1..]);
        let Some(timeouts) = ctx.value::<DownloadTimeouts>() else {
            return send.await.map_err(restore_diagnostic);
        };
        let response = tokio::time::timeout(timeouts.dispatch, send)
            .await
            .map_err(|_| Error::with_message(ErrorKind::Io, "Azure range dispatch timeout"))?
            .map_err(restore_diagnostic)?;
        let (status, headers, body) = response.deconstruct();
        let deadline = tokio::time::Instant::now() + timeouts.body;
        let stream =
            futures::stream::try_unfold((body, deadline), |(mut body, deadline)| async move {
                let chunk = tokio::time::timeout_at(deadline, body.next())
                    .await
                    .map_err(|_| Error::with_message(ErrorKind::Io, "Azure range body timeout"))?;
                chunk
                    .transpose()
                    .map(|chunk| chunk.map(|chunk| (chunk, (body, deadline))))
            });
        Ok(AsyncRawResponse::new(status, headers, Box::pin(stream)))
    }
}

// The SDK pads a short first partition with zeros and can truncate later ones.
// Check each response before assembly, even when the final byte count matches.
#[derive(Debug)]
struct ValidateBlobRange;

#[async_trait::async_trait]
impl Policy for ValidateBlobRange {
    #[allow(elided_lifetimes_in_paths)]
    async fn send(
        &self,
        ctx: &Context,
        request: &mut Request,
        next: &[Arc<dyn Policy>],
    ) -> PolicyResult {
        let response = next[0].send(ctx, request, &next[1..]).await?;
        if response.status() != StatusCode::PartialContent {
            return Ok(response);
        }
        let (status, headers, body) = response.deconstruct();
        let invalid = || {
            Error::new(
                ErrorKind::Io,
                BlobDiagnostic("incomplete Azure blob range".into()),
            )
        };
        let len = range_length(request.headers(), &headers).ok_or_else(invalid)?;
        let stream =
            futures::stream::try_unfold((body, len), move |(mut body, remaining)| async move {
                match body.next().await.transpose()? {
                    Some(chunk) => {
                        let remaining = remaining
                            .checked_sub(chunk.len() as u64)
                            .ok_or_else(invalid)?;
                        Ok(Some((chunk, (body, remaining))))
                    }
                    None if remaining == 0 => Ok(None),
                    None => Err(invalid()),
                }
            });
        Ok(AsyncRawResponse::new(status, headers, Box::pin(stream)))
    }
}

/// SDK partitions use closed byte ranges. Only EOF may shorten the response.
fn range_length(request: &Headers, response: &Headers) -> Option<u64> {
    fn bounds(range: &str) -> Option<(u64, u64)> {
        let (start, end) = range.split_once('-')?;
        Some((start.parse().ok()?, end.parse().ok()?))
    }

    let requested = request
        .get_optional_str(&"range".into())?
        .strip_prefix("bytes=")?;
    let (start, end) = bounds(requested)?;
    let content_range = response.get_optional_str(&"content-range".into())?;
    let (range, size) = content_range.strip_prefix("bytes ")?.split_once('/')?;
    let last = end.min(size.parse::<u64>().ok()?.checked_sub(1)?);
    if bounds(range)? != (start, last) {
        return None;
    }
    let len = last.checked_sub(start)? + 1;
    if response
        .get_optional_str(&CONTENT_LENGTH)
        .is_some_and(|value| value.parse::<u64>() != Ok(len))
    {
        return None;
    }
    Some(len)
}
