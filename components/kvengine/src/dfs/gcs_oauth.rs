// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Dispatches S3-shaped requests to GCS authenticated with an OAuth bearer
//! token instead of a SigV4 signature.
//!
//! GCS accepts `Authorization: Bearer <token>` on its XML API, so the whole
//! request-building, connection-pooling and XML-parsing machinery in rusoto can
//! be kept as is: the client is built with `Client::new_not_signing`, which
//! still completes the request (Host, Content-Length) but never signs it, and
//! this dispatcher adds the header on the way out.

use std::{sync::Arc, time::Duration};

use gcp::ProvideGcpAccessToken;
use http::StatusCode;
use rusoto_core::{
    HttpClient,
    request::{DispatchSignedRequest, DispatchSignedRequestFuture, HttpDispatchError},
    signature::SignedRequest,
};

const AUTHORIZATION: &str = "authorization";

/// Fixed to the TLS connector on purpose: a bearer token is a credential in
/// plain text, so this must never be constructed over a plaintext connection.
/// The caller refuses `http://` endpoints rather than instantiating this.
pub struct GcsOAuthDispatcher {
    // `HttpClient` is not `Clone`, and `dispatch` has to hand an owned handle to
    // a 'static future, so the sharing is explicit.
    inner: Arc<HttpClient>,
    token_provider: Arc<dyn ProvideGcpAccessToken>,
}

impl GcsOAuthDispatcher {
    pub fn new(inner: HttpClient, token_provider: Arc<dyn ProvideGcpAccessToken>) -> Self {
        Self {
            inner: Arc::new(inner),
            token_provider,
        }
    }
}

impl DispatchSignedRequest for GcsOAuthDispatcher {
    fn dispatch(
        &self,
        mut request: SignedRequest,
        timeout: Option<Duration>,
    ) -> DispatchSignedRequestFuture {
        let token_provider = self.token_provider.clone();
        let inner = self.inner.clone();
        Box::pin(async move {
            // Acquiring the token is part of the caller's deadline. Without
            // this the timeout only starts once a token is in hand, so a stalled
            // token service is not bounded by it at all.
            let issued = match timeout {
                Some(timeout) => tokio::time::timeout(timeout, token_provider.access_token())
                    .await
                    .map_err(|_| {
                        HttpDispatchError::new("GCP access token timed out".to_string())
                    })?,
                None => token_provider.access_token().await,
            }
            .map_err(|e| HttpDispatchError::new(format!("get GCP access token: {e}")))?;
            request.add_header(AUTHORIZATION, &format!("Bearer {}", issued.token));
            let response = inner.dispatch(request, timeout).await?;
            if response.status == StatusCode::UNAUTHORIZED {
                // The server is the only authority on whether a token still
                // works. Drop it so the next caller fetches a new one; the retry
                // itself belongs to the layer above, which already has one.
                token_provider.reject(issued.id).await;
            }
            Ok(response)
        })
    }
}
