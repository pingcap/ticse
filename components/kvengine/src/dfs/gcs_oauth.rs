// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Dispatches S3-shaped requests to GCS authenticated with an OAuth bearer
//! token instead of a SigV4 signature.
//!
//! GCS accepts `Authorization: Bearer <token>` on its XML API, so the whole
//! request-building, connection-pooling and XML-parsing machinery in rusoto can
//! be kept as is: the client is built with `Client::new_not_signing`, which
//! still completes the request (Host, Content-Length) but never signs it, and
//! this dispatcher adds the header on the way out.
//!
//! The alternative is to mint a GCS HMAC key and keep signing. That works, but
//! GCS allows ten HMAC keys per service account and every process, replica and
//! restart mints one more, so a fleet that scales exhausts the quota during
//! normal operation.

use std::{sync::Arc, time::Duration};

use gcp::ProvideGcpAccessToken;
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
            let token = token_provider
                .access_token()
                .await
                .map_err(|e| HttpDispatchError::new(format!("get GCP access token: {e}")))?;
            request.add_header(AUTHORIZATION, &format!("Bearer {}", token));
            inner.dispatch(request, timeout).await
        })
    }
}
