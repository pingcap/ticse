// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! GCP OAuth access tokens for talking to the GCS XML API.
//!
//! GCS accepts `Authorization: Bearer <access token>` on its S3-compatible XML
//! API, so a caller that already has a Google access token does not need an
//! HMAC key and does not need to sign anything. This module hands out that
//! token; `dfs::gcs_oauth` is what puts it on the request.
//!
//! The alternative in `gcs::GcsS3CredentialsProvider` mints an HMAC key so the
//! request can be signed with SigV4. That works, but every process, replica and
//! restart mints another key and never removes it, and GCS allows only ten keys
//! per service account - which a serverless TiKV fleet exhausts by scaling
//! normally.

use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};

use hyper::{Body, Client, client::HttpConnector};
use hyper_tls::HttpsConnector;
use tame_oauth::gcp::{TokenOrRequest, TokenProvider, TokenProviderWrapper};

use crate::gcs::{
    CLOUD_PLATFORM_SCOPE, RequestError, send_request, to_hyper_request, to_oauth_response,
};

/// Refresh this long before the token actually expires. Google's tokens last an
/// hour; refreshing early keeps a slow refresh from ever being on the critical
/// path of a request, and covers clock skew between us and the token server.
const REFRESH_SKEW: Duration = Duration::from_secs(225);

/// Applied to the token request itself, so that a hung metadata server surfaces
/// as an error rather than stalling every DFS operation behind it.
const TOKEN_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Source of GCP access tokens.
///
/// This is a trait rather than a concrete type because the default credential
/// chain does not cover every deployment: running outside GCP with Workload
/// Identity Federation needs an external-account STS exchange, which
/// `tame-oauth` 0.10 does not fully implement.
#[async_trait::async_trait]
pub trait ProvideGcpAccessToken: Send + Sync + std::fmt::Debug {
    async fn access_token(&self) -> Result<String, String>;
}

#[derive(Clone)]
struct CachedToken {
    token: String,
    /// When to stop handing this token out - already includes `REFRESH_SKEW`.
    refresh_after: SystemTime,
}

/// Serves tokens from the Google default credential chain, which on GKE with
/// Workload Identity resolves to the node metadata server.
pub struct DefaultAccessTokenProvider {
    client: Client<HttpsConnector<HttpConnector>, Body>,
    /// The mutex is what makes refreshes single-flight: a concurrent caller
    /// waits for the in-progress fetch instead of starting another one. Token
    /// fetches are rare and short, so serialising them costs nothing.
    cached: tokio::sync::Mutex<Option<CachedToken>>,
}

impl std::fmt::Debug for DefaultAccessTokenProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DefaultAccessTokenProvider")
    }
}

impl DefaultAccessTokenProvider {
    pub fn new() -> Self {
        Self {
            client: Client::builder().build(HttpsConnector::new()),
            cached: tokio::sync::Mutex::new(None),
        }
    }

    pub fn shared() -> Arc<Self> {
        Arc::new(Self::new())
    }

    async fn fetch(&self) -> Result<CachedToken, String> {
        let provider = TokenProviderWrapper::get_default_provider()
            .map_err(|e| format!("load GCP default credentials: {e}"))?
            .ok_or_else(|| "GCP default credentials not found".to_string())?;
        let token = match provider
            .get_token(&[CLOUD_PLATFORM_SCOPE])
            .map_err(|e| format!("get GCP access token: {e}"))?
        {
            TokenOrRequest::Token(token) => token,
            TokenOrRequest::Request {
                request,
                scope_hash,
                ..
            } => {
                let request = to_hyper_request(request)
                    .map_err(|e| format!("build GCP token request: {}", std::io::Error::from(e)))?;
                let (parts, body) =
                    send_request(&self.client, request, TOKEN_REQUEST_TIMEOUT).await?;
                let response = to_oauth_response(parts, body).map_err(|e: RequestError| {
                    format!("build GCP token response: {}", std::io::Error::from(e))
                })?;
                provider
                    .parse_token_response(scope_hash, response)
                    .map_err(|e| format!("parse GCP token response: {e}"))?
            }
        };
        // A token with no expiry is treated as short lived rather than eternal:
        // handing out a stale token fails requests, refreshing early only costs
        // a metadata call.
        let refresh_after = token
            .expires_in_timestamp
            .and_then(|at| at.checked_sub(REFRESH_SKEW))
            .unwrap_or_else(|| SystemTime::now() + REFRESH_SKEW);
        Ok(CachedToken {
            token: token.access_token,
            refresh_after,
        })
    }

    /// Drops the cached token so the next call fetches a fresh one. Used after
    /// a 401, where the token we hold has been rejected whatever its stated
    /// expiry says.
    pub async fn invalidate(&self) {
        *self.cached.lock().await = None;
    }
}

impl Default for DefaultAccessTokenProvider {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl ProvideGcpAccessToken for DefaultAccessTokenProvider {
    async fn access_token(&self) -> Result<String, String> {
        let mut cached = self.cached.lock().await;
        if let Some(current) = cached.as_ref() {
            if SystemTime::now() < current.refresh_after {
                return Ok(current.token.clone());
            }
        }
        let fresh = self.fetch().await?;
        let token = fresh.token.clone();
        *cached = Some(fresh);
        Ok(token)
    }
}
