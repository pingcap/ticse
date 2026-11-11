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

//! GCP OAuth access tokens for talking to the GCS XML API.
//!
//! GCS accepts `Authorization: Bearer <access token>` on its S3-compatible XML
//! API, so a caller that already has a Google access token signs nothing. This
//! module hands out that token; `dfs::gcs_oauth` is what puts it on the
//! request.

use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};

use hyper::{Body, Client, client::HttpConnector};
use hyper_tls::HttpsConnector;
use tame_oauth::gcp::{TokenOrRequest, TokenProvider, TokenProviderWrapper};
use tokio::sync::broadcast;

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
/// An access token together with the identity of the cached entry it came from.
///
/// The caller hands the id back when the server rejects the token, so that a
/// rejection can only drop the entry it was actually issued from: a refresh may
/// have replaced it in the meantime, and that newer token is still good.
#[derive(Clone, Debug)]
pub struct IssuedToken {
    pub token: String,
    pub id: u64,
}

#[async_trait::async_trait]
pub trait ProvideGcpAccessToken: Send + Sync + std::fmt::Debug {
    async fn access_token(&self) -> Result<IssuedToken, String>;

    /// Drops the cached token the server rejected, if it is still the cached
    /// one. A 401 is the only authority on whether a token still works; a
    /// stated expiry is not.
    async fn reject(&self, id: u64);
}

#[derive(Clone)]
struct CachedToken {
    token: String,
    /// Identifies this entry, so a 401 for an older token cannot drop a newer
    /// one. Monotonic per provider; the value itself carries no meaning.
    id: u64,
    /// When the provider says this token stops working.
    expires_at: SystemTime,
}

impl CachedToken {
    /// Whether a renewal is due. It stays usable past this point: a renewal
    /// that has not happened yet does not stop the token being handed out.
    fn needs_refresh(&self, now: SystemTime) -> bool {
        // checked: subtracting from an expiry close to the epoch would panic,
        // and a token handed out by this path should never take the process
        // down. No representable margin means the renewal is already due.
        self.expires_at
            .checked_sub(REFRESH_SKEW)
            .is_none_or(|renew_at| now >= renew_at)
    }

    /// Whether the token is past its stated life.
    ///
    /// Only the server can say whether a token still works, and a 401 is what
    /// retires it. But a 401 is not retried by the layer above, so a request
    /// sent on an expired token fails outright rather than being renewed and
    /// repeated. Waiting for a refresh costs one token fetch; sending it costs
    /// the operation.
    fn expired(&self, now: SystemTime) -> bool {
        now >= self.expires_at
    }
}

/// How long to wait before trying again after a failed refresh, so that a token
/// service outage costs one request per interval rather than one per caller.
const REFRESH_BACKOFF: Duration = Duration::from_secs(5);

/// What a caller should do, decided without touching the network so the
/// decision can be tested on its own.
enum Next {
    /// Start a refresh under this id and publish the result on this sender.
    Start(u64, broadcast::Sender<Result<CachedToken, String>>),
    /// A refresh is already running; wait on its result.
    Join(broadcast::Receiver<Result<CachedToken, String>>),
    /// A recent refresh failed and the backoff has not elapsed.
    BackOff,
}

#[derive(Default)]
struct TokenState {
    cached: Option<CachedToken>,
    /// Set while a refresh is in flight. Callers subscribe to it instead of
    /// starting a second fetch; it is cleared by the refresh task on every
    /// path, including failure.
    refreshing: Option<broadcast::Sender<Result<CachedToken, String>>>,
    /// When the next refresh may be attempted after a failure.
    retry_after: Option<SystemTime>,
    next_id: u64,
}

impl TokenState {
    fn begin_refresh(&mut self, now: SystemTime) -> Next {
        if let Some(tx) = &self.refreshing {
            return Next::Join(tx.subscribe());
        }
        if self
            .retry_after
            .is_some_and(|retry_after| now < retry_after)
        {
            return Next::BackOff;
        }
        let (tx, _) = broadcast::channel(1);
        self.refreshing = Some(tx.clone());
        let id = self.next_id;
        self.next_id += 1;
        Next::Start(id, tx)
    }

    /// Applies a refresh outcome and returns the sender to publish it on, taken
    /// out so the slot is free even when every receiver has gone away.
    fn finish_refresh(
        &mut self,
        now: SystemTime,
        result: &Result<CachedToken, String>,
    ) -> Option<broadcast::Sender<Result<CachedToken, String>>> {
        let tx = self.refreshing.take();
        match result {
            Ok(token) => {
                self.cached = Some(token.clone());
                self.retry_after = None;
            }
            // A failure is shared rather than repeated: without the backoff every
            // caller pays for its own failing fetch during an outage.
            Err(_) => self.retry_after = Some(now + REFRESH_BACKOFF),
        }
        tx
    }

    /// Drops the cached token only when it is still the one that was rejected.
    /// A refresh may have replaced it while the rejected request was in flight.
    fn reject(&mut self, id: u64) {
        if self.cached.as_ref().is_some_and(|token| token.id == id) {
            self.cached = None;
        }
    }
}

/// Serves tokens from the Google default credential chain, which on GKE with
/// Workload Identity resolves to the node metadata server.
///
/// A cached token is served immediately and renewed in the background, so a
/// slow or failing token service never sits on the request path. Only a caller
/// with no token at all - at startup, or after a 401 dropped the cached one -
/// waits, and those callers share one fetch rather than queueing behind each
/// other.
pub struct DefaultAccessTokenProvider {
    client: Client<HttpsConnector<HttpConnector>, Body>,
    /// Guards the state transitions only. Nothing is awaited while it is held:
    /// holding it across a fetch is what would put the refresh back on the
    /// request path.
    state: Arc<std::sync::Mutex<TokenState>>,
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
            state: Arc::new(std::sync::Mutex::new(TokenState::default())),
        }
    }

    pub fn shared() -> Arc<Self> {
        Arc::new(Self::new())
    }

    /// Starts a refresh unless one is already running or a recent one failed.
    ///
    /// Returns a receiver for the result when this call is the one that started
    /// it or when it joined a refresh already in flight, and `None` when the
    /// backoff from a previous failure has not elapsed. Callers that still hold
    /// a usable token ignore the receiver.
    fn start_refresh(&self) -> Option<broadcast::Receiver<Result<CachedToken, String>>> {
        let (id, tx) = match self.state.lock().unwrap().begin_refresh(SystemTime::now()) {
            Next::Start(id, tx) => (id, tx),
            Next::Join(rx) => return Some(rx),
            Next::BackOff => return None,
        };
        let rx = tx.subscribe();
        let client = self.client.clone();
        let shared = self.state.clone();
        tokio::spawn(async move {
            let result = fetch(&client, id).await;
            let tx = shared
                .lock()
                .unwrap()
                .finish_refresh(SystemTime::now(), &result);
            if let Some(tx) = tx {
                let _ = tx.send(result);
            }
        });
        Some(rx)
    }
}

/// Fetches one token from the default credential chain.
///
/// Free-standing so the refresh task can own the client and the shared state
/// without holding the provider itself alive.
async fn fetch(
    client: &Client<HttpsConnector<HttpConnector>, Body>,
    id: u64,
) -> Result<CachedToken, String> {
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
            let (parts, body) = send_request(client, request, TOKEN_REQUEST_TIMEOUT).await?;
            let response = to_oauth_response(parts, body).map_err(|e: RequestError| {
                format!("build GCP token response: {}", std::io::Error::from(e))
            })?;
            provider
                .parse_token_response(scope_hash, response)
                .map_err(|e| format!("parse GCP token response: {e}"))?
        }
    };
    // A token with no stated expiry is treated as short lived rather than
    // eternal: assuming it lasts only as long as the refresh margin means the
    // next call renews it, which costs one metadata call.
    let expires_at = token
        .expires_in_timestamp
        .unwrap_or_else(|| SystemTime::now() + REFRESH_SKEW);
    Ok(CachedToken {
        token: token.access_token,
        id,
        expires_at,
    })
}

impl Default for DefaultAccessTokenProvider {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl ProvideGcpAccessToken for DefaultAccessTokenProvider {
    async fn access_token(&self) -> Result<IssuedToken, String> {
        let now = SystemTime::now();
        let cached = {
            let state = self.state.lock().unwrap();
            state.cached.clone()
        };
        if let Some(current) = cached.filter(|current| !current.expired(now)) {
            if current.needs_refresh(now) {
                // Renew in the background; this request goes out on the token
                // already in hand.
                let _ = self.start_refresh();
            }
            return Ok(IssuedToken {
                token: current.token,
                id: current.id,
            });
        }
        // Nothing left to serve - no token at all, or one that is past its
        // stated life - so this caller has to wait. It waits on the one refresh
        // every waiter shares, not on one of its own.
        let Some(mut rx) = self.start_refresh() else {
            return Err("GCP token refresh is backing off after a failure".to_string());
        };
        match rx.recv().await {
            Ok(Ok(token)) => Ok(IssuedToken {
                token: token.token,
                id: token.id,
            }),
            Ok(Err(err)) => Err(err),
            Err(err) => Err(format!("GCP token refresh produced no result: {err}")),
        }
    }

    async fn reject(&self, id: u64) {
        self.state.lock().unwrap().reject(id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(id: u64, expires_at: SystemTime) -> CachedToken {
        CachedToken {
            token: format!("token-{id}"),
            id,
            expires_at,
        }
    }

    #[test]
    fn test_one_refresh_is_started_for_concurrent_callers() {
        let mut state = TokenState::default();
        let now = SystemTime::now();
        let Next::Start(id, _tx) = state.begin_refresh(now) else {
            panic!("first caller should start the refresh");
        };
        for _ in 0..3 {
            assert!(
                matches!(state.begin_refresh(now), Next::Join(_)),
                "a refresh is already running, so no other caller starts one"
            );
        }
        assert_eq!(id, 0);
    }

    #[test]
    fn test_failed_refresh_backs_off_then_allows_another() {
        let mut state = TokenState::default();
        let now = SystemTime::now();
        let Next::Start(..) = state.begin_refresh(now) else {
            panic!("should start");
        };
        state.finish_refresh(now, &Err("token service is down".to_string()));
        assert!(state.cached.is_none());

        assert!(
            matches!(state.begin_refresh(now), Next::BackOff),
            "within the backoff the failure is shared rather than repeated"
        );
        assert!(matches!(
            state.begin_refresh(now + REFRESH_BACKOFF),
            Next::Start(..)
        ));
    }

    #[test]
    fn test_failed_refresh_keeps_the_cached_token() {
        let mut state = TokenState::default();
        let now = SystemTime::now();
        state.cached = Some(token(7, now + REFRESH_SKEW * 2));
        let Next::Start(..) = state.begin_refresh(now) else {
            panic!("should start");
        };
        state.finish_refresh(now, &Err("token service is down".to_string()));
        // Only the server can retire a token, so a refresh that never happened
        // does not take the one already in hand.
        assert_eq!(state.cached.as_ref().map(|t| t.id), Some(7));
    }

    #[test]
    fn test_a_token_is_served_until_it_expires_then_waited_for() {
        // The three cases the cache has to tell apart. The last one is what an
        // idle period spanning expiry lands on: serving that token would draw a
        // 401, and the layer above does not retry a 401, so the operation would
        // fail even though a refresh right after it succeeds.
        let now = SystemTime::now();
        let live = token(1, now + REFRESH_SKEW * 2);
        assert!(!live.needs_refresh(now));
        assert!(!live.expired(now));

        let due = token(2, now + REFRESH_SKEW / 2);
        assert!(due.needs_refresh(now), "inside the margin a renewal is due");
        assert!(!due.expired(now), "but the token is still worth sending");

        let gone = token(3, now - Duration::from_secs(1));
        assert!(gone.needs_refresh(now));
        assert!(gone.expired(now));
    }

    #[test]
    fn test_rejection_drops_only_the_token_it_names() {
        let mut state = TokenState::default();
        let now = SystemTime::now();
        state.cached = Some(token(2, now + REFRESH_SKEW * 2));

        // A 401 for a token a refresh has already replaced must leave the
        // replacement alone.
        state.reject(1);
        assert_eq!(state.cached.as_ref().map(|t| t.id), Some(2));

        state.reject(2);
        assert!(state.cached.is_none());
    }
}
