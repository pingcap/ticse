// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use http::{Request, Response};
use hyper::Body;
use kvproto::metapb::Store;
use security::{HttpClient, SecurityManager};
use tokio::time::Instant;

use crate::error::{HttpRequestError, Result};

/// Shared request resources supplied by the range executor to each operation.
pub struct RequestContext {
    /// Cluster identity obtained from the routing PD client.
    pub cluster_id: u64,
    /// Authentication configuration shared with the routing PD client.
    pub security_mgr: Arc<SecurityManager>,
    /// HTTP client reused by all batches and coverage rounds.
    pub client: HttpClient,
    /// Request budget, also bounded by the executor's overall deadline.
    pub timeout: Duration,
}

impl RequestContext {
    /// Posts JSON and returns the HTTP response, retrying transport failures.
    /// Status and response-based retry decisions belong to the operation.
    pub async fn post(
        &self,
        store: &Store,
        path: &str,
        request: &impl serde::Serialize,
    ) -> Result<Response<Bytes>> {
        let uri = self
            .security_mgr
            .build_uri(format!("{}{path}", store.status_address))
            .unwrap();
        let body = Bytes::from(serde_json::to_vec(request).unwrap());
        let start = Instant::now();
        // TODO: GPT arbitrarily chose this hard-coded retry interval.
        // Change it before merging.
        let retry_delay = Duration::from_millis(200);
        loop {
            let remaining = self.timeout.saturating_sub(start.elapsed());
            let attempt_timeout = (remaining / 2).max(Duration::from_nanos(1));
            let request = Request::post(uri.clone())
                .body(Body::from(body.clone()))
                .unwrap();
            let response = async {
                let response = tokio::time::timeout(attempt_timeout, self.client.request(request))
                    .await
                    .map_err(|_| HttpRequestError::Timeout(uri.to_string(), attempt_timeout))?
                    .map_err(|error| HttpRequestError::Http(uri.to_string(), error))?;
                let (parts, body) = response.into_parts();
                let body = tokio::time::timeout(attempt_timeout, hyper::body::to_bytes(body))
                    .await
                    .map_err(|_| HttpRequestError::Timeout(uri.to_string(), attempt_timeout))?
                    .map_err(|error| {
                        HttpRequestError::Http(
                            uri.to_string(),
                            security::HttpClientError::Hyper(error),
                        )
                    })?;
                Ok::<_, HttpRequestError>(Response::from_parts(parts, body))
            }
            .await;
            let error = match response {
                Ok(response) => return Ok(response),
                Err(error) => error,
            };
            slog_global::warn!("HTTP transport failed"; "store_id" => store.id, "error" => ?error);
            if self.timeout.saturating_sub(start.elapsed()) <= retry_delay {
                return Err(error.into());
            }
            tokio::time::sleep(retry_delay).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use hyper::{
        Response, StatusCode,
        service::{make_service_fn, service_fn},
    };

    use super::*;

    #[tokio::test]
    async fn test_post_returns_response_without_retrying_status() {
        for status in [
            StatusCode::OK,
            StatusCode::BAD_REQUEST,
            StatusCode::SERVICE_UNAVAILABLE,
        ] {
            let requests = Arc::new(AtomicUsize::new(0));
            let counter = requests.clone();
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let mut store = Store::default();
            store.status_address = listener.local_addr().unwrap().to_string();
            let service = make_service_fn(move |_| {
                let counter = counter.clone();
                async move {
                    Ok::<_, hyper::Error>(service_fn(move |request: Request<Body>| {
                        counter.fetch_add(1, Ordering::Relaxed);
                        async move {
                            assert_eq!(request.uri().path(), "/custom/export");
                            assert_eq!(request.method(), http::Method::POST);
                            let body = hyper::body::to_bytes(request.into_body()).await?;
                            assert_eq!(body, Bytes::from_static(b"[42]"));
                            Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(status)
                                    .body(Body::from("result"))
                                    .unwrap(),
                            )
                        }
                    }))
                }
            });
            let (shutdown, stopped) = tokio::sync::oneshot::channel::<()>();
            let server = hyper::Server::from_tcp(listener).unwrap().serve(service);
            let server = tokio::spawn(server.with_graceful_shutdown(async {
                let _ = stopped.await;
            }));
            let security_mgr = Arc::new(SecurityManager::default());
            let context = RequestContext {
                cluster_id: 42,
                client: security_mgr.http_client(hyper::Client::builder()).unwrap(),
                security_mgr,
                timeout: Duration::from_secs(5),
            };
            let result = context.post(&store, "/custom/export", &[42]).await;
            let _ = shutdown.send(());
            server.await.unwrap().unwrap();
            let response = result.unwrap();
            assert_eq!(response.status(), status);
            assert_eq!(response.into_body(), Bytes::from_static(b"result"));
            assert_eq!(requests.load(Ordering::Relaxed), 1);
        }
    }
}
