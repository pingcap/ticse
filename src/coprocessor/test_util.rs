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

//! A scripted remote worker for coprocessor tests. It exposes transport
//! facts only: the captured request bodies of each route.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use bytes::Bytes;
use http::StatusCode;

/// A route's reply script: request `n` takes entry `n`, and the last entry
/// repeats. An empty script answers 500, so a route that the test does not
/// expect fails the caller fast instead of hanging.
#[derive(Clone)]
struct Script {
    replies: Vec<(StatusCode, Vec<u8>)>,
    served: Arc<AtomicUsize>,
}

impl Script {
    fn next(&self) -> (StatusCode, Vec<u8>) {
        let index = self.served.fetch_add(1, Ordering::SeqCst);
        match self.replies.get(index).or(self.replies.last()) {
            Some(reply) => reply.clone(),
            None => (
                StatusCode::INTERNAL_SERVER_ERROR,
                b"unexpected route".to_vec(),
            ),
        }
    }
}

/// A local scripted worker serving `/coprocessor` (unary) and
/// `/coprocessor/batch` routes on its own runtime.
pub struct ScriptedWorker {
    pub url: String,
    requests: Arc<Mutex<Vec<(String, Bytes)>>>,
    _runtime: tokio::runtime::Runtime,
}

impl ScriptedWorker {
    /// Starts a worker whose batch and unary routes each follow one script.
    pub fn start(batch: Vec<(StatusCode, Vec<u8>)>, unary: Vec<(StatusCode, Vec<u8>)>) -> Self {
        Self::serve(batch, unary, false)
    }

    /// A worker which rejects every unary attempt at scan-group admission.
    pub fn rejecting_scan_group() -> Self {
        Self::serve(
            vec![],
            vec![(StatusCode::SERVICE_UNAVAILABLE, vec![])],
            true,
        )
    }

    fn serve(
        batch: Vec<(StatusCode, Vec<u8>)>,
        unary: Vec<(StatusCode, Vec<u8>)>,
        group_busy: bool,
    ) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let batch = Script {
            replies: batch,
            served: Arc::new(AtomicUsize::new(0)),
        };
        let unary = Script {
            replies: unary,
            served: Arc::new(AtomicUsize::new(0)),
        };
        let server_requests = Arc::clone(&requests);
        let service = hyper::service::make_service_fn(move |_| {
            let requests = Arc::clone(&server_requests);
            let batch = batch.clone();
            let unary = unary.clone();
            async move {
                Ok::<_, std::convert::Infallible>(hyper::service::service_fn(move |request| {
                    let requests = Arc::clone(&requests);
                    let (status, body) = if request.uri().path() == "/coprocessor/batch" {
                        batch.next()
                    } else {
                        unary.next()
                    };
                    async move {
                        let path = request.uri().path().to_owned();
                        let request_body =
                            hyper::body::to_bytes(request.into_body()).await.unwrap();
                        requests.lock().unwrap().push((path, request_body));
                        let mut response = hyper::Response::builder().status(status);
                        if group_busy {
                            response = response
                                .header(super::remote_dispatcher::COP_GROUP_BUSY_HEADER, "1");
                        }
                        Ok::<_, std::convert::Infallible>(
                            response.body(hyper::Body::from(body)).unwrap(),
                        )
                    }
                }))
            }
        });
        runtime.spawn(async move {
            let _ = hyper::Server::from_tcp(listener)
                .unwrap()
                .serve(service)
                .await;
        });
        Self {
            url: format!("http://{address}/coprocessor"),
            requests,
            _runtime: runtime,
        }
    }

    /// The bodies of the requests on `path`, in arrival order.
    pub fn bodies(&self, path: &str) -> Vec<Bytes> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(seen, _)| seen == path)
            .map(|(_, body)| body.clone())
            .collect()
    }
}
