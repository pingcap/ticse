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

use std::{
    sync::{Arc, atomic::Ordering},
    thread::{self, JoinHandle},
    time::Duration,
};

use hyper::http;
use rand::prelude::*;
use tikv::config::TikvConfig;
use tikv_util::info;

use crate::{ServerCluster, tikv_worker_cop_url};

/// Reject new permits during independent per-worker intervals until workload
/// shutdown.
pub struct WorkerChaos {
    stop: std::sync::mpsc::Sender<()>,
    controller: Option<JoinHandle<()>>,
}

impl WorkerChaos {
    /// Start independent permit rejection schedules for the embedded pools.
    pub fn start(cluster: &ServerCluster, suite: &'static str) -> Self {
        use std::time::Instant;

        let mut targets =
            Vec::with_capacity(cluster.tikv_workers().len() + cluster.cop_workers().len());
        for (role, configs, workers) in [
            (
                "tikv",
                cluster.tikv_worker_configs(),
                cluster.tikv_workers(),
            ),
            ("cop", cluster.cop_worker_configs(), cluster.cop_workers()),
        ] {
            assert_eq!(workers.len(), configs.len());
            let mut ids = workers.keys().copied().collect::<Vec<_>>();
            ids.sort_unstable();
            for (replica, id) in ids.into_iter().enumerate() {
                let worker = &workers[&id];
                assert_eq!(
                    worker.memory_limiter().capacity(),
                    configs[&id].memory_limiter_capacity()
                );
                targets.push((role, replica, id, worker.permit_failpoint().to_owned()));
            }
        }
        let (stop, rx) = std::sync::mpsc::channel();
        if std::env::var("WORKER_MEMORY_CHAOS").as_deref() == Ok("off") {
            return Self {
                stop,
                controller: None,
            };
        }
        let seed = std::env::var("WORKER_MEMORY_SEED")
            .map(|s| s.parse::<u64>().unwrap())
            .unwrap_or_else(|_| rand::random());
        let origin = Instant::now();
        let controller = thread::spawn(move || {
            tikv_util::defer!({
                for (_, _, _, name) in &targets {
                    fail::remove(name);
                }
            });
            let mut streams = targets
                .iter()
                .map(|(role, replica, ..)| {
                    let role_seed = suite
                        .bytes()
                        .chain(role.bytes())
                        .fold(seed, |n, b| n.rotate_left(7) ^ u64::from(b));
                    StdRng::seed_from_u64(role_seed.wrapping_add(*replica as u64))
                })
                .collect::<Vec<_>>();
            let mut period = origin;
            let mut events = Vec::with_capacity(targets.len() * 2);
            loop {
                for (index, rng) in streams.iter_mut().enumerate() {
                    let duration = rng.gen_range(2..=10u64);
                    let offset = rng.gen_range(0..=60 - duration);
                    let start = period + Duration::from_secs(offset);
                    events.push((start, index, true));
                    events.push((start + Duration::from_secs(duration), index, false));
                }
                events.sort_unstable();
                for (at, index, enable) in events.drain(..) {
                    let wait = at.saturating_duration_since(Instant::now());
                    if !matches!(
                        rx.recv_timeout(wait),
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                    ) {
                        return;
                    }
                    let (role, replica, id, name) = &targets[index];
                    if enable {
                        fail::cfg(name, "return").unwrap();
                    } else {
                        fail::remove(name);
                    }
                    info!("worker permit rejection"; "suite" => suite, "role" => role,
                          "replica" => replica, "id" => id, "seed" => seed, "enabled" => enable,
                          "planned" => ?at.duration_since(origin), "elapsed" => ?origin.elapsed());
                }
                period += Duration::from_secs(60);
            }
        });
        Self {
            stop,
            controller: Some(controller),
        }
    }
}

impl Drop for WorkerChaos {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(controller) = self.controller.take() {
            let result = controller.join();
            if !thread::panicking() {
                result.unwrap();
            }
        }
    }
}

/// Stable endpoints across store restarts and worker version switches.
pub struct WorkerPools {
    tikv_workers: String,
    cop_workers: String,
    tikv_workers_count: usize,
    cop_workers_count: usize,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    server: Option<JoinHandle<()>>,
}

impl WorkerPools {
    /// Bind each nonempty pool. A single pool serves both read roles. Only TiKV
    /// accepts uploads.
    pub fn new(tikv_workers: &[u16], cop_workers: &[u16]) -> Self {
        let addresses = |ids: &[u16]| {
            ids.iter()
                .map(|&id| {
                    tikv_worker_cop_url(id)
                        .parse::<http::Uri>()
                        .unwrap()
                        .authority()
                        .unwrap()
                        .clone()
                })
                .collect()
        };
        Self::bind(addresses(tikv_workers), addresses(cop_workers))
    }

    /// TiKV listener address for compaction and uploads.
    pub fn tikv_workers_endpoint(&self) -> &str {
        &self.tikv_workers
    }

    /// Cop listener address for DAG reads.
    pub fn cop_workers_endpoint(&self) -> &str {
        &self.cop_workers
    }

    /// Verify the configured store routes after startup or a version switch.
    pub fn check_cluster_routes(&self, cluster: &ServerCluster, remote_cop_enabled: bool) {
        self.check_routes(cluster, cluster.get_node_configs(), remote_cop_enabled);
    }

    /// Check the store launch configs owned by the active server harness.
    pub fn check_routes(
        &self,
        cluster: &ServerCluster,
        stores: &std::collections::HashMap<u16, TikvConfig>,
        remote_cop_enabled: bool,
    ) {
        assert_eq!(cluster.tikv_worker_configs().len(), self.tikv_workers_count);
        assert_eq!(cluster.cop_worker_configs().len(), self.cop_workers_count);
        assert!(!stores.is_empty());
        for config in stores.values() {
            self.check_store_routes(config, remote_cop_enabled);
        }
    }

    fn check_store_routes(&self, config: &TikvConfig, remote_cop_enabled: bool) {
        assert_eq!(
            config.dfs.remote_compactor_addr,
            format!("http://{}/compact", self.tikv_workers)
        );
        if remote_cop_enabled {
            assert_eq!(
                config.kvengine.remote_worker_addr,
                format!("http://{}/coprocessor", self.tikv_workers),
                "remote worker route"
            );
            assert_eq!(
                config.kvengine.remote_coprocessor_addr,
                format!("http://{}/coprocessor", self.cop_workers)
            );
        } else {
            assert!(config.kvengine.remote_worker_addr.is_empty());
            assert!(config.kvengine.remote_coprocessor_addr.is_empty());
        }
    }

    fn bind(
        tikv_workers: Vec<http::uri::Authority>,
        cop_workers: Vec<http::uri::Authority>,
    ) -> Self {
        assert!(
            !tikv_workers.is_empty() || !cop_workers.is_empty(),
            "at least one worker is required"
        );
        let tikv_workers_count = tikv_workers.len();
        let cop_workers_count = cop_workers.len();
        let bind = || std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let tikv_listener = (!tikv_workers.is_empty()).then(bind);
        let cop_listener = (!cop_workers.is_empty()).then(bind);
        let (shutdown, done) = tokio::sync::oneshot::channel();
        let tikv_workers_addr = tikv_listener
            .as_ref()
            .or(cop_listener.as_ref())
            .unwrap()
            .local_addr()
            .unwrap()
            .to_string();
        let cop_workers_addr = cop_listener
            .as_ref()
            .or(tikv_listener.as_ref())
            .unwrap()
            .local_addr()
            .unwrap()
            .to_string();
        let server = thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let (stop, stopped) = tokio::sync::watch::channel(false);
                let left = Self::serve(tikv_listener, tikv_workers, false, stopped.clone());
                let right = Self::serve(cop_listener, cop_workers, true, stopped);
                tokio::join!(left, right, async {
                    let _ = done.await;
                    let _ = stop.send(true);
                });
            });
        });
        Self {
            tikv_workers: tikv_workers_addr,
            cop_workers: cop_workers_addr,
            tikv_workers_count,
            cop_workers_count,
            shutdown: Some(shutdown),
            server: Some(server),
        }
    }

    async fn serve(
        listener: Option<std::net::TcpListener>,
        backends: Vec<http::uri::Authority>,
        is_cop_pool: bool,
        mut stopped: tokio::sync::watch::Receiver<bool>,
    ) {
        use std::sync::atomic::AtomicUsize;

        use hyper::{
            Body, Client, Request, Response, Server,
            service::{make_service_fn, service_fn},
        };
        let Some(listener) = listener else { return };
        let backends = Arc::new(backends);
        let cursors = Arc::new([(); 4].map(|_| AtomicUsize::new(0)));
        let attempts = cursors.clone();
        let client = Client::builder()
            .retry_canceled_requests(false)
            .build_http::<Body>();
        let make = make_service_fn(move |_| {
            let client = client.clone();
            let backends = backends.clone();
            let cursors = cursors.clone();
            async move {
                Ok::<_, std::io::Error>(service_fn(move |mut request: Request<Body>| {
                    let client = client.clone();
                    let route = match request.uri().path() {
                        "/compact" => Some(0),
                        "/txn_chunk" if !is_cop_pool => Some(1),
                        "/coprocessor" => Some(2),
                        "/coprocessor/batch" => Some(3),
                        _ => None,
                    };
                    let backend = route.map(|path| {
                        backends[cursors[path].fetch_add(1, Ordering::Relaxed) % backends.len()]
                            .clone()
                    });
                    async move {
                        let Some(authority) = backend else {
                            return Ok::<_, hyper::Error>(
                                Response::builder().status(404).body(Body::empty()).unwrap(),
                            );
                        };
                        Self::strip(request.headers_mut());
                        request
                            .headers_mut()
                            .insert(http::header::HOST, authority.as_str().parse().unwrap());
                        let mut parts = request.uri().clone().into_parts();
                        parts.scheme = Some(http::uri::Scheme::HTTP);
                        parts.authority = Some(authority);
                        *request.uri_mut() = http::Uri::from_parts(parts).unwrap();
                        let mut response = client.request(request).await?;
                        Self::strip(response.headers_mut());
                        Ok(response)
                    }
                }))
            }
        });
        Server::from_tcp(listener)
            .unwrap()
            .serve(make)
            .with_graceful_shutdown(async move {
                let _ = stopped.changed().await;
            })
            .await
            .unwrap();
        for (path, cursor) in attempts.iter().enumerate() {
            info!("pool assignments"; "cop" => is_cop_pool, "route" => path, "attempts" => cursor.load(Ordering::Relaxed));
        }
    }

    fn strip(headers: &mut http::HeaderMap) {
        while let Some(value) = headers.remove(http::header::CONNECTION) {
            if let Ok(value) = value.to_str() {
                for name in value.split(',') {
                    headers.remove(name.trim());
                }
            }
        }
        for name in [
            "keep-alive",
            "proxy-connection",
            "proxy-authenticate",
            "proxy-authorization",
            "te",
            "trailer",
            "transfer-encoding",
            "upgrade",
        ] {
            headers.remove(name);
        }
    }
}

impl Drop for WorkerPools {
    fn drop(&mut self) {
        if let Some(stop) = self.shutdown.take() {
            let _ = stop.send(());
        }
        if let Some(server) = self.server.take() {
            let result = server.join();
            if !thread::panicking() {
                result.unwrap();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use hyper::http;

    #[test]
    fn test_single_pool_shares_one_listener_for_both_roles() {
        for (tikv, cop) in [(&[1][..], &[][..]), (&[][..], &[2][..])] {
            let pools = super::WorkerPools::new(tikv, cop);
            assert_eq!(pools.tikv_workers_endpoint(), pools.cop_workers_endpoint());
            let mut config = tikv::config::TikvConfig::default();
            config.dfs.remote_compactor_addr = format!("http://{}/compact", pools.tikv_workers);
            pools.check_store_routes(&config, false);
            config.kvengine.remote_worker_addr =
                format!("http://{}/coprocessor", pools.tikv_workers);
            config.kvengine.remote_coprocessor_addr = config.kvengine.remote_worker_addr.clone();
            pools.check_store_routes(&config, true);
        }
    }

    #[test]
    fn test_worker_pools_route_unequal_replica_counts() {
        use std::io::{Read, Write};
        let listeners = (0..4)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect::<Vec<_>>();
        let addresses = listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap().to_string().parse().unwrap())
            .collect::<Vec<_>>();
        let pools = super::WorkerPools::bind(addresses[..1].to_vec(), addresses[1..].to_vec());
        let routes = [
            "/coprocessor",
            "/coprocessor/batch",
            "/compact",
            "/txn_chunk",
        ];
        let upstream = std::thread::spawn(move || {
            for index in [0, 1, 0, 2, 0, 3, 0, 1] {
                for route in routes {
                    if index != 0 && route == "/txn_chunk" {
                        continue;
                    }
                    let (mut stream, _) = listeners[index].accept().unwrap();
                    let mut buf = [0; 1024];
                    let n = stream.read(&mut buf).unwrap();
                    assert!(buf[..n].starts_with(format!("POST {route} ").as_bytes()));
                    write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\n{index}"
                    )
                    .unwrap();
                }
            }
        });
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let client = hyper::Client::new();
            let send = |addr: &str, route: &str| {
                let request = hyper::Request::post(format!("http://{addr}{route}"))
                    .body(hyper::Body::empty())
                    .unwrap();
                tokio::time::timeout(std::time::Duration::from_secs(5), client.request(request))
            };
            for addr in [&pools.tikv_workers, &pools.cop_workers] {
                let response = send(addr, "/unknown").await.unwrap().unwrap();
                assert_eq!(response.status(), http::StatusCode::NOT_FOUND);
            }
            for expected in ["1", "2", "3", "1"] {
                for (addr, result) in [(&pools.tikv_workers, "0"), (&pools.cop_workers, expected)] {
                    for route in routes {
                        let response = send(addr, route).await.unwrap().unwrap();
                        if addr == &pools.cop_workers && route == "/txn_chunk" {
                            assert_eq!(response.status(), http::StatusCode::NOT_FOUND);
                        } else {
                            assert_eq!(hyper::body::to_bytes(response).await.unwrap(), result);
                        }
                    }
                }
            }
        });
        upstream.join().unwrap();
    }

    #[test]
    #[should_panic(expected = "remote worker route")]
    fn test_missing_remote_worker_route_after_downgrade() {
        let pools = super::WorkerPools::new(&[1], &[2]);
        let mut config = tikv::config::TikvConfig::default();
        config.dfs.remote_compactor_addr = format!("http://{}/compact", pools.tikv_workers);
        config.kvengine.remote_coprocessor_addr =
            format!("http://{}/coprocessor", pools.cop_workers);
        pools.check_store_routes(&config, true);
    }

    #[tokio::test]
    async fn test_pool_forwards_rejection_and_disconnect_once() {
        use tokio::{
            io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
            net::TcpListener,
        };

        let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr =
            |listener: &TcpListener| listener.local_addr().unwrap().to_string().parse().unwrap();
        let pools = super::WorkerPools::bind(vec![addr(&first), addr(&second)], vec![addr(&first)]);
        let upstream = async move {
            for (index, listener) in [first, second].into_iter().enumerate() {
                let (stream, _) = listener.accept().await.unwrap();
                let mut line = String::new();
                let mut reader = BufReader::new(stream);
                reader.read_line(&mut line).await.unwrap();
                assert!(line.starts_with("POST /txn_chunk?id=1 "));
                if index == 0 {
                    loop {
                        line.clear();
                        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
                        if line == "\r\n" {
                            break;
                        }
                    }
                    reader.get_mut().write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy").await.unwrap();
                }
            }
        };
        let exchange = async {
            let client = hyper::Client::new();
            let send = || {
                client.request(
                    hyper::Request::post(format!("http://{}/txn_chunk?id=1", pools.tikv_workers))
                        .body(hyper::Body::empty())
                        .unwrap(),
                )
            };
            let response = send().await.unwrap();
            assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(hyper::body::to_bytes(response).await.unwrap(), "busy");
            send().await.unwrap_err();
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(upstream, exchange);
        })
        .await
        .expect("worker pool did not forward both requests in time");
    }
}
