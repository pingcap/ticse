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
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use cloud_worker::CloudWorker;
use http::StatusCode;
use security::SecurityConfig;
use test_cloud_server::{
    ServerCluster, ServerClusterBuilder, TikvWorkerOptions, alloc_node_id_vec,
    oss::{ObjectStorageService, prepare_dfs},
};
use test_pd_client::PdWrapper;
use tikv_util::{config::ReadableDuration, sys::SysQuota};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use super::FailpointGuard;

struct Fixture {
    worker: Option<CloudWorker>,
    cluster: ServerCluster,
    runtime: tokio::runtime::Runtime,
    addr: String,
    oss: ObjectStorageService,
    _temp: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        test_util::init_log_for_test();
        let (temp, oss, dfs_config) = prepare_dfs("txn-chunk-admission");
        let pd = PdWrapper::new_test(1, &SecurityConfig::default(), None);
        let mut cluster = ServerClusterBuilder::new(alloc_node_id_vec(1), |_, conf| {
            conf.dfs = dfs_config.clone();
        })
        .pd(pd)
        .build();
        cluster.wait_region_replicated(&[], 1);
        cluster.new_client().split_keyspace(1);
        let mut options = TikvWorkerOptions {
            register: false,
            ..Default::default()
        };
        options.disable_ia();
        cluster.generate_tikv_worker_configs(alloc_node_id_vec(1), options);
        let mut config = cluster
            .tikv_worker_configs()
            .values()
            .next()
            .unwrap()
            .clone();
        config.txn_chunk_limiter.global_concurrency_factor = 2.5 / SysQuota::cpu_cores_quota();
        config.txn_chunk_limiter.keyspace_concurrency_factor =
            config.txn_chunk_limiter.global_concurrency_factor;
        config.txn_chunk_limiter.max_queue_size = 1;
        config.txn_chunk_limiter.wait_timeout = ReadableDuration::millis(500);
        config.validate().unwrap();
        let addr = config.addr.clone();
        let mut worker = CloudWorker::new(config, None, 2, cluster.get_pure_pd_client());
        worker.start();
        Self {
            worker: Some(worker),
            cluster,
            runtime: tokio::runtime::Runtime::new().unwrap(),
            addr,
            oss,
            _temp: temp,
        }
    }

    // Send only headers: any response proves the endpoint did not await a body.
    fn connect(&self, method: &str, query: &str) -> TcpStream {
        self.runtime.block_on(async {
            let mut stream = TcpStream::connect(&self.addr).await.unwrap();
            let headers = format!("{method} /txn_chunk?{query} HTTP/1.1\r\nHost: {}\r\nContent-Length: 4\r\nConnection: close\r\n\r\n", self.addr);
            stream.write_all(headers.as_bytes()).await.unwrap();
            stream
        })
    }

    fn response(&self, mut stream: TcpStream, status: StatusCode) -> String {
        self.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), async {
                let mut bytes = Vec::new();
                stream.read_to_end(&mut bytes).await.unwrap();
                let response = String::from_utf8(bytes).unwrap();
                assert!(
                    response.starts_with(&format!("HTTP/1.1 {}", status.as_u16())),
                    "{}",
                    response
                );
                response
            })
            .await
            .unwrap()
        })
    }

    fn post(&self, valid: bool) -> TcpStream {
        let mut stream = self.connect("POST", "keyspace_id=1");
        // CRC32 of an empty payload is zero; a nonzero CRC exercises error cleanup.
        self.runtime
            .block_on(stream.write_all(&[u8::from(!valid), 0, 0, 0]))
            .unwrap();
        stream
    }

    fn wait_for(&self, predicate: impl Fn() -> bool) {
        self.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), async {
                while !predicate() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
        });
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.worker.take().unwrap().shutdown();
        self.cluster.stop();
        self.oss.shutdown();
    }
}

fn metric(name: &str, labels: &[(&str, &str)]) -> f64 {
    prometheus::gather()
        .iter()
        .filter(|family| family.get_name() == name)
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            labels.iter().all(|(key, value)| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == *key && label.get_value() == *value)
            })
        })
        .map(|metric| metric.get_counter().get_value() + metric.get_gauge().get_value())
        .sum()
}

fn waiting() -> f64 {
    metric(
        "tikv_worker_limiter_waiting_requests_counter",
        &[("type", "txn_chunk")],
    )
}

fn rejected(reason: &str) -> f64 {
    metric(
        "tikv_worker_upload_rejections_total",
        &[("endpoint", "txn_chunk"), ("reason", reason)],
    )
}

#[test]
fn test_txn_chunk_admission_gates_body_and_rejects_before_metadata() {
    let fixture = Fixture::new();
    let reads = Arc::new(AtomicUsize::new(0));
    let metadata = Arc::new(AtomicUsize::new(0));
    let reads_cb = reads.clone();
    let metadata_cb = metadata.clone();
    let _guard = FailpointGuard::new()
        .cfg_callback("worker_txn_chunk_before_body_read", move || {
            reads_cb.fetch_add(1, Ordering::SeqCst);
        })
        .cfg_callback("worker_txn_chunk_before_keyspace_info", move || {
            metadata_cb.fetch_add(1, Ordering::SeqCst);
        });

    // Occupy both permits with uploads that have not sent their bodies yet.
    let first = fixture.connect("POST", "keyspace_id=1");
    fixture.wait_for(|| reads.load(Ordering::SeqCst) == 1);
    let second = fixture.connect("POST", "keyspace_id=1");
    fixture.wait_for(|| reads.load(Ordering::SeqCst) == 2);
    let queue_full_before = rejected("queue_full");
    let timeout_before = rejected("wait_timeout");
    let waiter = fixture.connect("POST", "keyspace_id=1");
    fixture.wait_for(|| waiting() == 1.0);
    let response = fixture.response(
        fixture.connect("POST", "keyspace_id=1"),
        StatusCode::SERVICE_UNAVAILABLE,
    );
    assert!(response.contains("queue_full"));
    assert_eq!(rejected("queue_full"), queue_full_before + 1.0);

    // Invalid requests bypass even a saturated admission queue and never call PD.
    for (method, query) in [
        ("PUT", "keyspace_id=1"),
        ("POST", ""),
        ("GET", "keyspace_id=not-a-number"),
        ("POST", "keyspace_id=1&api_version=invalid"),
        ("POST", "keyspace_id=1&api_version=3"),
    ] {
        fixture.response(fixture.connect(method, query), StatusCode::BAD_REQUEST);
    }
    let response = fixture.response(waiter, StatusCode::SERVICE_UNAVAILABLE);
    assert!(response.contains("wait_timeout"));
    assert_eq!(rejected("wait_timeout"), timeout_before + 1.0);
    assert_eq!(waiting(), 0.0);
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    assert_eq!(metadata.load(Ordering::SeqCst), 0);

    // Body errors release admission. GET does metadata work without reading its
    // declared but absent body, and its legacy JSON response is unchanged.
    drop((first, second));
    let response = fixture.response(fixture.connect("GET", "keyspace_id=1"), StatusCode::OK);
    assert!(response.contains("{\"available\":true}"));
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    assert_eq!(metadata.load(Ordering::SeqCst), 1);
    fixture.response(
        fixture.connect("GET", "keyspace_id=999"),
        StatusCode::INTERNAL_SERVER_ERROR,
    );
    fixture.response(fixture.post(false), StatusCode::BAD_REQUEST);
    fixture.response(fixture.post(true), StatusCode::OK);
}

#[test]
fn test_txn_chunk_disconnect_keeps_worker_metadata_and_upload_admitted() {
    let fixture = Fixture::new();
    for stage in [
        "worker_txn_chunk_before_keyspace_info",
        "worker_txn_chunk_before_upload",
    ] {
        let disconnected = Arc::new(AtomicUsize::new(0));
        let disconnected_cb = disconnected.clone();
        let _waiter_guard =
            FailpointGuard::new().cfg_callback("worker_txn_chunk_http_waiter_dropped", move || {
                disconnected_cb.fetch_add(1, Ordering::SeqCst);
            });
        let (arrivals, mut arrived) = tokio::sync::mpsc::unbounded_channel();
        let guard = FailpointGuard::new().cfg_callback(stage, move || {
            let (release, wait) = tokio::sync::oneshot::channel();
            arrivals.send(release).unwrap();
            tokio::task::block_in_place(|| {
                let _ = wait.blocking_recv();
            });
        });
        let first = fixture.post(true);
        let release_first = fixture.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), arrived.recv())
                .await
                .unwrap()
                .unwrap()
        });
        let second = fixture.post(true);
        let release_second = fixture.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), arrived.recv())
                .await
                .unwrap()
                .unwrap()
        });
        drop((first, second));
        fixture.wait_for(|| disconnected.load(Ordering::SeqCst) == 2);
        // Both HTTP waiters are gone, but neither worker's admission is free.
        fixture.response(
            fixture.connect("GET", "keyspace_id=1"),
            StatusCode::SERVICE_UNAVAILABLE,
        );
        assert_eq!(waiting(), 0.0);
        drop(guard);
        release_first.send(()).unwrap();
        release_second.send(()).unwrap();
        fixture.response(fixture.connect("GET", "keyspace_id=1"), StatusCode::OK);
        // Completion and construction errors both leave capacity usable again.
        fixture.response(fixture.post(false), StatusCode::BAD_REQUEST);
        fixture.response(fixture.post(true), StatusCode::OK);
    }
}
