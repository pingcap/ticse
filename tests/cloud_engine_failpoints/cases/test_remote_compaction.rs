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
        Arc, Condvar, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    time::Duration,
};

use bytes::Bytes;
use cloud_worker::CloudWorker;
use http::StatusCode;
use hyper::{Body, Client, Request};
use kvengine::{
    CURRENT_COMPACTOR_VERSION, CompactionRequest, CompactionType, FileMeta, GLOBAL_SHARD_END_KEY,
    WRITE_CF,
    dfs::{FileType, Options},
    l1_plus_compaction_for_test,
    table::{ChecksumType, InnerKey, NO_COMPRESSION, Value, sstable::Builder},
};
use kvenginepb::ChangeSet;
use protobuf::Message;
use test_cloud_server::{
    ServerCluster, ServerClusterBuilder, TikvWorkerOptions, alloc_node_id_vec, must_wait,
    oss::prepare_dfs, tikv_bin::wait_tikv_worker_healthy,
};
use tikv_util::{
    config::{ReadableDuration, ReadableSize},
    sys::SysQuota,
};

use super::FailpointGuard;

const PROCESSING: &str = "tikv_worker_remote_compact_processing_requests_counter";
const MEMORY: &str = "tikv_worker_memory_limiter_current_used";
const WAITING: &str = "tikv_worker_limiter_waiting_requests_counter";

fn copy_request(request: &CompactionRequest) -> CompactionRequest {
    serde_json::from_value(serde_json::to_value(request).unwrap()).unwrap()
}

// Failpoint tests run serially; filter the limiter gauge to compactions only.
fn gauge(name: &str) -> f64 {
    prometheus::gather()
        .iter()
        .filter(|family| family.get_name() == name)
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .all(|label| label.get_name() != "type" || label.get_value() == "compaction")
        })
        .map(|metric| metric.get_gauge().get_value())
        .sum()
}

fn failures(reason: &str) -> f64 {
    prometheus::gather()
        .iter()
        .filter(|family| family.get_name() == "tikv_worker_remote_compact_failed_requests_counter")
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .any(|label| label.get_name() == "type" && label.get_value() == reason)
        })
        .map(|metric| metric.get_counter().get_value())
        .sum()
}

struct Gate(Arc<(Mutex<bool>, Condvar)>);

impl Gate {
    fn new() -> Self {
        Self(Arc::new((Mutex::new(false), Condvar::new())))
    }

    fn release(&self) {
        *self.0.0.lock().unwrap() = true;
        self.0.1.notify_all();
    }

    fn pause(&self, name: &'static str) -> (FailpointGuard, mpsc::Receiver<()>) {
        let state = self.0.clone();
        let (tx, rx) = mpsc::channel();
        let guard = FailpointGuard::new().cfg_callback(name, move || {
            let _ = tx.send(());
            let (released, _) = state
                .1
                .wait_timeout_while(
                    state.0.lock().unwrap(),
                    Duration::from_secs(30),
                    |released| !*released,
                )
                .unwrap();
            assert!(*released, "compaction was not released");
        });
        (guard, rx)
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.release();
    }
}

struct Fixture {
    worker: Option<CloudWorker>,
    cluster: ServerCluster,
    runtime: tokio::runtime::Runtime,
    request: CompactionRequest,
    next_id: AtomicU64,
    endpoint: String,
    _oss: test_cloud_server::oss::ObjectStorageService,
    _temp: tempfile::TempDir,
}

impl Fixture {
    fn new(streaming: bool, concurrency: usize) -> Self {
        let (temp, oss, dfs_config) = prepare_dfs("remote_compaction_admission");
        let mut cluster = ServerClusterBuilder::new(alloc_node_id_vec(1), |_, conf| {
            conf.dfs = dfs_config.clone();
        })
        .pd_server_cnt(1)
        .build();
        let worker_id = alloc_node_id_vec(1);
        let mut opts = TikvWorkerOptions::default();
        opts.disable_ia();
        opts.register = false;
        opts.streaming_enabled = streaming;
        opts.streaming_min_streamed_input_size = ReadableSize(0);
        cluster.generate_tikv_worker_configs(worker_id.clone(), opts);
        let mut config = cluster.tikv_worker_configs()[&worker_id[0]].clone();
        config.compaction_limiter.global_concurrency_factor =
            concurrency as f64 / SysQuota::cpu_cores_quota();
        config.coprocessor_limiter.vector_index_concurrency_factor = f64::EPSILON;
        config.compaction_limiter.max_queue_size = 1;
        config.compaction_limiter.wait_timeout = ReadableDuration::secs(2);
        // Test concurrency ownership without triggering the deliberate streamed
        // reservation clamp or rejecting a second request for lack of memory.
        config.memory_upper_threshold = ReadableSize::mb(512).0.into();
        let endpoint = config.addr.clone();
        // Keep spare threads for requests checking admission while two workers pause.
        let mut worker = CloudWorker::new(config, None, 4, cluster.get_pure_pd_client());
        worker.start();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime
            .block_on(wait_tikv_worker_healthy(
                endpoint.clone(),
                Arc::new(security::SecurityManager::default()),
                Duration::from_secs(10),
            ))
            .unwrap();
        let dfs = cluster.get_dfs().unwrap();
        let mut request = CompactionRequest {
            engine_id: 1,
            shard_id: 1,
            shard_ver: 1,
            compactor_version: CURRENT_COMPACTOR_VERSION,
            outer_end: GLOBAL_SHARD_END_KEY.to_vec(),
            compaction_tp: l1_plus_compaction_for_test(vec![9001], vec![9002], 1),
            ..Default::default()
        };
        runtime.block_on(async {
            for (id, level, base) in [(9001, 1, 0), (9002, 2, 1)] {
                let mut builder =
                    Builder::new(id, 4096, NO_COMPRESSION, 0, ChecksumType::Crc32c, None);
                for i in 0..2000 {
                    let key = format!("{:08}", i * 2 + base);
                    let value = Value::encode_buf(0u8, &[0], 1, key.as_bytes());
                    builder
                        .add(
                            InnerKey::from_inner_buf(key.as_bytes()),
                            &Value::decode(&value),
                            None,
                        )
                        .unwrap();
                }
                let mut buf = Vec::with_capacity(builder.estimated_size());
                let meta = builder.finish(0, &mut buf).unwrap();
                request.input_size += buf.len() as u64;
                request.input_files.insert(
                    id,
                    FileMeta {
                        cf: WRITE_CF as i8,
                        level,
                        file_type: FileType::Sst,
                        smallest: Bytes::copy_from_slice(&meta.smallest),
                        biggest: Bytes::copy_from_slice(&meta.biggest),
                        table_meta_off: meta.meta_offset,
                        ..Default::default()
                    },
                );
                dfs.create(id, Bytes::from(buf), Options::default())
                    .await
                    .unwrap();
            }
        });
        Self {
            worker: Some(worker),
            cluster,
            runtime,
            request,
            next_id: AtomicU64::new(10000),
            endpoint,
            _oss: oss,
            _temp: temp,
        }
    }

    fn body(&self, request: &CompactionRequest) -> Vec<u8> {
        let mut request = copy_request(request);
        let id = self.next_id.fetch_add(16, Ordering::Relaxed);
        request.file_ids = (id..id + 16).collect();
        serde_json::to_vec(&request).unwrap()
    }

    fn connect(&self, request: &CompactionRequest) -> tokio::net::TcpStream {
        let body = self.body(request);
        self.runtime.block_on(async {
            use tokio::io::AsyncWriteExt;
            let mut stream = tokio::net::TcpStream::connect(&self.endpoint)
                .await
                .unwrap();
            let headers = format!(
                "POST /compact HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\n\r\n",
                self.endpoint,
                body.len()
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
            stream
        })
    }

    fn send(&self, request: &CompactionRequest) -> tokio::task::JoinHandle<(StatusCode, Bytes)> {
        let body = self.body(request);
        let url = format!("http://{}/compact", self.endpoint);
        self.runtime.spawn(async move {
            let response = Client::new()
                .request(Request::post(url).body(Body::from(body)).unwrap())
                .await
                .unwrap();
            (
                response.status(),
                hyper::body::to_bytes(response.into_body()).await.unwrap(),
            )
        })
    }

    fn finish(
        &self,
        task: tokio::task::JoinHandle<(StatusCode, Bytes)>,
        expected: StatusCode,
    ) -> Bytes {
        let (status, body) = self.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(20), task)
                .await
                .unwrap()
                .unwrap()
        });
        assert_eq!(status, expected, "{}", String::from_utf8_lossy(&body));
        body
    }

    fn assert_drained(&self) {
        must_wait(
            || gauge(PROCESSING) == 0.0 && gauge(MEMORY) == 0.0 && gauge(WAITING) == 0.0,
            10,
            || "compaction admission did not drain".to_owned(),
        );
    }

    fn assert_success(&self) {
        let body = self.finish(self.send(&self.request), StatusCode::OK);
        let mut cs = ChangeSet::new();
        cs.merge_from_bytes(&body).unwrap();
        assert!(!cs.get_compaction().get_table_creates().is_empty());
        self.assert_drained();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.worker.take().unwrap().shutdown();
        self.cluster.stop();
    }
}

#[test]
fn test_remote_compaction_disconnect_keeps_admission_through_preparation_and_execution() {
    for streaming in [true, false] {
        let fixture = Fixture::new(streaming, 2);
        // A streamed read happens during preparation; whole-file reads happen inside
        // local_compact. Both hold a real pending DFS response across disconnects.
        let gate = Gate::new();
        let (guard, started) = gate.pause("mock_s3_before_get_object");
        let (tx, disconnected) = mpsc::channel();
        let _guard = guard.cfg_callback("worker_compact_http_waiter_dropped", move || {
            let _ = tx.send(());
        });
        for count in 1..=2 {
            let previous_memory = gauge(MEMORY);
            let connection = fixture.connect(&fixture.request);
            if count == 1 {
                started.recv_timeout(Duration::from_secs(10)).unwrap();
            }
            // The mock can have only one serving thread. The second request may
            // wait for it rather than reach the callback, but must retain admission.
            must_wait(
                || gauge(PROCESSING) == count as f64 && gauge(MEMORY) > previous_memory,
                5,
                || "compaction did not retain its admission".to_owned(),
            );
            drop(connection);
            disconnected.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        assert_eq!(gauge(PROCESSING), 2.0);
        let held = gauge(MEMORY);
        assert!(held > 0.0);

        // Neither disconnect frees a slot. The bounded queue and timeout keep
        // their existing 503 responses and reason counters.
        let full = failures("queue_full");
        let timeout = failures("wait_timeout");
        let queued = fixture.send(&fixture.request);
        must_wait(
            || gauge(WAITING) == 1.0,
            5,
            || "compaction did not queue".to_owned(),
        );
        let body = fixture.finish(
            fixture.send(&fixture.request),
            StatusCode::SERVICE_UNAVAILABLE,
        );
        assert_eq!(body.as_ref(), b"compaction request wait queue is full");
        assert_eq!(failures("queue_full"), full + 1.0);
        let body = fixture.finish(queued, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body.as_ref(), b"wait permit timeout");
        assert_eq!(failures("wait_timeout"), timeout + 1.0);
        assert_eq!(gauge(PROCESSING), 2.0);
        assert_eq!(gauge(MEMORY), held);

        gate.release();
        fixture.assert_drained();
        fixture.assert_success();
    }
}

#[test]
fn test_remote_compaction_disconnect_keeps_vector_permits_through_preparation_and_execution() {
    for phase in [
        "worker_compact_before_open_inputs",
        "worker_compact_before_execute",
    ] {
        let fixture = Fixture::new(false, 4);
        let mut request = copy_request(&fixture.request);
        request.compaction_tp = CompactionType::VectorIndex(Default::default());
        // Controlled failures avoid needing an actual vector index: malformed
        // encryption metadata fails preparation; an old version fails execution.
        let status = if phase == "worker_compact_before_open_inputs" {
            request.exported_encryption_meta = vec![0xff];
            StatusCode::BAD_REQUEST
        } else {
            request.compactor_version = CURRENT_COMPACTOR_VERSION - 1;
            StatusCode::INTERNAL_SERVER_ERROR
        };
        let gate = Gate::new();
        let (guard, started) = gate.pause(phase);
        let (tx, disconnected) = mpsc::channel();
        let _guard = guard.cfg_callback("worker_compact_http_waiter_dropped", move || {
            let _ = tx.send(());
        });
        for _ in 0..2 {
            let connection = fixture.connect(&request);
            started.recv_timeout(Duration::from_secs(10)).unwrap();
            drop(connection);
            disconnected.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        assert_eq!(gauge(PROCESSING), 2.0);
        let held = gauge(MEMORY);
        assert!(held > 0.0);
        // Global slots are available, so only the retained vector permits can reject
        // this request. Releasing either on disconnect would let it reach the gate.
        let body = fixture.finish(fixture.send(&request), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body.as_ref(), b"vector index compaction requests throttled");
        assert_eq!(gauge(MEMORY), held);
        gate.release();
        fixture.assert_drained();
        fixture.finish(fixture.send(&request), status);
        fixture.assert_drained();
        fixture.assert_success();
    }
}

#[test]
fn test_remote_compaction_failures_release_admission_for_subsequent_requests() {
    for streaming in [true, false] {
        let fixture = Fixture::new(streaming, 2);
        let mut request = copy_request(&fixture.request);
        if streaming {
            // Opening streamed metadata fails during preparation.
            request.input_files.get_mut(&9001).unwrap().table_meta_off = u32::MAX;
        } else {
            // A supported but obsolete version reaches local_compact, which rejects
            // it after memory admission (the HTTP precheck only rejects newer ones).
            request.compactor_version = CURRENT_COMPACTOR_VERSION - 1;
        }
        // More failures than slots catches leaked permits as well as double drops.
        for _ in 0..3 {
            fixture.finish(fixture.send(&request), StatusCode::INTERNAL_SERVER_ERROR);
            fixture.assert_drained();
        }
        // A missing whole-file input fails in DFS during execution, including when
        // the other input is streamed. It must release the same admission owners.
        let mut missing_input = copy_request(&fixture.request);
        missing_input.compaction_tp = l1_plus_compaction_for_test(vec![9003], vec![9002], 1);
        fixture.finish(
            fixture.send(&missing_input),
            StatusCode::INTERNAL_SERVER_ERROR,
        );
        fixture.assert_drained();
        fixture.assert_success();
    }
}
