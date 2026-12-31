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

use cloud_worker::{CloudWorker, WorkerType};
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
        Self::with_limits(2, 1, Duration::from_millis(500))
    }

    fn with_limits(global_capacity: usize, queue_size: usize, timeout: Duration) -> Self {
        Self::with_config(global_capacity, queue_size, timeout, |_| {})
    }

    fn with_config(
        global_capacity: usize,
        queue_size: usize,
        timeout: Duration,
        configure: impl FnOnce(&mut cloud_worker::Config),
    ) -> Self {
        test_util::init_log_for_test();
        let (temp, oss, dfs_config) = prepare_dfs("txn-chunk-admission");
        let pd = PdWrapper::new_test(1, &SecurityConfig::default(), None);
        let mut cluster = ServerClusterBuilder::new(alloc_node_id_vec(1), |_, conf| {
            conf.dfs = dfs_config.clone();
        })
        .pd(pd)
        .build();
        cluster.wait_region_replicated(&[], 1);
        cluster.new_client().split_keyspaces([1, 2, 3]);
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
        let two_permits = 2.5 / SysQuota::cpu_cores_quota();
        config.txn_chunk_limiter.global_concurrency_factor =
            (global_capacity as f64 + 0.5) / SysQuota::cpu_cores_quota();
        config.txn_chunk_limiter.keyspace_concurrency_factor = two_permits;
        config.txn_chunk_limiter.max_queue_size = queue_size;
        config.txn_chunk_limiter.wait_timeout = ReadableDuration(timeout);
        config.coprocessor_limiter.global_concurrency_factor = two_permits;
        config.coprocessor_limiter.keyspace_concurrency_factor = two_permits;
        config.compaction_limiter.global_concurrency_factor = two_permits;
        config.write_sst_limiter.global_concurrency_factor = two_permits;
        configure(&mut config);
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
        self.connect_with_length(method, query, 4)
    }

    fn connect_with_length(&self, method: &str, query: &str, len: usize) -> TcpStream {
        self.runtime.block_on(async {
            let mut stream = TcpStream::connect(&self.addr).await.unwrap();
            let headers = format!("{method} /txn_chunk?{query} HTTP/1.1\r\nHost: {}\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n", self.addr);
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
        self.post_keyspace(1, valid)
    }

    fn post_keyspace(&self, keyspace_id: u32, valid: bool) -> TcpStream {
        let mut stream = self.connect("POST", &format!("keyspace_id={keyspace_id}"));
        // CRC32 of an empty payload is zero; a nonzero CRC exercises error cleanup.
        self.runtime
            .block_on(stream.write_all(&[u8::from(!valid), 0, 0, 0]))
            .unwrap();
        stream
    }

    fn post_data(&self, data: &[u8], api_version: u32, chunked: bool) -> TcpStream {
        self.runtime.block_on(async {
            let mut stream = TcpStream::connect(&self.addr).await.unwrap();
            let framing = if chunked { "Transfer-Encoding: chunked".to_owned() } else { format!("Content-Length: {}", data.len()) };
            stream.write_all(format!("POST /txn_chunk?keyspace_id=1&api_version={api_version} HTTP/1.1\r\nHost: {}\r\n{framing}\r\nConnection: close\r\n\r\n", self.addr).as_bytes()).await.unwrap();
            if chunked {
                for byte in data {
                    stream.write_all(&[b'1', b'\r', b'\n', *byte, b'\r', b'\n']).await.unwrap();
                }
                stream.write_all(b"0\r\n\r\n").await.unwrap();
            } else {
                stream.write_all(data).await.unwrap();
            }
            stream
        })
    }

    fn complete_upload(&self, mut stream: TcpStream) {
        self.runtime.block_on(stream.write_all(&[0; 4])).unwrap();
        self.response(stream, StatusCode::OK);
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

fn reserved() -> f64 {
    metric(
        "tikv_worker_upload_reserved_bytes",
        &[("endpoint", "txn_chunk")],
    )
}

#[test]
fn test_txn_chunk_buffered_http_uploads_and_declared_length_admission() {
    use bytes::BufMut;

    let fixture = Fixture::new();
    let reads = Arc::new(AtomicUsize::new(0));
    let count = reads.clone();
    let _guard =
        FailpointGuard::new().cfg_callback("worker_txn_chunk_before_body_read", move || {
            count.fetch_add(1, Ordering::SeqCst);
        });
    // Hold the spare slot so the GET can succeed only after the POST releases
    // its permit.
    let spare_permit = fixture
        .runtime
        .block_on(
            fixture
                .worker
                .as_ref()
                .unwrap()
                .acquire_worker_permit(WorkerType::TxnChunk, 1),
        )
        .unwrap();
    // A huge declared length consumes admission but no payload memory until
    // bytes arrive. Disconnecting the incomplete HTTP body recovers its permit.
    let absent = fixture.connect_with_length("POST", "keyspace_id=1", 1_000_000_000);
    fixture.wait_for(|| reads.load(Ordering::SeqCst) == 1);
    assert_eq!(reserved(), 0.0);
    drop(absent);
    fixture.response(fixture.connect("GET", "keyspace_id=1"), StatusCode::OK);
    drop(spare_permit);

    for version in [1, 2] {
        let mut data = Vec::new();
        for i in 0..20 {
            let key = format!("key{i:04}");
            data.put_u16_le(key.len() as u16);
            data.extend_from_slice(key.as_bytes());
            data.push(kvengine::table::OP_PUT);
            if version == 2 {
                data.push((i % 3) as u8);
            }
            data.put_u32_le(100);
            data.extend_from_slice(&[42; 100]);
        }
        data.put_u32_le(kvengine::table::ChecksumType::Crc32.checksum(&data));
        for chunked in [false, true] {
            fixture.response(fixture.post_data(&data, version, chunked), StatusCode::OK);
            fixture.wait_for(|| reserved() == 0.0);
            let mut mismatch = data.clone();
            *mismatch.last_mut().unwrap() ^= 1;
            fixture.response(
                fixture.post_data(&mismatch, version, chunked),
                StatusCode::BAD_REQUEST,
            );
            fixture.wait_for(|| reserved() == 0.0);
        }
    }
}

#[test]
fn test_txn_chunk_disconnect_during_reception_retains_partial_work_until_stopped() {
    use bytes::BufMut;

    let fixture = Fixture::new();
    // WorkerLimiter has a minimum of two slots; hold one to leave exactly one
    // for the incomplete upload.
    let _other_permit = fixture
        .runtime
        .block_on(
            fixture
                .worker
                .as_ref()
                .unwrap()
                .acquire_worker_permit(WorkerType::TxnChunk, 1),
        )
        .unwrap();
    let (arrival, mut arrived) = tokio::sync::mpsc::unbounded_channel();
    let uploads = Arc::new(AtomicUsize::new(0));
    let upload_count = uploads.clone();
    let receive_guard =
        FailpointGuard::new().cfg_callback("worker_txn_chunk_after_body_fragment", move || {
            let (release, wait) = tokio::sync::oneshot::channel();
            arrival.send(release).unwrap();
            tokio::task::block_in_place(|| {
                let _ = wait.blocking_recv();
            });
        });
    let _upload_guard =
        FailpointGuard::new().cfg_callback("worker_txn_chunk_before_upload", move || {
            upload_count.fetch_add(1, Ordering::SeqCst);
        });
    let mut data = Vec::new();
    data.put_u16_le(3);
    data.extend_from_slice(b"key");
    data.push(kvengine::table::OP_PUT);
    data.put_u32_le(100);
    data.extend_from_slice(&[42; 100]);
    // Supply a complete entry, but leave the HTTP body open. Reception must
    // retain the bytes without parsing or building them.
    data.extend_from_slice(&[0; 4]);
    let mut stream = fixture.connect_with_length("POST", "keyspace_id=1", data.len() + 100);
    fixture.runtime.block_on(stream.write_all(&data)).unwrap();
    let release = fixture.runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), arrived.recv())
            .await
            .unwrap()
            .unwrap()
    });
    let held = reserved();
    assert!(held > 0.0);
    drop(stream);
    // Hyper may not observe the disconnect until the worker polls the remaining
    // body. In either case the receive buffer must retain memory and admission.
    assert_eq!(reserved(), held);
    fixture.response(
        fixture.connect("GET", "keyspace_id=1"),
        StatusCode::SERVICE_UNAVAILABLE,
    );
    // Disable the blocking callback before checking recovery with a new upload.
    drop(receive_guard);
    release.send(()).unwrap();
    fixture.wait_for(|| reserved() == 0.0);
    assert_eq!(uploads.load(Ordering::SeqCst), 0);
    fixture.response(fixture.post(true), StatusCode::OK);
}

#[test]
fn test_txn_chunk_recovers_after_permit_rejection() {
    let fixture = Fixture::new();
    let name = fixture.worker.as_ref().unwrap().permit_failpoint();
    {
        fail::cfg(name, "return").unwrap();
        tikv_util::defer!(fail::remove(name));
        let response = fixture.response(fixture.post(true), StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.ends_with("queue_full"), "{}", response);
        assert_eq!(reserved(), 0.0);
    }
    fixture.response(fixture.post(true), StatusCode::OK);
}

#[test]
fn test_txn_chunk_real_chunked_upload_and_memory_rejection_metrics() {
    use bytes::BufMut;

    let fixture = Fixture::with_config(2, 1, Duration::from_millis(500), |config| {
        config.memory_upper_threshold = tikv_util::config::ReadableSize(4000).into();
    });
    // Empty chunks fit, with or without a declared length, in both API versions.
    for api_version in [1, 2] {
        for chunked in [false, true] {
            fixture.response(
                fixture.post_data(&[0; 4], api_version, chunked),
                StatusCode::OK,
            );
            fixture.wait_for(|| reserved() == 0.0);
        }
    }
    // Declared lengths do not reserve the whole request. Reception, not the
    // header, causes a memory rejection when actual bytes exceed the budget.
    let before_receive = rejected("memory_receive");
    let mut large = vec![];
    large.put_u16_le(8);
    large.extend_from_slice(b"key00001");
    large.push(kvengine::table::OP_PUT);
    large.put_u32_le(5000);
    large.extend_from_slice(&[42; 5000]);
    large.put_u32_le(kvengine::table::ChecksumType::Crc32.checksum(&large));
    fixture.response(
        fixture.post_data(&large, 1, false),
        StatusCode::SERVICE_UNAVAILABLE,
    );
    assert_eq!(rejected("memory_receive"), before_receive + 1.0);
    fixture.wait_for(|| reserved() == 0.0);
    // The whole body fits reception, but its builder/finalization estimate does
    // not.
    let before = rejected("memory_build");
    let mut data = vec![];
    data.put_u16_le(8);
    data.extend_from_slice(b"key00001");
    data.push(kvengine::table::OP_PUT);
    data.put_u32_le(2000);
    data.extend_from_slice(&[42; 2000]);
    data.put_u32_le(kvengine::table::ChecksumType::Crc32.checksum(&data));
    let response = fixture.response(
        fixture.post_data(&data, 1, true),
        StatusCode::SERVICE_UNAVAILABLE,
    );
    assert!(response.ends_with("memory_build"), "{}", response);
    assert_eq!(rejected("memory_build"), before + 1.0);
    fixture.wait_for(|| reserved() == 0.0);
    fixture.response(fixture.post(true), StatusCode::OK);
}

#[test]
fn test_txn_chunk_dfs_retains_admission_until_write_finishes() {
    let fixture = Fixture::with_config(2, 1, Duration::from_millis(500), |config| {
        config.dfs.conn_options.max_retry_count = 0;
        // Leave room for the test to observe and release both gated PUTs.
        config.dfs.conn_options.dispatch_timeout = ReadableDuration(Duration::from_secs(60));
    });
    let mut arrived = fixture.oss.gate_put_responses(".txn");
    let mut wait_for_put = || {
        fixture.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), arrived.recv())
                .await
                .expect("DFS PUT must reach the response gate")
                .unwrap()
        })
    };
    // Admit the first upload before starting the second: the admission queue
    // itself holds only one waiter, even when both permits are available.
    let first = fixture.post(true);
    let release_first = wait_for_put();
    let second = fixture.post(true);
    let release_second = wait_for_put();
    drop(arrived);

    // The PUTs still own their charge and permits after both clients disconnect.
    let held = reserved();
    assert!(held > 0.0);
    drop((first, second));
    let response = fixture.response(
        fixture.connect("GET", "keyspace_id=1"),
        StatusCode::SERVICE_UNAVAILABLE,
    );
    assert!(response.ends_with("wait_timeout"), "{}", response);
    assert_eq!(reserved(), held);
    for release in [release_first, release_second] {
        release.send(()).unwrap();
    }
    fixture.wait_for(|| reserved() == 0.0);

    // An actual DFS error releases the charge, rather than leaking the budget.
    fixture.oss.set_put_failure(".txn", true);
    fixture.response(fixture.post(true), StatusCode::INTERNAL_SERVER_ERROR);
    fixture.wait_for(|| reserved() == 0.0);
    fixture.oss.set_put_failure(".txn", false);
    fixture.response(fixture.post(true), StatusCode::OK);
    fixture.wait_for(|| reserved() == 0.0);
}

#[test]
fn test_txn_chunk_keyspace_saturation_leaves_global_capacity_for_other_keyspaces() {
    let fixture = Fixture::with_limits(4, 8, Duration::from_secs(10));
    let reads = Arc::new(AtomicUsize::new(0));
    let reads_cb = reads.clone();
    let _guard =
        FailpointGuard::new().cfg_callback("worker_txn_chunk_before_body_read", move || {
            reads_cb.fetch_add(1, Ordering::SeqCst);
        });

    // Keyspace 1 is full, but two global slots remain available.
    let first = fixture.connect("POST", "keyspace_id=1");
    fixture.wait_for(|| reads.load(Ordering::SeqCst) == 1);
    let second = fixture.connect("POST", "keyspace_id=1");
    fixture.wait_for(|| reads.load(Ordering::SeqCst) == 2);
    let waiter = fixture.connect("POST", "keyspace_id=1");
    fixture.wait_for(|| waiting() == 1.0);

    // A different real keyspace completes while keyspace 1 is still queued.
    fixture.response(fixture.post_keyspace(2, true), StatusCode::OK);
    assert_eq!(reads.load(Ordering::SeqCst), 3);
    assert_eq!(waiting(), 1.0);

    // Releasing a keyspace slot admits its waiter and leaves all work drainable.
    fixture.complete_upload(first);
    fixture.wait_for(|| reads.load(Ordering::SeqCst) == 4);
    fixture.complete_upload(second);
    fixture.complete_upload(waiter);
    assert_eq!(waiting(), 0.0);
}

#[test]
fn test_txn_chunk_global_wait_timeout_releases_partial_keyspace_permits() {
    let fixture = Fixture::with_limits(4, 8, Duration::from_secs(2));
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

    // Fill global admission across keyspaces without consuming keyspace 3 slots.
    let mut holders = Vec::new();
    for keyspace_id in [1, 1, 2, 2] {
        holders.push(fixture.connect("POST", &format!("keyspace_id={keyspace_id}")));
        fixture.wait_for(|| reads.load(Ordering::SeqCst) == holders.len());
    }
    let timeout_before = rejected("wait_timeout");
    let first_waiter = fixture.connect("POST", "keyspace_id=3");
    fixture.wait_for(|| waiting() == 1.0);
    let second_waiter = fixture.connect("POST", "keyspace_id=3");
    fixture.wait_for(|| waiting() == 2.0);

    // Both requests can own keyspace permits, but neither can start its body.
    for waiter in [first_waiter, second_waiter] {
        let response = fixture.response(waiter, StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.contains("wait_timeout"));
    }
    assert_eq!(rejected("wait_timeout"), timeout_before + 2.0);
    assert_eq!(waiting(), 0.0);
    assert_eq!(reads.load(Ordering::SeqCst), 4);
    assert_eq!(metadata.load(Ordering::SeqCst), 4);
    for holder in holders {
        fixture.complete_upload(holder);
    }

    // Regain both keyspace 3 slots and every global slot, not just one permit.
    let mut recovered = Vec::new();
    for keyspace_id in [3, 3, 1, 1] {
        recovered.push(fixture.connect("POST", &format!("keyspace_id={keyspace_id}")));
        fixture.wait_for(|| reads.load(Ordering::SeqCst) == 4 + recovered.len());
    }
    assert_eq!(waiting(), 0.0);
    for holder in recovered {
        fixture.complete_upload(holder);
    }
}

#[test]
fn test_txn_chunk_admission_is_independent_of_other_worker_pools() {
    let fixture = Fixture::new();
    let worker = fixture.worker.as_ref().unwrap();
    let other_pools = [
        WorkerType::Coprocessor,
        WorkerType::Compaction,
        WorkerType::WriteSst,
    ];
    let acquire = |worker_type| {
        fixture.runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(1),
                worker.acquire_worker_permit(worker_type, 1),
            )
            .await
            .expect("independent pool must retain its capacity")
            .unwrap()
        })
    };

    // Hold all admission in unrelated live pools, not separately built limiters.
    let mut permits = Vec::new();
    for pool in other_pools {
        permits.push(acquire(pool));
        permits.push(acquire(pool));
        let excess = worker.acquire_worker_permit(pool, 1);
        tokio::pin!(excess);
        fixture.runtime.block_on(async {
            assert!(futures::poll!(&mut excess).is_pending());
        });
    }
    fixture.response(fixture.post(true), StatusCode::OK);
    permits.clear();

    // Txn saturation must leave all unrelated admission available in return.
    let reads = Arc::new(AtomicUsize::new(0));
    let reads_cb = reads.clone();
    let _guard =
        FailpointGuard::new().cfg_callback("worker_txn_chunk_before_body_read", move || {
            reads_cb.fetch_add(1, Ordering::SeqCst);
        });
    let first = fixture.connect("POST", "keyspace_id=1");
    fixture.wait_for(|| reads.load(Ordering::SeqCst) == 1);
    let second = fixture.connect("POST", "keyspace_id=1");
    fixture.wait_for(|| reads.load(Ordering::SeqCst) == 2);
    for pool in other_pools {
        permits.push(acquire(pool));
        permits.push(acquire(pool));
    }
    fixture.complete_upload(first);
    fixture.complete_upload(second);
    drop(permits);
    fixture.response(fixture.post(true), StatusCode::OK);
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
    assert_eq!(metadata.load(Ordering::SeqCst), 2);

    // Body errors release admission. GET does metadata work without reading its
    // declared but absent body, and its legacy JSON response is unchanged.
    drop((first, second));
    let response = fixture.response(fixture.connect("GET", "keyspace_id=1"), StatusCode::OK);
    assert!(response.contains("{\"available\":true}"));
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    assert_eq!(metadata.load(Ordering::SeqCst), 3);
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
        let held = reserved();
        // Metadata now precedes all body polling and payload reservation.
        if stage == "worker_txn_chunk_before_keyspace_info" {
            assert_eq!(held, 0.0);
        } else {
            assert!(held > 0.0);
        }
        drop((first, second));
        fixture.wait_for(|| disconnected.load(Ordering::SeqCst) == 2);
        assert_eq!(reserved(), held);
        // Both HTTP waiters are gone, but neither worker's admission is free.
        fixture.response(
            fixture.connect("GET", "keyspace_id=1"),
            StatusCode::SERVICE_UNAVAILABLE,
        );
        assert_eq!(waiting(), 0.0);
        drop(guard);
        release_first.send(()).unwrap();
        release_second.send(()).unwrap();
        fixture.wait_for(|| reserved() == 0.0);
        fixture.response(fixture.connect("GET", "keyspace_id=1"), StatusCode::OK);
        // Completion and construction errors both leave capacity usable again.
        fixture.response(fixture.post(false), StatusCode::BAD_REQUEST);
        fixture.response(fixture.post(true), StatusCode::OK);
    }
}
