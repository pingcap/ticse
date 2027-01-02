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

use std::{sync::Mutex, thread::sleep, time::Duration};

use api_version::ApiV2;
use kvengine::WRITE_CF;
use kvproto::coprocessor::KeyRange;
use pd_client::PdClient;
use protobuf::Message;
use security::SecurityConfig;
use test_cloud_server::{
    ServerClusterBuilder, TikvWorkerOptions, alloc_node_id, alloc_node_id_vec,
    copr::{build_dag, build_row_key, build_row_val, build_schema},
    must_wait,
    oss::prepare_dfs,
    tikv_worker_cop_url,
    util::request_major_compaction,
};
use test_pd_client::PdWrapper;
use tidb_query_datatype::{codec::table::encode_row_key, expr::EvalContext};
use tikv::coprocessor::{
    REQ_TYPE_ANALYZE, REQ_TYPE_CHECKSUM, REQ_TYPE_DAG,
    remote_dispatcher::{COP_BUSY_HEADER, COP_BUSY_PERMITS},
};
use tikv_util::{config::ReadableSize, deadline::is_deadline_exceeded_busy_error};

use crate::cases::FailpointGuard;

const KEYSPACE_ID: u32 = 1;
const TABLE_ID: i64 = 101;

// Runs one DAG coprocessor request through the full remote path: tikv-server
// offloads it to a tikv worker (IA on by default), whose prefetch step hits
// the active `prefetch_ia_remote_segments_err` failpoint.
fn remote_cop_request_with_prefetch_failure(fairness: bool) -> kvproto::coprocessor::Response {
    let (_temp_dir, _oss, dfs_config) = prepare_dfs("test");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let node_id = alloc_node_id();
    let worker_ids = alloc_node_id_vec(1);
    let cop_worker_url = tikv_worker_cop_url(worker_ids[0]);
    let mut cluster = ServerClusterBuilder::new(vec![node_id], |_, conf| {
        conf.dfs = dfs_config.clone();
        // Flush quickly so the requested range has SST blocks and passes the
        // remote-offload blocks_size threshold below.
        conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(1);
        conf.kvengine.remote_coprocessor_addr = cop_worker_url.clone();
        conf.kvengine.remote_coprocessor_min_blocks_size = 1;
        // Keep requests on the offload path regardless of local CPU.
        conf.kvengine.remote_coprocessor_load_aware = false;
    })
    .pd(pd_wrapper)
    .build();
    let mut options = TikvWorkerOptions::default();
    options.coprocessor_fairness.enabled = fairness;
    cluster.start_tikv_workers(worker_ids, options);
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    let schema = build_schema(&format!(
        "create table t{} (c1 int, c2 varchar, c3 int, c4 varchar, pk(c1))",
        TABLE_ID
    ));
    let eval_ctx = Mutex::new(EvalContext::default());
    client.put_kv(
        0..500,
        |i| build_row_key(KEYSPACE_ID, &schema, &mut eval_ctx.lock().unwrap(), i),
        |i| build_row_val(&schema, &mut eval_ctx.lock().unwrap(), i),
    );
    let kvengine = cluster.get_kvengine(node_id);
    // Wait for the first flush so there is L0 data to compact.
    must_wait(
        || {
            kvengine
                .get_all_shard_stats()
                .iter()
                .any(|stats| stats.keyspace == KEYSPACE_ID && stats.l0_table_count > 0)
        },
        30,
        || "no flushed l0 table for the keyspace".to_string(),
    );
    let dfs = cluster.get_dfs().unwrap();
    let pd_client = cluster.get_pd_client();
    // Compact to L1+ so the worker snapshot is async and the prefetch failpoint
    // fires (the remote-offload gate counts L1+ blocks only, skipping L0). The
    // manual major compaction is fire-once and compacts only SSTs, so it can
    // miss committed WRITE_CF rows still in the memtable when it runs; re-issue
    // it every 500ms until that data flushes to L0 and reaches a WRITE_CF L1+.
    let l1_present = || {
        kvengine.get_all_shard_stats().iter().any(|stats| {
            stats.keyspace == KEYSPACE_ID
                && stats.cfs[WRITE_CF].levels.iter().any(|l| l.num_tables > 0)
        })
    };
    for _ in 0..20 {
        request_major_compaction(dfs.get_runtime(), pd_client.as_ref(), KEYSPACE_ID);
        sleep(Duration::from_millis(500));
        if l1_present() {
            break;
        }
    }
    assert!(
        l1_present(),
        "no WRITE_CF L1+ table after repeated major compaction"
    );

    let dag = build_dag(
        &format!("select c1, c2, c3, c4 from t{}", TABLE_ID),
        &schema,
    );
    let mut req = kvproto::coprocessor::Request::new();
    req.set_tp(REQ_TYPE_DAG);
    req.set_start_ts(client.get_ts().into_inner());
    req.set_data(dag.write_to_bytes().unwrap());
    let mut start_key = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
    let mut end_key = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
    start_key.extend_from_slice(&encode_row_key(TABLE_ID, 0));
    end_key.extend_from_slice(&encode_row_key(TABLE_ID, i64::MAX));
    let mut key_range = KeyRange::new();
    key_range.set_start(start_key);
    key_range.set_end(end_key);
    req.set_ranges(vec![key_range].into());
    let resp = client.simple_cop_request(req);
    cluster.stop();
    resp
}

// A prefetch timeout on the worker must reach the client as a retryable
// server_is_busy region error, not a non-retryable other_error (issue #5608).
#[test]
fn test_remote_cop_prefetch_timeout_returns_server_is_busy() {
    let _guard = FailpointGuard::new().cfg("prefetch_ia_remote_segments_err", "return(deadline)");
    let resp = remote_cop_request_with_prefetch_failure(false);
    assert!(
        resp.get_region_error().has_server_is_busy(),
        "expected server_is_busy region error, got {:?}",
        resp
    );
    assert!(resp.get_other_error().is_empty(), "{:?}", resp);
}

// A non-timeout prefetch failure stays non-retryable, but the other_error
// must carry the real cause instead of a fixed string.
#[test]
fn test_remote_cop_prefetch_failure_returns_error_detail() {
    let _guard = FailpointGuard::new().cfg("prefetch_ia_remote_segments_err", "return(other)");
    let resp = remote_cop_request_with_prefetch_failure(false);
    assert!(!resp.has_region_error(), "{:?}", resp);
    assert!(
        resp.get_other_error()
            .contains("injected prefetch segments failure"),
        "expected the injected error detail, got {:?}",
        resp
    );
}

#[test]
fn test_remote_cop_fairness_prefetch_timeout_returns_server_is_busy() {
    let _guard = FailpointGuard::new().cfg("prefetch_ia_remote_segments_err", "return(deadline)");
    let response = remote_cop_request_with_prefetch_failure(true);
    assert!(
        response.get_region_error().has_server_is_busy(),
        "{:?}",
        response
    );
}

#[test]
fn test_http_worker_fairness_saturation_and_queued_expiry() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    };

    use http::{
        StatusCode,
        header::{ACCEPT, CONTENT_TYPE},
    };
    use kvproto::kvrpcpb::ApiVersion;
    use tikv::coprocessor::remote_dispatcher::encode_remote_cop_request;
    use tikv_util::http::CONTENT_TYPE_PROTOBUF;

    let (_temp_dir, _oss, dfs_config) = prepare_dfs("worker-fair-queue");
    let pd = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let mut cluster = ServerClusterBuilder::new(vec![alloc_node_id()], |_, conf| {
        conf.dfs = dfs_config.clone();
    })
    .pd(pd)
    .build();
    let mut options = TikvWorkerOptions {
        threads_cnt: 1,
        ..Default::default()
    };
    options.coprocessor_fairness.enabled = true;
    options.coprocessor_fairness.max_tasks_per_keyspace = 2;
    cluster.start_tikv_workers(alloc_node_id_vec(1), options);
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);
    let schema = build_schema(&format!(
        "create table t{} (c1 int, c2 varchar, c3 int, c4 varchar, pk(c1))",
        TABLE_ID
    ));
    let eval = Mutex::new(EvalContext::default());
    client.put_kv(
        0..20,
        |i| build_row_key(KEYSPACE_ID, &schema, &mut eval.lock().unwrap(), i),
        |i| build_row_val(&schema, &mut eval.lock().unwrap(), i),
    );
    let mut start = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
    let mut end = start.clone();
    start.extend_from_slice(&encode_row_key(TABLE_ID, 0));
    end.extend_from_slice(&encode_row_key(TABLE_ID, 20));
    let mut range = KeyRange::new();
    range.set_start(start);
    range.set_end(end);
    let ts = client.get_ts().into_inner();
    let (mem, snap, context) = client
        .get_memtable_snapshot(None, ts, vec![range.clone()])
        .unwrap();
    let mut request = kvproto::coprocessor::Request::new();
    request.set_context(context);
    request.mut_context().set_keyspace_id(KEYSPACE_ID);
    request.mut_context().set_api_version(ApiVersion::V2);
    request.set_tp(REQ_TYPE_DAG);
    request.set_start_ts(ts);
    request.set_ranges(vec![range].into());
    request.set_data(
        build_dag(
            &format!("select c1, c2, c3, c4 from t{}", TABLE_ID),
            &schema,
        )
        .write_to_bytes()
        .unwrap(),
    );
    let url = format!("http://{}/coprocessor", cluster.tikv_worker_endpoints()[0]);
    let send_request = |tp, timeout_ms| {
        let mut request = request.clone();
        request.set_tp(tp);
        request
            .mut_context()
            .set_max_execution_duration_ms(timeout_ms);
        let body = encode_remote_cop_request(&request.write_to_bytes().unwrap(), &mem, &snap);
        let url = url.clone();
        async move {
            let response = hyper::Client::new()
                .request(
                    http::Request::post(url)
                        .header(ACCEPT, CONTENT_TYPE_PROTOBUF)
                        .body(hyper::Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            let (parts, body) = response.into_parts();
            (parts, hyper::body::to_bytes(body).await.unwrap())
        }
    };
    let send = |timeout_ms| send_request(REQ_TYPE_DAG, timeout_ms);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let polls = Arc::new(AtomicUsize::new(0));
    let observed_polls = polls.clone();
    let _guard = FailpointGuard::new().cfg_callback("worker_cop_before_execute", move || {
        assert!(
            std::thread::current()
                .name()
                .unwrap()
                .starts_with("cop-worker")
        );
        assert_ne!(
            tracker::get_tls_tracker_token(),
            tracker::INVALID_TRACKER_TOKEN
        );
        tokio::runtime::Handle::current();
        if observed_polls.fetch_add(1, Ordering::SeqCst) == 0 {
            started_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30))
                .unwrap();
        }
    });
    let first = runtime.spawn(send(30_000));
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let queued = runtime.spawn(send(100));
    let running = || {
        prometheus::gather()
            .iter()
            .filter(|family| family.get_name() == "tikv_unified_read_pool_running_tasks")
            .flat_map(|family| family.get_metric())
            .filter(|metric| {
                metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == "name" && label.get_value() == "cop-worker")
            })
            .map(|metric| metric.get_gauge().get_value() as usize)
            .sum::<usize>()
    };
    must_wait(
        || running() == 2,
        5,
        || format!("expected two fair tasks, got {}", running()),
    );
    let request_types = [REQ_TYPE_DAG, REQ_TYPE_ANALYZE, REQ_TYPE_CHECKSUM];
    // An expired request skips permit acquisition even when permits are ready.
    {
        let _expired = FailpointGuard::new()
            .cfg("deadline_check_fail", "return")
            .cfg("worker_cop_after_permit", "panic");
        for tp in request_types {
            let (parts, _) = runtime.block_on(send_request(tp, 30_000));
            assert_eq!(parts.status, StatusCode::INTERNAL_SERVER_ERROR);
            assert!(!parts.headers.contains_key(COP_BUSY_HEADER));
        }
    }
    // Expiry during pool submission takes precedence over a capacity retry.
    {
        let _guard = FailpointGuard::new().cfg("worker_cop_pool_full", "sleep(150)");
        let queue_full = remote_cop_failures("queue_full");
        for tp in request_types {
            let timeouts = remote_cop_failures("process_timeout");
            let (parts, body) = runtime.block_on(send_request(tp, 100));
            assert_eq!(parts.status, StatusCode::INTERNAL_SERVER_ERROR);
            assert!(!parts.headers.contains_key(COP_BUSY_HEADER));
            let mut response = kvproto::coprocessor::Response::default();
            response.merge_from_bytes(&body).unwrap();
            assert!(is_deadline_exceeded_busy_error(response.get_region_error()));
            assert_eq!(remote_cop_failures("process_timeout"), timeouts + 1.0);
        }
        assert_eq!(remote_cop_failures("queue_full"), queue_full);
    }
    // A full keyspace reports saturation for every unary request type.
    for tp in request_types {
        let (parts, body) = runtime.block_on(send_request(tp, 30_000));
        assert_eq!(
            parts.status,
            StatusCode::SERVICE_UNAVAILABLE,
            "{}",
            String::from_utf8_lossy(&body)
        );
        assert_eq!(parts.headers[COP_BUSY_HEADER], COP_BUSY_PERMITS);
    }
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    sleep(Duration::from_millis(150));
    release_tx.send(()).unwrap();
    assert_eq!(runtime.block_on(first).unwrap().0.status, StatusCode::OK);
    let (parts, body) = runtime.block_on(queued).unwrap();
    assert_eq!(parts.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(parts.headers[CONTENT_TYPE], CONTENT_TYPE_PROTOBUF);
    let mut response = kvproto::coprocessor::Response::default();
    response.merge_from_bytes(&body).unwrap();
    assert!(
        response.get_region_error().has_server_is_busy(),
        "{:?}",
        response
    );
    assert_eq!(
        polls.load(Ordering::SeqCst),
        1,
        "expired request must not execute"
    );
    must_wait(
        || running() == 0,
        5,
        || format!("fair tasks did not drain: {}", running()),
    );
    assert_eq!(runtime.block_on(send(30_000)).0.status, StatusCode::OK);

    // Disconnect a real HTTP client while execution is inside a poll. The
    // handler is cancelled first, but the snapshot stays accounted until the
    // poll returns and the fair task can observe cancellation.
    drop(_guard);
    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let resume_rx = Mutex::new(Some(resume_rx));
    let _disconnect_guard =
        FailpointGuard::new().cfg_callback("worker_cop_before_execute", move || {
            let receiver = resume_rx.lock().unwrap().take();
            if let Some(receiver) = receiver {
                entered_tx.send(()).unwrap();
                receiver.recv_timeout(Duration::from_secs(30)).unwrap();
            }
        });
    let gauge = |name: &str| {
        prometheus::gather()
            .iter()
            .filter(|family| family.get_name() == name)
            .flat_map(|family| family.get_metric())
            .map(|metric| metric.get_gauge().get_value())
            .sum::<f64>()
    };
    let mut disconnect_request = request.clone();
    disconnect_request
        .mut_context()
        .set_max_execution_duration_ms(30_000);
    let body =
        encode_remote_cop_request(&disconnect_request.write_to_bytes().unwrap(), &mem, &snap);
    let stream = runtime.block_on(async {
        use tokio::io::AsyncWriteExt;
        let address = &cluster.tikv_worker_endpoints()[0];
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let headers = format!(
            "POST /coprocessor HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\n\r\n",
            address,
            body.len()
        );
        stream.write_all(headers.as_bytes()).await.unwrap();
        stream.write_all(&body).await.unwrap();
        stream
    });
    entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let memory_held = gauge("tikv_worker_memory_limiter_current_used");
    assert!(memory_held > 0.0);
    let cancelled = remote_cop_failures("cancelled");
    drop(stream);
    must_wait(
        || remote_cop_failures("cancelled") == cancelled + 1.0,
        5,
        || "HTTP disconnect did not cancel the handler".to_string(),
    );
    assert_eq!(
        gauge("tikv_worker_remote_cop_processing_requests_counter"),
        1.0
    );
    assert_eq!(running(), 1);
    assert_eq!(
        gauge("tikv_worker_memory_limiter_current_used"),
        memory_held
    );
    resume_tx.send(()).unwrap();
    must_wait(
        || running() == 0,
        5,
        || "cancelled fair task did not drain".to_string(),
    );
    assert_eq!(gauge("tikv_worker_memory_limiter_current_used"), 0.0);
    assert_eq!(
        gauge("tikv_worker_remote_cop_processing_requests_counter"),
        0.0
    );
    assert_eq!(remote_cop_failures("cancelled"), cancelled + 1.0);
    assert_eq!(runtime.block_on(send(30_000)).0.status, StatusCode::OK);
    cluster.stop();
}

// Hold an external operation without tying its release to an assertion's
// success. Unwinding a failed test must still let worker shutdown drain.
struct OperationGate(std::sync::Arc<(Mutex<bool>, std::sync::Condvar)>);

impl OperationGate {
    fn new() -> Self {
        Self(std::sync::Arc::new((
            Mutex::new(false),
            std::sync::Condvar::new(),
        )))
    }

    fn release(&self) {
        *self.0.0.lock().unwrap() = true;
        self.0.1.notify_all();
    }

    fn wait(state: &std::sync::Arc<(Mutex<bool>, std::sync::Condvar)>) {
        let (released, _) = state
            .1
            .wait_timeout_while(
                state.0.lock().unwrap(),
                Duration::from_secs(30),
                |released| !*released,
            )
            .unwrap();
        assert!(*released, "operation was not released");
    }
}

impl Drop for OperationGate {
    fn drop(&mut self) {
        self.release();
    }
}

#[derive(Clone, Copy, PartialEq)]
enum WorkerSnapshot {
    Memtable,
    Sst,
    Ia,
    IaBlob,
    IaEncrypted,
    IaMemory,
}

impl WorkerSnapshot {
    fn uses_ia(self) -> bool {
        matches!(
            self,
            Self::Ia | Self::IaBlob | Self::IaEncrypted | Self::IaMemory
        )
    }
}

struct WorkerHttpFixture {
    cluster: test_cloud_server::ServerCluster,
    runtime: tokio::runtime::Runtime,
    requests: Vec<(kvproto::coprocessor::Request, Vec<u8>, Vec<u8>)>,
    _oss: test_cloud_server::oss::ObjectStorageService,
    _temp: tempfile::TempDir,
}

impl WorkerHttpFixture {
    fn new(fairness: bool, storage: WorkerSnapshot, global_concurrency: usize) -> Self {
        Self::with_execution(
            fairness,
            storage,
            global_concurrency,
            4,
            tikv::coprocessor::REQ_TYPE_ANALYZE,
        )
    }

    fn with_execution(
        fairness: bool,
        storage: WorkerSnapshot,
        global_concurrency: usize,
        threads: usize,
        ia_request_type: i64,
    ) -> Self {
        let (temp, oss, dfs_config) = prepare_dfs("worker-cancel");
        let node = alloc_node_id();
        let pd = PdWrapper::new_test(1, &SecurityConfig::default(), None);
        let mut cluster = ServerClusterBuilder::new(vec![node], |_, conf| {
            conf.dfs = dfs_config.clone();
            if storage == WorkerSnapshot::IaEncrypted {
                conf.security = super::new_security_config();
            }
            if storage == WorkerSnapshot::IaBlob {
                conf.kvengine.blob_table_build_options.min_blob_size = 1;
                conf.kvengine
                    .blob_table_build_options
                    .target_blob_table_size = 1;
                conf.kvengine.per_keyspace_configs = vec![kvengine::KvEnginePerKeyspaceConfig {
                    keyspace: 1,
                    split_size_factor: 1.0,
                    enable_blob: true,
                }];
            }
            if storage != WorkerSnapshot::Memtable {
                conf.rocksdb.writecf.write_buffer_size = ReadableSize::kb(4);
            }
        })
        .pd(pd)
        .build();
        let cores = tikv_util::sys::SysQuota::cpu_cores_quota();
        let mut options = TikvWorkerOptions {
            // Two response encoders may be paused while other handlers wait
            // for permits. These waits must not depend on a free encoder thread.
            threads_cnt: threads,
            // Keep waiters queued while the test observes cancellation and releases the gate.
            coprocessor_wait_timeout: Some(Duration::from_secs(30)),
            coprocessor_concurrency_factors: Some((global_concurrency as f64 / cores, 2.0 / cores)),
            coprocessor_keyspace_metrics: true,
            ia_segment_size: 4096,
            ..Default::default()
        };
        if storage == WorkerSnapshot::IaMemory {
            options.ia_segment_store = cloud_worker::IaSegmentStore::Memory;
        }
        options.coprocessor_fairness.enabled = fairness;
        options.coprocessor_fairness.max_tasks_per_keyspace = 2;
        if !storage.uses_ia() {
            options.disable_ia();
        }
        cluster.start_tikv_workers(alloc_node_id_vec(1), options);
        let mut client = cluster.new_client();
        let schema = build_schema(&format!(
            "create table t{} (c1 int, c2 varchar, c3 int, c4 varchar, pk(c1))",
            TABLE_ID
        ));
        let eval = Mutex::new(EvalContext::default());
        let rows = if storage == WorkerSnapshot::Memtable {
            20
        } else {
            500
        };
        for keyspace in [1, 2] {
            if keyspace == 1 && storage == WorkerSnapshot::IaEncrypted {
                cluster
                    .get_pd_client()
                    .set_keyspace_encryption(
                        keyspace,
                        cloud_encryption::KeyspaceEncryptionConfig {
                            enabled: true,
                            ..Default::default()
                        },
                    )
                    .unwrap();
            }
            client.split_keyspace(keyspace);
            if keyspace == 1 && storage == WorkerSnapshot::IaEncrypted {
                must_wait(
                    || {
                        cluster
                            .get_kvengine(node)
                            .get_all_shard_stats()
                            .iter()
                            .any(|stats| stats.keyspace == keyspace && stats.encryption)
                    },
                    30,
                    || "encryption must be ready before writing the fixture".to_owned(),
                );
            }
            // Keep the second keyspace in memtables. With IA disabled, a
            // previous request does not cache full snapshot files, so warming
            // it cannot make a later request independent of paused DFS IO.
            let keyspace_rows = if keyspace == 2 && storage != WorkerSnapshot::Memtable {
                1
            } else {
                rows
            };
            client.put_kv(
                0..keyspace_rows,
                |i| build_row_key(keyspace, &schema, &mut eval.lock().unwrap(), i),
                |i| build_row_val(&schema, &mut eval.lock().unwrap(), i),
            );
        }
        let engine = cluster.get_kvengine(node);
        if storage != WorkerSnapshot::Memtable {
            // Initial empty L0 files do not prove the test rows are on disk.
            // Flush all of keyspace 1 so its request must perform cold DFS IO.
            let key = build_row_key(1, &schema, &mut eval.lock().unwrap(), 0);
            let region_id = client.get_region_id(&key);
            cluster.flush_memtable(region_id).unwrap();
            assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(30)));
        }
        if storage.uses_ia() {
            let dfs = cluster.get_dfs().unwrap();
            let pd = cluster.get_pd_client();
            let ready = || {
                engine.get_all_shard_stats().iter().any(|s| {
                    s.keyspace == 1 && s.cfs[WRITE_CF].levels.iter().any(|l| l.num_tables > 0)
                })
            };
            for _ in 0..40 {
                request_major_compaction(dfs.get_runtime(), pd.as_ref(), 1);
                sleep(Duration::from_millis(250));
                if ready() {
                    break;
                }
            }
            assert!(ready(), "IA test requires WRITE_CF L1 files");
        }
        let dag = build_dag(
            &format!("select c1, c2, c3, c4 from t{}", TABLE_ID),
            &schema,
        );
        let mut requests = Vec::new();
        for keyspace in [1, 2] {
            let mut start = ApiV2::get_txn_keyspace_prefix(keyspace);
            let mut end = start.clone();
            start.extend_from_slice(&encode_row_key(TABLE_ID, 0));
            end.extend_from_slice(&encode_row_key(TABLE_ID, rows as i64));
            let mut range = KeyRange::new();
            range.set_start(start);
            range.set_end(end);
            if storage.uses_ia() {
                let shard = engine
                    .get_shard(client.get_region_id(range.get_start()))
                    .unwrap();
                let class: schema::schema::StorageClassSpec =
                    schema::schema::StorageClass::Ia.into();
                shard.set_property(kvengine::STORAGE_CLASS_KEY, &class.marshal());
                if keyspace == 1 && storage == WorkerSnapshot::IaEncrypted {
                    assert!(
                        shard.get_property(kvengine::ENCRYPTION_KEY).is_some(),
                        "fixture must contain encrypted files"
                    );
                }
            }
            let ts = client.get_ts().into_inner();
            let (mem, snap, context) = client
                .get_memtable_snapshot(None, ts, vec![range.clone()])
                .unwrap();
            if keyspace == 1 && storage == WorkerSnapshot::IaBlob {
                let mut changes = kvenginepb::ChangeSet::default();
                changes.merge_from_bytes(&snap).unwrap();
                assert!(
                    !changes.get_snapshot().get_blob_creates().is_empty(),
                    "fixture must contain blob files"
                );
            }
            let mut request = kvproto::coprocessor::Request::new();
            request.set_context(context);
            request.mut_context().set_keyspace_id(keyspace);
            request
                .mut_context()
                .set_api_version(kvproto::kvrpcpb::ApiVersion::V2);
            request.mut_context().set_max_execution_duration_ms(30_000);
            request.set_start_ts(ts);
            request.set_ranges(vec![range].into());
            request.set_tp(REQ_TYPE_DAG);
            request.set_data(dag.write_to_bytes().unwrap());
            if storage.uses_ia() && ia_request_type == tikv::coprocessor::REQ_TYPE_ANALYZE {
                // Analyze skips DAG prefetch, so cold data-segment IO takes
                // place inside the coprocessor execution future.
                let columns = dag
                    .get_executors()
                    .iter()
                    .find(|e| e.has_tbl_scan())
                    .unwrap()
                    .get_tbl_scan()
                    .get_columns()
                    .to_vec();
                let mut column_req = tipb::AnalyzeColumnsReq::default();
                column_req.set_columns_info(columns.into());
                let mut analyze = tipb::AnalyzeReq::default();
                analyze.set_tp(tipb::AnalyzeType::TypeColumn);
                analyze.set_col_req(column_req);
                request.set_tp(tikv::coprocessor::REQ_TYPE_ANALYZE);
                request.set_data(analyze.write_to_bytes().unwrap());
            }
            if storage.uses_ia() && ia_request_type == tikv::coprocessor::REQ_TYPE_CHECKSUM {
                let mut checksum = tipb::ChecksumRequest::default();
                checksum.set_scan_on(tipb::ChecksumScanOn::Table);
                checksum.set_algorithm(tipb::ChecksumAlgorithm::Crc64Xor);
                request.set_tp(tikv::coprocessor::REQ_TYPE_CHECKSUM);
                request.set_data(checksum.write_to_bytes().unwrap());
            }
            requests.push((request, mem, snap));
        }
        Self {
            cluster,
            runtime: tokio::runtime::Runtime::new().unwrap(),
            requests,
            _oss: oss,
            _temp: temp,
        }
    }

    fn body(&self, keyspace: u32) -> Vec<u8> {
        let (request, mem, snap) = &self.requests[(keyspace - 1) as usize];
        tikv::coprocessor::remote_dispatcher::encode_remote_cop_request(
            &request.write_to_bytes().unwrap(),
            mem,
            snap,
        )
    }

    fn worker_config(&self) -> &cloud_worker::Config {
        self.cluster.tikv_worker_configs().values().next().unwrap()
    }

    fn restart_with_memory_limit(&mut self, capacity: u64) -> cloud_worker::CloudWorker {
        let mut config = self.worker_config().clone();
        self.cluster.stop_tikv_workers();
        config.memory_upper_threshold = ReadableSize(capacity).into();
        let mut worker =
            cloud_worker::CloudWorker::new(config, None, 4, self.cluster.get_pure_pd_client());
        worker.start();
        worker
    }

    fn send(&self, keyspace: u32) -> tokio::task::JoinHandle<(http::StatusCode, bytes::Bytes)> {
        self.send_with_accept(keyspace, false)
    }

    fn send_with_accept(
        &self,
        keyspace: u32,
        accept_pb: bool,
    ) -> tokio::task::JoinHandle<(http::StatusCode, bytes::Bytes)> {
        self.send_body(hyper::Body::from(self.body(keyspace)), accept_pb)
    }

    fn send_body(
        &self,
        body: hyper::Body,
        accept_pb: bool,
    ) -> tokio::task::JoinHandle<(http::StatusCode, bytes::Bytes)> {
        self.send_body_with_deadline(body, accept_pb, None)
    }

    fn send_body_with_deadline(
        &self,
        body: hyper::Body,
        accept_pb: bool,
        budget: Option<Duration>,
    ) -> tokio::task::JoinHandle<(http::StatusCode, bytes::Bytes)> {
        let url = format!("http://{}/coprocessor", self.worker_config().addr);
        self.runtime.spawn(async move {
            let mut request = http::Request::post(url);
            if let Some(budget) = budget {
                let expires = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    + budget;
                request = request.header(
                    tikv::coprocessor::remote_dispatcher::COP_DEADLINE_HEADER,
                    expires.as_millis() as u64,
                );
            }
            if accept_pb {
                request =
                    request.header(http::header::ACCEPT, tikv_util::http::CONTENT_TYPE_PROTOBUF);
            }
            let response = hyper::Client::new()
                .request(request.body(body).unwrap())
                .await
                .unwrap();
            let status = response.status();
            (
                status,
                hyper::body::to_bytes(response.into_body()).await.unwrap(),
            )
        })
    }

    fn connect(&self, keyspace: u32) -> tokio::net::TcpStream {
        let body = self.body(keyspace);
        let addr = self.worker_config().addr.clone();
        self.runtime.block_on(async move {
            use tokio::io::AsyncWriteExt;
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            // Keep large responses pending when the test stops reading.
            socket.set_recv_buffer_size(32 * 1024).unwrap();
            let mut stream = socket.connect(addr.parse().unwrap()).await.unwrap();
            let headers = format!(
                "POST /coprocessor HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\n\r\n",
                addr,
                body.len()
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
            stream
        })
    }

    fn finish(
        &self,
        task: tokio::task::JoinHandle<(http::StatusCode, bytes::Bytes)>,
    ) -> kvproto::coprocessor::Response {
        let (status, body) = self.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(30), task)
                .await
                .unwrap()
                .unwrap()
        });
        assert_eq!(
            status,
            http::StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&body)
        );
        let mut response = kvproto::coprocessor::Response::default();
        response.merge_from_bytes(&body).unwrap();
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(response.get_other_error().is_empty(), "{:?}", response);
        response
    }
}

impl Drop for WorkerHttpFixture {
    fn drop(&mut self) {
        self.cluster.stop();
    }
}

// Use one explicit HTTP connection so rejection cannot accidentally be tested
// only on a newly established connection.
fn worker_keepalive(fixture: &WorkerHttpFixture) -> hyper::client::conn::SendRequest<hyper::Body> {
    fixture.runtime.block_on(async {
        let stream = tokio::net::TcpStream::connect(&fixture.worker_config().addr)
            .await
            .unwrap();
        let (sender, connection) = hyper::client::conn::handshake(stream).await.unwrap();
        fixture.runtime.spawn(connection);
        sender
    })
}

fn worker_probe_status(
    fixture: &WorkerHttpFixture,
    sender: &mut hyper::client::conn::SendRequest<hyper::Body>,
    path: &str,
) -> http::StatusCode {
    fixture.runtime.block_on(async {
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            sender.send_request(http::Request::get(path).body(hyper::Body::empty()).unwrap()),
        )
        .await
        .unwrap()
        .unwrap();
        let status = response.status();
        hyper::body::to_bytes(response.into_body()).await.unwrap();
        status
    })
}

#[test]
fn test_worker_close_rejects_reused_http_connection_and_drains_unary() {
    use std::sync::mpsc;

    for fairness in [false, true] {
        let mut fixture = WorkerHttpFixture::new(fairness, WorkerSnapshot::Memtable, 2);
        let worker = fixture.restart_with_memory_limit(1 << 30);
        let mut sender = worker_keepalive(&fixture);
        for path in ["/healthz", "/readyz"] {
            assert_eq!(
                worker_probe_status(&fixture, &mut sender, path),
                http::StatusCode::OK
            );
        }
        let gate = OperationGate::new();
        let paused = gate.0.clone();
        let (entered, entered_rx) = mpsc::channel();
        let _guard =
            FailpointGuard::new().cfg_callback("worker_cop_before_encode_response", move || {
                entered.send(()).unwrap();
                OperationGate::wait(&paused);
            });
        let request = fixture.send(1);
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let unknown_before = remote_cop_outcomes("unknown", "failure");
        let draining_before = remote_cop_failures("draining");

        // Ordinary shutdown closes admission but must not drop the HTTP waiter
        // or the fair executor owner while the accepted request is encoding.
        let (stopped, stopped_rx) = mpsc::channel();
        let shutdown = std::thread::spawn(move || {
            worker.shutdown();
            stopped.send(()).unwrap();
        });
        must_wait(
            || {
                worker_probe_status(&fixture, &mut sender, "/readyz")
                    == http::StatusCode::SERVICE_UNAVAILABLE
            },
            5,
            || "terminating worker still advertises accepting readiness".to_owned(),
        );
        assert_eq!(
            worker_probe_status(&fixture, &mut sender, "/healthz"),
            http::StatusCode::OK,
            "draining must not fail liveness"
        );
        for (path, expected) in [
            ("/compact", 0.0),
            ("/coprocessor", 1.0),
            ("/coprocessor/batch", 2.0),
        ] {
            fixture.runtime.block_on(async {
                let response = sender
                    .send_request(
                        http::Request::post(path)
                            .body(hyper::Body::from("invalid"))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
                hyper::body::to_bytes(response.into_body()).await.unwrap();
            });
            assert_eq!(
                remote_cop_outcomes("unknown", "failure"),
                unknown_before + expected
            );
            assert_eq!(remote_cop_failures("draining"), draining_before + expected);
        }
        assert_eq!(stopped_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
        gate.release();
        fixture.finish(request);
        stopped_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        shutdown.join().unwrap();
    }
}

#[test]
fn test_worker_shutdown_rejects_incomplete_uploads() {
    use std::sync::mpsc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut fixture = WorkerHttpFixture::new(false, WorkerSnapshot::Memtable, 2);
    let worker = fixture.restart_with_memory_limit(1 << 30);
    let uploads = fixture.runtime.block_on(async {
        let mut uploads = Vec::new();
        for path in ["/coprocessor/batch", "/compact", "/load_data", "/coprocessor"] {
            let mut stream = tokio::net::TcpStream::connect(&fixture.worker_config().addr)
                .await
                .unwrap();
            let headers = format!(
                "POST {path} HTTP/1.1\r\nHost: worker\r\nContent-Length: 10\r\nExpect: 100-continue\r\n\r\n"
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            // Hyper sends 100 Continue when the handler starts reading the body.
            let expected = b"HTTP/1.1 100 Continue\r\n\r\n";
            let mut interim = [0; b"HTTP/1.1 100 Continue\r\n\r\n".len()];
            tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut interim))
                .await
                .unwrap_or_else(|_| panic!("{} did not start reading the upload", path))
                .unwrap();
            assert_eq!(&interim, expected, "{path}");
            stream.write_all(b"x").await.unwrap();
            uploads.push((path, stream));
        }
        uploads
    });

    let unknown_before = remote_cop_outcomes("unknown", "failure");
    let draining_before = remote_cop_failures("draining");
    let (stopped, stopped_rx) = mpsc::channel();
    let shutdown = std::thread::spawn(move || {
        worker.shutdown();
        let _ = stopped.send(());
    });
    // Keep each upload incomplete and connected until the worker responds and
    // closes it.
    fixture.runtime.block_on(async {
        for (path, mut stream) in uploads {
            let mut response = Vec::new();
            tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut response))
                .await
                .unwrap_or_else(|_| panic!("{} kept waiting for the rest of the upload", path))
                .unwrap();
            assert!(
                response.starts_with(b"HTTP/1.1 503 "),
                "{path}: {}",
                String::from_utf8_lossy(&response)
            );
        }
    });
    stopped_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    shutdown.join().unwrap();
    assert_eq!(worker_gauge("tikv_worker_memory_limiter_current_used"), 0.0);
    assert_eq!(
        remote_cop_outcomes("unknown", "failure"),
        unknown_before + 2.0
    );
    assert_eq!(remote_cop_failures("draining"), draining_before + 2.0);
}

#[test]
fn test_worker_close_counts_coprocessor_rejections_after_upload() {
    use std::sync::mpsc;

    for batch in [false, true] {
        let mut fixture = WorkerHttpFixture::new(false, WorkerSnapshot::Memtable, 2);
        let worker = fixture.restart_with_memory_limit(1 << 30);
        let gate = OperationGate::new();
        let paused = gate.0.clone();
        let (entered, entered_rx) = mpsc::channel();
        let _guard =
            FailpointGuard::new().cfg_callback("worker_cop_before_http_admission", move || {
                entered.send(()).unwrap();
                OperationGate::wait(&paused);
            });
        let unknown_before = remote_cop_outcomes("unknown", "failure");
        let draining_before = remote_cop_failures("draining");
        let request = if batch {
            worker_analyze_batch(&fixture, false, 1, None)
        } else {
            fixture.send(1)
        };
        // Close after the complete body has been read, but before worker handoff.
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        worker.close_admission();
        gate.release();
        let (status, body) = fixture.runtime.block_on(request).unwrap();
        assert_eq!(status, http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body.as_ref(), b"worker is draining");
        assert_eq!(
            remote_cop_outcomes("unknown", "failure"),
            unknown_before + 1.0
        );
        assert_eq!(remote_cop_failures("draining"), draining_before + 1.0);
        worker.shutdown();
    }
}

#[test]
fn test_worker_close_dispatches_admitted_compaction() {
    use std::sync::mpsc;

    let mut fixture = WorkerHttpFixture::new(false, WorkerSnapshot::Memtable, 2);
    let worker = fixture.restart_with_memory_limit(1 << 30);
    let gate = OperationGate::new();
    let paused = gate.0.clone();
    let (admitted, admitted_rx) = mpsc::channel();
    let _guard =
        FailpointGuard::new().cfg_callback("worker_compaction_after_admission", move || {
            admitted.send(()).unwrap();
            OperationGate::wait(&paused);
        });

    // Version validation runs on the worker runtime without needing input files.
    let body = serde_json::to_vec(&kvengine::CompactionRequest {
        compactor_version: kvengine::CURRENT_COMPACTOR_VERSION + 1,
        ..Default::default()
    })
    .unwrap();
    let request = http::Request::post(format!("http://{}/compact", worker.addr()))
        .body(hyper::Body::from(body))
        .unwrap();
    let response = fixture.runtime.spawn(async move {
        let response = hyper::Client::new().request(request).await.unwrap();
        let status = response.status();
        hyper::body::to_bytes(response.into_body()).await.unwrap();
        status
    });

    // Close in the handoff window, not after the worker task starts running.
    admitted_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    worker.close_admission();
    gate.release();
    let status = fixture.runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), response)
            .await
            .unwrap()
            .unwrap()
    });
    assert_eq!(status, kvengine::INCOMPATIBLE_COMPACTOR_ERROR_CODE);
    worker.shutdown();
}

#[test]
fn test_worker_shutdown_drains_detached_compaction() {
    use std::sync::mpsc;

    let mut fixture = WorkerHttpFixture::new(false, WorkerSnapshot::Memtable, 2);
    let worker = fixture.restart_with_memory_limit(1 << 30);
    let mut sender = worker_keepalive(&fixture);
    let gate = OperationGate::new();
    let paused = gate.0.clone();
    let (entered, entered_rx) = mpsc::channel();
    let _guard =
        FailpointGuard::new().cfg_callback("worker_compaction_before_execute", move || {
            entered.send(()).unwrap();
            OperationGate::wait(&paused);
        });
    // Compatibility validation runs inside accepted execution. No input files
    // are needed to hold that execution after its HTTP waiter disconnects.
    let body = serde_json::to_vec(&kvengine::CompactionRequest {
        compactor_version: kvengine::CURRENT_COMPACTOR_VERSION + 1,
        ..Default::default()
    })
    .unwrap();
    let connection = fixture.runtime.block_on(async {
        use tokio::io::AsyncWriteExt;
        let mut stream = tokio::net::TcpStream::connect(&fixture.worker_config().addr)
            .await
            .unwrap();
        let headers = format!(
            "POST /compact HTTP/1.1\r\nHost: worker\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        stream.write_all(headers.as_bytes()).await.unwrap();
        stream.write_all(&body).await.unwrap();
        stream
    });
    entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    drop(connection);
    let (stopped, stopped_rx) = mpsc::channel();
    let shutdown = std::thread::spawn(move || {
        worker.shutdown();
        stopped.send(()).unwrap();
    });
    must_wait(
        || {
            worker_probe_status(&fixture, &mut sender, "/readyz")
                == http::StatusCode::SERVICE_UNAVAILABLE
        },
        5,
        || "worker did not close admission".to_owned(),
    );
    assert_eq!(stopped_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
    gate.release();
    stopped_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    shutdown.join().unwrap();
}

#[test]
fn test_worker_shutdown_drains_disconnected_snapshot_io() {
    use std::sync::mpsc;

    for fairness in [false, true] {
        let mut fixture = WorkerHttpFixture::new(fairness, WorkerSnapshot::Sst, 2);
        let worker = fixture.restart_with_memory_limit(1 << 30);
        let mut sender = worker_keepalive(&fixture);
        let gate = OperationGate::new();
        let paused = gate.0.clone();
        let (started, started_rx) = mpsc::channel();
        let (disconnected, disconnected_rx) = mpsc::channel();
        let _guard = FailpointGuard::new()
            .cfg_callback("mock_s3_before_get_object", move || {
                let _ = started.send(());
                OperationGate::wait(&paused);
            })
            .cfg_callback("worker_cop_http_waiter_dropped", move || {
                let _ = disconnected.send(());
            });
        let connection = fixture.connect(1);
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let held = worker_gauge("tikv_worker_memory_limiter_current_used");
        assert!(held > fixture.body(1).len() as f64);
        drop(connection);
        disconnected_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap();

        // No HTTP waiter remains, but snapshot IO still owns execution and
        // memory. Neither executor mode may stop its owners or metering yet.
        let (stopped, stopped_rx) = mpsc::channel();
        let shutdown = std::thread::spawn(move || {
            worker.shutdown();
            stopped.send(()).unwrap();
        });
        must_wait(
            || {
                worker_probe_status(&fixture, &mut sender, "/readyz")
                    == http::StatusCode::SERVICE_UNAVAILABLE
            },
            5,
            || "worker did not close admission".to_owned(),
        );
        assert_eq!(stopped_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
        assert_eq!(
            worker_gauge("tikv_worker_remote_cop_processing_requests_counter"),
            1.0
        );
        assert_eq!(
            worker_gauge("tikv_worker_memory_limiter_current_used"),
            held
        );
        gate.release();
        stopped_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        shutdown.join().unwrap();
        assert_eq!(
            worker_gauge("tikv_worker_remote_cop_processing_requests_counter"),
            0.0
        );
        assert_eq!(worker_gauge("tikv_worker_memory_limiter_current_used"), 0.0);
    }
}

#[test]
fn test_worker_shutdown_drains_batch_finalizer_without_item_permits() {
    use std::sync::mpsc;

    for serial in [false, true] {
        let mut fixture = WorkerHttpFixture::new(false, WorkerSnapshot::Memtable, 2);
        let worker = fixture.restart_with_memory_limit(1 << 30);
        let mut sender = worker_keepalive(&fixture);
        let gate = OperationGate::new();
        let paused = gate.0.clone();
        let (entered, entered_rx) = mpsc::channel();
        let _guard =
            FailpointGuard::new().cfg_callback("worker_cop_batch_before_finalize", move || {
                entered.send(()).unwrap();
                OperationGate::wait(&paused);
            });
        let request = worker_analyze_batch(&fixture, serial, 1, None);
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(
            worker_gauge("tikv_worker_remote_cop_processing_requests_counter"),
            0.0
        );
        let (stopped, stopped_rx) = mpsc::channel();
        let shutdown = std::thread::spawn(move || {
            worker.shutdown();
            stopped.send(()).unwrap();
        });
        must_wait(
            || {
                worker_probe_status(&fixture, &mut sender, "/readyz")
                    == http::StatusCode::SERVICE_UNAVAILABLE
            },
            5,
            || "worker did not close admission".to_owned(),
        );
        assert_eq!(stopped_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
        gate.release();
        let response = fixture.finish(request);
        assert_eq!(response.get_batch_responses().len(), 1);
        stopped_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        shutdown.join().unwrap();
    }
}

#[test]
fn test_worker_rejects_expired_analyze_batches_before_execution() {
    let fixture = WorkerHttpFixture::new(false, WorkerSnapshot::Memtable, 2);
    for serial in [false, true] {
        for (value, expected) in [
            ("0", http::StatusCode::SERVICE_UNAVAILABLE),
            ("invalid", http::StatusCode::BAD_REQUEST),
        ] {
            let task = worker_analyze_batch(&fixture, serial, 1, Some(value));
            let (status, _) = fixture.runtime.block_on(task).unwrap();
            assert_eq!(status, expected);
        }
    }
}

fn worker_analyze_batch(
    fixture: &WorkerHttpFixture,
    serial: bool,
    child_count: u32,
    deadline: Option<&'static str>,
) -> tokio::task::JoinHandle<(http::StatusCode, bytes::Bytes)> {
    let (request, mem, snap) = &fixture.requests[0];
    let mut request = request.clone();
    let mut dag = tipb::DagRequest::default();
    dag.merge_from_bytes(request.get_data()).unwrap();
    let mut columns = tipb::AnalyzeColumnsReq::default();
    columns.set_columns_info(
        dag.get_executors()
            .iter()
            .find(|e| e.has_tbl_scan())
            .unwrap()
            .get_tbl_scan()
            .get_columns()
            .to_vec()
            .into(),
    );
    let mut analyze = tipb::AnalyzeReq::default();
    analyze.set_tp(tipb::AnalyzeType::TypeFullSampling);
    analyze.set_col_req(columns);
    request.set_tp(tikv::coprocessor::REQ_TYPE_ANALYZE);
    request.set_data(analyze.write_to_bytes().unwrap());
    let item = tikv::coprocessor::remote_dispatcher::encode_remote_cop_request(
        &request.write_to_bytes().unwrap(),
        mem,
        snap,
    );
    let mut envelope = Vec::new();
    for value in [
        tikv::coprocessor::remote_dispatcher::REMOTE_COP_FORMAT_V2,
        u32::from(serial),
        item.len() as u32,
    ] {
        envelope.extend_from_slice(&value.to_le_bytes());
    }
    envelope.extend_from_slice(&item);
    envelope.extend_from_slice(&child_count.to_le_bytes());
    for task_id in 1..=u64::from(child_count) {
        envelope.extend_from_slice(&task_id.to_le_bytes());
        envelope.extend_from_slice(&(item.len() as u32).to_le_bytes());
        envelope.extend_from_slice(&item);
    }
    let url = format!("http://{}/coprocessor/batch", fixture.worker_config().addr);
    fixture.runtime.spawn(async move {
        let mut builder = http::Request::post(url);
        if let Some(ms) = deadline {
            builder = builder.header(
                tikv::coprocessor::remote_dispatcher::COP_DEADLINE_HEADER,
                ms,
            );
        }
        let response = hyper::Client::new()
            .request(builder.body(hyper::Body::from(envelope)).unwrap())
            .await
            .unwrap();
        (
            response.status(),
            hyper::body::to_bytes(response.into_body()).await.unwrap(),
        )
    })
}

#[test]
fn test_worker_batch_merge_panic_records_one_failed_request() {
    let fixture = WorkerHttpFixture::new(false, WorkerSnapshot::Memtable, 2);
    let successes = remote_cop_outcomes("analyze", "success");
    let failures = remote_cop_outcomes("analyze", "failure");
    let errors = remote_cop_failures("process_error");
    let guard = FailpointGuard::new().cfg("coprocessor_batch_after_merge", "panic");
    let request = worker_analyze_batch(&fixture, false, 1, None);
    let (status, body) = fixture.runtime.block_on(request).unwrap();
    drop(guard);
    assert_eq!(status, http::StatusCode::OK);
    let mut response = kvproto::coprocessor::Response::default();
    response.merge_from_bytes(&body).unwrap();
    assert_eq!(response.get_other_error(), "coprocessor request panicked");
    assert!(response.get_data().is_empty());
    assert!(response.get_batch_responses().is_empty());
    assert_eq!(remote_cop_outcomes("analyze", "success"), successes);
    assert_eq!(remote_cop_outcomes("analyze", "failure"), failures + 1.0);
    assert_eq!(remote_cop_failures("process_error"), errors + 1.0);
    fixture.finish(worker_analyze_batch(&fixture, false, 1, None));
}

#[test]
fn test_worker_close_rejects_batch_waiter_without_aborting_accepted_items() {
    use std::sync::mpsc;

    let mut fixture = WorkerHttpFixture::new(false, WorkerSnapshot::Memtable, 2);
    let worker = fixture.restart_with_memory_limit(1 << 30);
    let gate = OperationGate::new();
    let paused = gate.0.clone();
    let (entered, entered_rx) = mpsc::channel();
    let _guard = FailpointGuard::new().cfg_callback("worker_cop_batch_before_execute", move || {
        entered.send(()).unwrap();
        OperationGate::wait(&paused);
    });
    // Two accepted scans fill the limiter; the third item must stay unaccepted.
    let request = worker_analyze_batch(&fixture, false, 2, None);
    for _ in 0..2 {
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    }
    must_wait(
        || worker_gauge("tikv_worker_limiter_waiting_requests_counter") == 1.0,
        5,
        || "batch item did not queue".to_owned(),
    );
    let queue_full_before = remote_cop_failures("queue_full");
    let draining_before = remote_cop_failures("draining");
    let unknown_before = remote_cop_outcomes("unknown", "failure");
    let analyze_success_before = remote_cop_outcomes("analyze", "success");
    worker.close_admission();
    gate.release();
    let (status, body) = fixture.runtime.block_on(request).unwrap();
    assert_eq!(status, http::StatusCode::OK);
    let mut response = kvproto::coprocessor::Response::default();
    response.merge_from_bytes(&body).unwrap();
    let busy = response
        .get_batch_responses()
        .iter()
        .filter(|child| child.get_region_error().has_server_is_busy())
        .count();
    assert_eq!(
        busy + usize::from(response.get_region_error().has_server_is_busy()),
        1
    );
    assert!(response.get_other_error().is_empty());
    for child in response.get_batch_responses() {
        assert!(child.get_other_error().is_empty());
    }
    assert_eq!(response.get_batch_responses().len(), 2);
    assert_eq!(entered_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
    assert_eq!(remote_cop_failures("queue_full"), queue_full_before);
    assert_eq!(remote_cop_failures("draining"), draining_before + 1.0);
    assert_eq!(remote_cop_outcomes("unknown", "failure"), unknown_before);
    assert_eq!(
        remote_cop_outcomes("analyze", "success"),
        analyze_success_before + 1.0
    );
    worker.shutdown();
}

#[test]
fn test_worker_close_rejects_existing_grpc_channel_and_drains_execution() {
    use std::sync::mpsc;

    let mut fixture = WorkerHttpFixture::new(false, WorkerSnapshot::Sst, 2);
    let mut config = fixture.worker_config().clone();
    config.cop_addr = format!("127.0.0.1:{}", test_util::alloc_port());
    let env = std::sync::Arc::new(grpcio::Environment::new(1));
    let client = kvproto::tikvpb::TikvClient::new(
        grpcio::ChannelBuilder::new(env).connect(&config.cop_addr),
    );
    fixture.cluster.stop_tikv_workers();
    let mut worker =
        cloud_worker::CloudWorker::new(config, None, 4, fixture.cluster.get_pure_pd_client());
    worker.start();
    let mut sender = worker_keepalive(&fixture);
    let gate = OperationGate::new();
    let paused = gate.0.clone();
    let (entered, entered_rx) = mpsc::channel();
    let _guard = FailpointGuard::new().cfg_callback("mock_s3_before_get_object", move || {
        let _ = entered.send(());
        OperationGate::wait(&paused);
    });
    // Hold snapshot IO at the mock S3 server, leaving the gRPC completion queue
    // free while accepted execution awaits the response. This tests drain during
    // async waits, not rejection responsiveness during blocking execution.
    let request = fixture
        .runtime
        .spawn(client.coprocessor_async(&fixture.requests[0].0).unwrap());
    entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let (stopped, stopped_rx) = mpsc::channel();
    let shutdown = std::thread::spawn(move || {
        worker.shutdown();
        stopped.send(()).unwrap();
    });
    must_wait(
        || {
            worker_probe_status(&fixture, &mut sender, "/readyz")
                == http::StatusCode::SERVICE_UNAVAILABLE
        },
        5,
        || "worker did not close admission".to_owned(),
    );
    let draining_before = remote_cop_failures("draining");
    for _ in 0..2 {
        let error = client
            .coprocessor(&kvproto::coprocessor::Request::default())
            .unwrap_err();
        match error {
            grpcio::Error::RpcFailure(status) => {
                assert_eq!(status.code(), grpcio::RpcStatusCode::UNAVAILABLE);
                assert_eq!(status.message(), "worker is draining");
            }
            error => panic!("unexpected gRPC error: {:?}", error),
        }
    }
    assert_eq!(remote_cop_failures("draining"), draining_before + 2.0);
    assert_eq!(stopped_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
    // Releasing snapshot IO lets accepted execution finish before shutdown.
    gate.release();
    let response = fixture.runtime.block_on(request).unwrap().unwrap();
    assert!(!response.has_region_error(), "{:?}", response);
    assert!(response.get_other_error().is_empty(), "{:?}", response);
    stopped_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    shutdown.join().unwrap();
}

fn worker_gauge(name: &str) -> f64 {
    prometheus::gather()
        .iter()
        .filter(|family| family.get_name() == name)
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .all(|label| match label.get_name() {
                    "name" => label.get_value() == "cop-worker",
                    "type" => label.get_value() == "coprocessor",
                    _ => true,
                })
        })
        .map(|metric| metric.get_gauge().get_value())
        .sum()
}

fn remote_cop_failures(reason: &str) -> f64 {
    prometheus::gather()
        .iter()
        .filter(|family| family.get_name() == "tikv_worker_remote_cop_failed_requests_counter")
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

fn remote_cop_outcomes(request_type: &str, outcome: &str) -> f64 {
    prometheus::gather()
        .iter()
        .filter(|family| family.get_name() == "tikv_worker_remote_cop_requests_total")
        .flat_map(|family| family.get_metric())
        .filter(|metric| {
            metric
                .get_label()
                .iter()
                .all(|label| match label.get_name() {
                    "request_type" => label.get_value() == request_type,
                    "outcome" => label.get_value() == outcome,
                    _ => true,
                })
        })
        .map(|metric| metric.get_counter().get_value())
        .sum()
}

#[test]
fn test_http_worker_disconnect_racing_completion_records_one_outcome() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    };

    for fairness in [false, true] {
        for (response_error, response_first) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let storage = if response_error {
                WorkerSnapshot::Ia
            } else {
                WorkerSnapshot::Memtable
            };
            let fixture = WorkerHttpFixture::with_execution(fairness, storage, 2, 4, REQ_TYPE_DAG);
            let gate = OperationGate::new();
            let paused = gate.0.clone();
            let entered = AtomicBool::new(false);
            let (started, started_rx) = mpsc::channel();
            let (disconnected, disconnected_rx) = mpsc::channel();
            let (cancelled_response, cancelled_response_rx) = mpsc::channel();
            let guard = FailpointGuard::new()
                .cfg_callback(
                    if response_first {
                        "worker_cop_after_record_outcome"
                    } else {
                        "worker_cop_before_record_outcome"
                    },
                    move || {
                        // Pause execution, but allow the competing HTTP
                        // cancellation branch to make its metric decision.
                        if !entered.swap(true, Ordering::Relaxed) {
                            started.send(()).unwrap();
                            OperationGate::wait(&paused);
                        }
                    },
                )
                .cfg_callback("worker_cop_http_waiter_dropped", move || {
                    let _ = disconnected.send(());
                })
                .cfg_callback("worker_cop_after_record_execution_error", move || {
                    let _ = cancelled_response.send(());
                });
            let _guard = if response_error {
                guard.cfg("prefetch_ia_remote_segments_err", "return")
            } else {
                guard
            };
            let successes = remote_cop_outcomes("dag", "success");
            let failures = remote_cop_outcomes("dag", "failure");
            let cancelled = remote_cop_failures("cancelled");
            let prefetch_errors = remote_cop_failures("prefetch_error");
            let request = fixture.connect(1);
            started_rx.recv_timeout(Duration::from_secs(10)).unwrap();

            // The task is inside its final poll (after the success-path check).
            // Let the HTTP handler finish its disconnect branch before this
            // poll returns, covering either order of terminal accounting.
            drop(request);
            disconnected_rx
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            if fairness {
                cancelled_response_rx
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
            gate.release();
            must_wait(
                || worker_gauge("tikv_worker_remote_cop_processing_requests_counter") == 0.0,
                5,
                || "disconnected request did not finish its final poll".to_owned(),
            );
            must_wait(
                || worker_gauge("tikv_unified_read_pool_running_tasks") == 0.0,
                5,
                || "disconnected request remained in the fair pool".to_owned(),
            );
            let cancellation_wins = fairness && !response_first;
            assert_eq!(
                remote_cop_outcomes("dag", "success") - successes,
                if cancellation_wins || response_error {
                    0.0
                } else {
                    1.0
                },
                "fairness={fairness}, response_error={response_error}, response_first={response_first}"
            );
            assert_eq!(
                remote_cop_outcomes("dag", "failure") - failures,
                if cancellation_wins || response_error {
                    1.0
                } else {
                    0.0
                },
                "fairness={fairness}, response_error={response_error}, response_first={response_first}"
            );
            assert_eq!(
                remote_cop_failures("cancelled") - cancelled,
                if cancellation_wins { 1.0 } else { 0.0 },
                "fairness={fairness}, response_error={response_error}, response_first={response_first}"
            );
            assert_eq!(
                remote_cop_failures("prefetch_error") - prefetch_errors,
                if !cancellation_wins && response_error {
                    1.0
                } else {
                    0.0
                },
                "fairness={fairness}, response_error={response_error}, response_first={response_first}"
            );
            assert_eq!(worker_gauge("tikv_worker_memory_limiter_current_used"), 0.0);
        }
    }
}

#[test]
fn test_http_worker_idle_pool_runs_queue_maintenance() {
    let _clock = FailpointGuard::new().cfg("yatp_keyspace_now_secs", "return(100)");
    let fixture = WorkerHttpFixture::new(true, WorkerSnapshot::Memtable, 4);
    fixture.finish(fixture.send(1));
    let groups = "tikv_yatp_pool_keyspace_fair_queue_group_count";
    assert_eq!(worker_gauge(groups), 0.0);
    assert_eq!(worker_gauge("tikv_unified_read_pool_running_tasks"), 0.0);

    // Advancing the queue clock avoids the 10 s maintenance interval. No new
    // submissions drive this update: it must come from the worker's own thread.
    fail::cfg("yatp_keyspace_now_secs", "return(111)").unwrap();
    must_wait(
        || worker_gauge(groups) == 1.0,
        5,
        || "idle worker did not maintain its fair queue".to_owned(),
    );
}

#[test]
fn test_http_worker_body_and_snapshot_share_memory_budget() {
    for fairness in [false, true] {
        let mut fixture = WorkerHttpFixture::new(fairness, WorkerSnapshot::Memtable, 2);
        let reasons = remote_cop_failures("memory_limiter");
        let unknown = remote_cop_outcomes("unknown", "failure");
        let pressure = FailpointGuard::new().cfg("worker_cop_memory_pressure", "return");
        let (status, body) = fixture.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), fixture.send(1))
                .await
                .unwrap()
                .unwrap()
        });
        assert_eq!(status, http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(&body[..], b"worker memory usage reached high water");
        assert_eq!(remote_cop_failures("memory_limiter"), reasons + 1.0);
        assert_eq!(remote_cop_outcomes("unknown", "failure"), unknown + 1.0);
        drop(pressure);

        let body_size = fixture.body(1).len() as u64;
        let memtable_size = fixture.requests[0].1.len() as u64;
        assert!(memtable_size > 0);

        // Reject oversized bodies, then verify that a body which fits still
        // leaves its reservation charged during snapshot admission. Cover
        // both known lengths and old clients' chunked framing.
        for (capacity, expected, chunked) in [
            (body_size - 1, http::StatusCode::SERVICE_UNAVAILABLE, false),
            (body_size, http::StatusCode::SERVICE_UNAVAILABLE, false),
            (body_size + memtable_size, http::StatusCode::OK, false),
            (body_size - 1, http::StatusCode::SERVICE_UNAVAILABLE, true),
            (body_size, http::StatusCode::SERVICE_UNAVAILABLE, true),
            (body_size + memtable_size, http::StatusCode::OK, true),
        ] {
            let worker = fixture.restart_with_memory_limit(capacity);
            let mut body = fixture.body(1);
            let body = if chunked {
                let tail = body.split_off(body.len() / 2);
                hyper::Body::wrap_stream(futures::stream::iter([
                    Ok::<_, std::io::Error>(body),
                    Ok(tail),
                ]))
            } else {
                hyper::Body::from(body)
            };
            let failures = remote_cop_outcomes("dag", "failure");
            let unknown = remote_cop_outcomes("unknown", "failure");
            let reasons = remote_cop_failures("memory_limiter");
            let response = fixture.runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(5), fixture.send_body(body, false))
                    .await
                    .unwrap()
                    .unwrap()
            });
            let used = worker_gauge("tikv_worker_memory_limiter_current_used");
            worker.shutdown();
            assert_eq!(
                response.0, expected,
                "fairness={fairness}, chunked={chunked}"
            );
            assert_eq!(used, 0.0, "reservation retained after response");
            assert_eq!(
                remote_cop_outcomes("unknown", "failure") - unknown,
                if capacity < body_size { 1.0 } else { 0.0 }
            );
            assert_eq!(
                remote_cop_failures("memory_limiter") - reasons,
                if expected.is_server_error() { 1.0 } else { 0.0 }
            );
            assert_eq!(
                remote_cop_outcomes("dag", "failure") - failures,
                if capacity == body_size { 1.0 } else { 0.0 },
                "an exactly fitting body must reach snapshot admission"
            );
        }
    }
}

#[test]
fn test_http_worker_disconnect_during_snapshot_keeps_admission() {
    use std::sync::mpsc;
    let fixture = WorkerHttpFixture::new(true, WorkerSnapshot::Sst, 2);
    let gate = OperationGate::new();
    let paused = gate.0.clone();
    let (started, started_rx) = mpsc::channel();
    let (disconnected, disconnected_rx) = mpsc::channel();
    let _guard = FailpointGuard::new()
        .cfg_callback("mock_s3_before_get_object", move || {
            let _ = started.send(());
            OperationGate::wait(&paused);
        })
        .cfg_callback("worker_cop_http_waiter_dropped", move || {
            let _ = disconnected.send(());
        });
    let first = fixture.connect(1);
    started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let held = worker_gauge("tikv_worker_memory_limiter_current_used");
    assert!(held > fixture.body(1).len() as f64);
    drop(first);
    disconnected_rx
        .recv_timeout(Duration::from_secs(5))
        .unwrap();
    assert_eq!(
        worker_gauge("tikv_worker_remote_cop_processing_requests_counter"),
        1.0
    );
    assert_eq!(
        worker_gauge("tikv_worker_memory_limiter_current_used"),
        held
    );

    let retry = fixture.connect(1);
    must_wait(
        || worker_gauge("tikv_worker_remote_cop_processing_requests_counter") == 2.0,
        5,
        || "retry did not acquire the second request permit".to_owned(),
    );
    drop(retry);
    disconnected_rx
        .recv_timeout(Duration::from_secs(5))
        .unwrap();
    let next = fixture.send(2);
    must_wait(
        || worker_gauge("tikv_worker_limiter_waiting_requests_counter") == 1.0,
        5,
        || "preparation released request admission before its downloads finished".to_owned(),
    );
    // A disconnected waiter releases its body without waiting for preparation.
    let queued_bodies = worker_gauge("tikv_worker_memory_limiter_current_used");
    let cancelled = fixture.connect(2);
    must_wait(
        || {
            worker_gauge("tikv_worker_limiter_waiting_requests_counter") == 2.0
                && worker_gauge("tikv_worker_memory_limiter_current_used")
                    == queued_bodies + fixture.body(2).len() as f64
        },
        5,
        || "request did not enter the permit queue".to_owned(),
    );
    drop(cancelled);
    must_wait(
        || {
            worker_gauge("tikv_worker_limiter_waiting_requests_counter") == 1.0
                && worker_gauge("tikv_worker_memory_limiter_current_used") == queued_bodies
        },
        5,
        || "disconnected waiter retained its body reservation".to_owned(),
    );
    assert_eq!(
        worker_gauge("tikv_worker_remote_cop_processing_requests_counter"),
        2.0
    );
    gate.release();
    fixture.finish(next);
    must_wait(
        || worker_gauge("tikv_worker_remote_cop_processing_requests_counter") == 0.0,
        5,
        || "prepared requests did not drain".to_owned(),
    );
    assert_eq!(worker_gauge("tikv_worker_memory_limiter_current_used"), 0.0);
    assert_eq!(worker_gauge("tikv_unified_read_pool_running_tasks"), 0.0);
}

#[test]
fn test_http_worker_snapshot_error_after_cancel_or_deadline_preserves_outcome() {
    use std::sync::mpsc;

    for deadline in [false, true] {
        let mut fixture = WorkerHttpFixture::new(true, WorkerSnapshot::Sst, 2);
        if deadline {
            fixture.requests[0]
                .0
                .mut_context()
                .set_max_execution_duration_ms(500);
        }
        let gate = OperationGate::new();
        let paused = gate.0.clone();
        let (started, started_rx) = mpsc::channel();
        let (disconnected, disconnected_rx) = mpsc::channel();
        let _guard = FailpointGuard::new()
            .cfg_callback("worker_cop_before_snapshot", move || {
                started.send(()).unwrap();
                OperationGate::wait(&paused);
            })
            .cfg("prepare_file_memory_limit_exceeded", "return")
            .cfg_callback("worker_cop_http_waiter_dropped", move || {
                let _ = disconnected.send(());
            });
        let cancelled = remote_cop_failures("cancelled");
        let timeouts = remote_cop_failures("process_timeout");
        let memory_errors = remote_cop_failures("memory_limiter");
        let request = (!deadline).then(|| fixture.connect(1));
        let response = deadline.then(|| fixture.send(1));
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        if deadline {
            sleep(Duration::from_millis(600));
        } else {
            drop(request);
            disconnected_rx
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            must_wait(
                || remote_cop_failures("cancelled") == cancelled + 1.0,
                5,
                || "disconnect was not counted".to_owned(),
            );
        }
        // Preparation is still protected, even though cancellation or expiry
        // has already happened. Its later failure must not replace that outcome.
        assert_eq!(worker_gauge("tikv_unified_read_pool_running_tasks"), 1.0);
        gate.release();
        if let Some(response) = response {
            let (status, body) = fixture.runtime.block_on(response).unwrap();
            assert_eq!(status, http::StatusCode::INTERNAL_SERVER_ERROR);
            assert!(String::from_utf8_lossy(&body).contains("DeadlineExceeded"));
        }
        must_wait(
            || worker_gauge("tikv_unified_read_pool_running_tasks") == 0.0,
            5,
            || "failed snapshot preparation did not drain".to_owned(),
        );
        assert_eq!(remote_cop_failures("memory_limiter"), memory_errors);
        assert_eq!(
            remote_cop_failures("cancelled"),
            if deadline { cancelled } else { cancelled + 1.0 }
        );
        assert_eq!(
            remote_cop_failures("process_timeout"),
            if deadline { timeouts + 1.0 } else { timeouts }
        );
        assert_eq!(worker_gauge("tikv_worker_memory_limiter_current_used"), 0.0);
    }
}

#[test]
fn test_http_worker_slow_responses_charge_memory_without_holding_permits() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    };

    use tokio::io::AsyncReadExt;

    for fairness in [false, true] {
        let mut fixture = WorkerHttpFixture::new(fairness, WorkerSnapshot::Memtable, 2);
        let request = &mut fixture.requests[0].0;
        let mut dag = tipb::DagRequest::default();
        dag.merge_from_bytes(request.get_data()).unwrap();
        dag.set_output_offsets(vec![1; 50_000]);
        request.set_data(dag.write_to_bytes().unwrap());
        let capacity = fixture.body(1).len() as u64 * 4;
        let worker = fixture.restart_with_memory_limit(capacity);
        let gate = OperationGate::new();
        let paused = gate.0.clone();
        let encoders = Arc::new(AtomicUsize::new(0));
        let observed = encoders.clone();
        let (entered, entered_rx) = mpsc::channel();
        let _guard =
            FailpointGuard::new().cfg_callback("worker_cop_before_encode_response", move || {
                if observed.fetch_add(1, Ordering::SeqCst) < 2 {
                    entered.send(()).unwrap();
                    OperationGate::wait(&paused);
                }
            });

        // Admit a waiter while both execution slots are still encoding.
        let mut held = Vec::new();
        for _ in 0..2 {
            held.push(fixture.connect(1));
            entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        let waiting = fixture.send(2);
        must_wait(
            || worker_gauge("tikv_worker_limiter_waiting_requests_counter") == 1.0,
            5,
            || "the small request did not queue behind encoding".to_owned(),
        );
        gate.release();

        // Finished results are delivered even above budget, without keeping
        // execution permits while these connections stop reading their bodies.
        fixture.runtime.block_on(async {
            for stream in &mut held {
                let mut headers = Vec::new();
                while !headers.ends_with(b"\r\n\r\n") {
                    headers.push(stream.read_u8().await.unwrap());
                    assert!(headers.len() < 4096);
                }
                assert!(headers.starts_with(b"HTTP/1.1 200"));
            }
        });
        let (status, _) = fixture.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), waiting)
                .await
                .unwrap()
                .unwrap()
        });
        assert_eq!(status, http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(encoders.load(Ordering::SeqCst), 2);
        assert!(worker_gauge("tikv_worker_memory_limiter_current_used") > capacity as f64);
        assert_eq!(
            worker_gauge("tikv_worker_remote_cop_processing_requests_counter"),
            0.0
        );
        let (status, _) = fixture.runtime.block_on(fixture.send(2)).unwrap();
        assert_eq!(status, http::StatusCode::SERVICE_UNAVAILABLE);

        // Disconnect releases response memory and admits ordinary work again.
        drop(held);
        must_wait(
            || worker_gauge("tikv_worker_memory_limiter_current_used") == 0.0,
            10,
            || "disconnected response retained its memory charge".to_owned(),
        );
        fixture.finish(fixture.send(2));
        worker.shutdown();
    }
}

#[test]
fn test_http_worker_permits_cover_response_encoding() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    };
    for fairness in [false, true] {
        // With two global permits the other keyspace must wait. With four
        // global permits only a request in the saturated keyspace must wait.
        for (global_limit, waiting_keyspace) in [(2, 2), (4, 1)] {
            let fixture = WorkerHttpFixture::new(fairness, WorkerSnapshot::Memtable, global_limit);
            let gate = OperationGate::new();
            let paused = gate.0.clone();
            let encoders = Arc::new(AtomicUsize::new(0));
            let observed = encoders.clone();
            let (entered, entered_rx) = mpsc::channel();
            let _guard = FailpointGuard::new().cfg_callback(
                "worker_cop_before_encode_response",
                move || {
                    assert_eq!(
                        std::thread::current()
                            .name()
                            .unwrap()
                            .starts_with("cop-worker"),
                        fairness
                    );
                    if observed.fetch_add(1, Ordering::SeqCst) < 2 {
                        entered.send(()).unwrap();
                        OperationGate::wait(&paused);
                    }
                },
            );
            let first = fixture.send(1);
            let second = fixture.send(1);
            for _ in 0..2 {
                entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            }
            assert_eq!(
                worker_gauge("tikv_unified_read_pool_running_tasks"),
                if fairness { 2.0 } else { 0.0 }
            );
            // Expired requests release their wait before either encoder finishes.
            let (request, mem, snap) = &fixture.requests[(waiting_keyspace - 1) as usize];
            for tp in [REQ_TYPE_DAG, REQ_TYPE_ANALYZE, REQ_TYPE_CHECKSUM] {
                let mut request = request.clone();
                request.set_tp(tp);
                request.mut_context().set_max_execution_duration_ms(100);
                let body = tikv::coprocessor::remote_dispatcher::encode_remote_cop_request(
                    &request.write_to_bytes().unwrap(),
                    mem,
                    snap,
                );
                let timeouts = remote_cop_failures("process_timeout");
                let (status, body) = fixture
                    .runtime
                    .block_on(fixture.send_body(hyper::Body::from(body), true))
                    .unwrap();
                assert_eq!(status, http::StatusCode::INTERNAL_SERVER_ERROR);
                let mut response = kvproto::coprocessor::Response::default();
                response.merge_from_bytes(&body).unwrap();
                assert!(is_deadline_exceeded_busy_error(response.get_region_error()));
                assert_eq!(remote_cop_failures("process_timeout"), timeouts + 1.0);
            }

            let waiting = fixture.send(waiting_keyspace);
            must_wait(
                || worker_gauge("tikv_worker_limiter_waiting_requests_counter") == 1.0,
                5,
                || format!("encoding released permits: fairness={fairness}, global={global_limit}"),
            );
            assert_eq!(encoders.load(Ordering::SeqCst), 2);
            if global_limit == 4 {
                fixture.finish(fixture.send(2));
            }
            gate.release();
            fixture.finish(first);
            fixture.finish(second);
            fixture.finish(waiting);
            assert_eq!(
                worker_gauge("tikv_worker_limiter_waiting_requests_counter"),
                0.0
            );
        }
    }
}

#[test]
fn test_http_worker_expired_permit_skips_snapshot() {
    for fairness in [false, true] {
        let mut fixture = WorkerHttpFixture::new(fairness, WorkerSnapshot::Memtable, 2);
        fixture.requests[0]
            .0
            .mut_context()
            .set_max_execution_duration_ms(100);
        let guard = FailpointGuard::new()
            .cfg("worker_cop_after_permit", "sleep(150)")
            .cfg("worker_cop_before_snapshot", "panic");
        let failures = remote_cop_failures("process_timeout");
        let (status, body) = fixture
            .runtime
            .block_on(fixture.send_with_accept(1, true))
            .unwrap();
        assert_eq!(status, http::StatusCode::INTERNAL_SERVER_ERROR);
        let mut response = kvproto::coprocessor::Response::default();
        response.merge_from_bytes(&body).unwrap();
        assert!(response.get_region_error().has_server_is_busy());
        assert_eq!(remote_cop_failures("process_timeout"), failures + 1.0);
        drop(guard);
        fixture.requests[0]
            .0
            .mut_context()
            .set_max_execution_duration_ms(30_000);
        fixture.finish(fixture.send(1));
    }
}

#[test]
fn test_http_worker_deadline_at_preparation_boundaries() {
    use std::sync::mpsc;

    for fairness in [false, true] {
        let mut fixture = WorkerHttpFixture::new(fairness, WorkerSnapshot::Memtable, 2);
        // A retry carries the original 30 s context with only 500 ms left.
        for (phase, tp) in [
            ("worker_cop_before_snapshot", REQ_TYPE_DAG),
            ("worker_cop_before_process", REQ_TYPE_DAG),
            (
                "worker_cop_before_process",
                tikv::coprocessor::REQ_TYPE_CHECKSUM,
            ),
            (
                "worker_cop_before_process",
                tikv::coprocessor::REQ_TYPE_ANALYZE,
            ),
            ("worker_cop_before_execute", REQ_TYPE_DAG),
        ] {
            // The worker checks expiry before decoding the nested payload.
            fixture.requests[0].0.set_tp(tp);
            for accept_pb in [false, true] {
                let gate = OperationGate::new();
                let paused = gate.0.clone();
                let (entered, entered_rx) = mpsc::channel();
                let _guard = FailpointGuard::new().cfg_callback(phase, move || {
                    let tracked =
                        tracker::get_tls_tracker_token() != tracker::INVALID_TRACKER_TOKEN;
                    assert_eq!(tracked, fairness || phase != "worker_cop_before_snapshot");
                    entered.send(()).unwrap();
                    OperationGate::wait(&paused);
                });
                let reason = if !fairness && phase == "worker_cop_before_snapshot" {
                    "snapshot_timeout"
                } else {
                    "process_timeout"
                };
                let timeouts = remote_cop_failures(reason);
                let request = fixture.send_body_with_deadline(
                    fixture.body(1).into(),
                    accept_pb,
                    Some(Duration::from_millis(500)),
                );
                entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                sleep(Duration::from_millis(600));
                gate.release();
                let (status, body) = fixture.runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(5), request)
                        .await
                        .unwrap()
                        .unwrap()
                });
                if fairness || phase != "worker_cop_before_snapshot" {
                    assert_eq!(status, http::StatusCode::INTERNAL_SERVER_ERROR);
                    if accept_pb {
                        let mut response = kvproto::coprocessor::Response::default();
                        response.merge_from_bytes(&body).unwrap();
                        assert!(
                            response.get_region_error().has_server_is_busy(),
                            "{:?}",
                            response
                        );
                    } else {
                        assert!(String::from_utf8_lossy(&body).contains("DeadlineExceeded"));
                    }
                } else {
                    assert_eq!(status, http::StatusCode::SERVICE_UNAVAILABLE);
                    assert_eq!(body.as_ref(), b"construct snapshot timeout");
                }
                assert_eq!(remote_cop_failures(reason), timeouts + 1.0);
                assert_eq!(worker_gauge("tikv_worker_memory_limiter_current_used"), 0.0);
                assert_eq!(
                    worker_gauge("tikv_worker_remote_cop_processing_requests_counter"),
                    0.0
                );
            }
        }
    }
}

#[test]
fn test_http_worker_deadline_in_response_encoding_is_not_renewed() {
    use std::sync::mpsc;
    let mut fixture = WorkerHttpFixture::new(true, WorkerSnapshot::Memtable, 2);
    fixture.requests[0]
        .0
        .mut_context()
        .set_max_execution_duration_ms(500);
    let gate = OperationGate::new();
    let paused = gate.0.clone();
    let (encoding, encoding_rx) = mpsc::channel();
    let _guard =
        FailpointGuard::new().cfg_callback("worker_cop_before_encode_response", move || {
            encoding.send(()).unwrap();
            OperationGate::wait(&paused);
        });
    let timeouts = remote_cop_failures("process_timeout");
    let process_errors = remote_cop_failures("process_error");
    let request = fixture.send(1);
    encoding_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    sleep(Duration::from_millis(600));
    assert_eq!(worker_gauge("tikv_unified_read_pool_running_tasks"), 1.0);
    gate.release();
    let (status, body) = fixture.runtime.block_on(request).unwrap();
    assert_eq!(status, http::StatusCode::INTERNAL_SERVER_ERROR);
    assert!(String::from_utf8_lossy(&body).contains("DeadlineExceeded"));
    assert_eq!(remote_cop_failures("process_timeout"), timeouts + 1.0);
    assert_eq!(remote_cop_failures("process_error"), process_errors);
    must_wait(
        || worker_gauge("tikv_unified_read_pool_running_tasks") == 0.0,
        5,
        || "expired encoder did not drain".to_owned(),
    );
    assert_eq!(worker_gauge("tikv_worker_memory_limiter_current_used"), 0.0);
}

#[test]
fn test_http_worker_cold_io_leaves_single_yatp_thread_available() {
    check_http_worker_cold_io(false);
    check_http_worker_cold_io(true);
}

fn check_http_worker_cold_io(fairness: bool) {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    };

    use tikv::coprocessor::{REQ_TYPE_ANALYZE, REQ_TYPE_CHECKSUM};

    for (storage, request_type, phase) in [
        (
            WorkerSnapshot::Sst,
            REQ_TYPE_DAG,
            "worker_cop_before_snapshot",
        ),
        (
            WorkerSnapshot::Ia,
            REQ_TYPE_DAG,
            "worker_cop_before_prefetch",
        ),
        (
            WorkerSnapshot::Ia,
            REQ_TYPE_ANALYZE,
            "worker_cop_before_execute",
        ),
        (
            WorkerSnapshot::Ia,
            REQ_TYPE_CHECKSUM,
            "worker_cop_before_execute",
        ),
        (
            WorkerSnapshot::IaBlob,
            REQ_TYPE_DAG,
            "worker_cop_before_prefetch",
        ),
        (
            WorkerSnapshot::IaBlob,
            REQ_TYPE_ANALYZE,
            "worker_cop_before_execute",
        ),
        (
            WorkerSnapshot::IaEncrypted,
            REQ_TYPE_DAG,
            "worker_cop_before_prefetch",
        ),
        (
            WorkerSnapshot::IaEncrypted,
            REQ_TYPE_ANALYZE,
            "worker_cop_before_execute",
        ),
    ] {
        let fixture = WorkerHttpFixture::with_execution(fairness, storage, 4, 1, request_type);
        // The victim's snapshot contains only memtables and needs no DFS IO.
        let mut victim = kvenginepb::ChangeSet::default();
        victim.merge_from_bytes(&fixture.requests[1].2).unwrap();
        let snapshot = victim.get_snapshot();
        assert!(snapshot.get_l0_creates().is_empty());
        assert!(snapshot.get_table_creates().is_empty());
        assert!(snapshot.get_blob_creates().is_empty());
        assert!(!fixture.requests[1].1.is_empty());
        fixture.finish(fixture.send(2));
        let gate = OperationGate::new();
        let paused = gate.0.clone();
        let active = Arc::new(AtomicBool::new(false));
        let in_phase = active.clone();
        let (reading, reading_rx) = mpsc::channel();
        let sync_reads = kvengine::metrics::ENGINE_IA_COP_WORKER_SYNC_READ_COUNTER.get();
        let prepared = Arc::new(AtomicUsize::new(0));
        let observed_prepared = prepared.clone();
        let prefetched = Arc::new(AtomicUsize::new(0));
        let observed_prefetched = prefetched.clone();
        let _guard = FailpointGuard::new()
            // Catch accidental sync routing before it can block on IO, even
            // if cop-worker TLS attribution or its counter also regresses.
            .cfg("ia_file_sync_read", "panic")
            .cfg_callback(phase, move || {
                assert_eq!(
                    std::thread::current()
                        .name()
                        .unwrap()
                        .starts_with("cop-worker"),
                    fairness
                );
                active.store(true, Ordering::SeqCst);
            })
            .cfg_callback("remote_snapshot_prepare_on_caller", move || {
                assert!(
                    std::thread::current()
                        .name()
                        .unwrap()
                        .starts_with("cop-worker")
                );
                observed_prepared.fetch_add(1, Ordering::SeqCst);
            })
            .cfg_callback("cop_prefetch_segment", move || {
                assert_eq!(
                    std::thread::current()
                        .name()
                        .unwrap()
                        .starts_with("cop-worker"),
                    fairness
                );
                observed_prefetched.fetch_add(1, Ordering::SeqCst);
            })
            .cfg_callback("mock_s3_before_get_object", move || {
                if in_phase.load(Ordering::SeqCst) {
                    let _ = reading.send(());
                    // Pause the mock response without occupying its IO runtime.
                    tokio::task::block_in_place(|| OperationGate::wait(&paused));
                }
            });
        let cold = fixture.send(1);
        reading_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(
            worker_gauge("tikv_unified_read_pool_running_tasks"),
            if fairness { 1.0 } else { 0.0 }
        );
        assert!(worker_gauge("tikv_worker_memory_limiter_current_used") > 0.0);
        let hot = fixture.send(2);
        // A synchronous IA fallback would occupy the only YATP thread until
        // the gate is released, so this request must complete first.
        let (status, _) = fixture.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), hot)
                .await
                .unwrap()
                .unwrap()
        });
        assert_eq!(status, http::StatusCode::OK);
        gate.release();
        fixture.finish(cold);
        assert_eq!(
            kvengine::metrics::ENGINE_IA_COP_WORKER_SYNC_READ_COUNTER.get(),
            sync_reads
        );
        assert_eq!(prepared.load(Ordering::SeqCst) > 0, fairness);
        if storage.uses_ia() && request_type == REQ_TYPE_DAG {
            assert!(prefetched.load(Ordering::SeqCst) > 0);
        }
    }
}

#[test]
fn test_http_worker_cancel_during_ia_read_releases_loading_state() {
    check_http_worker_cancel_during_ia_read(false, tikv::coprocessor::REQ_TYPE_ANALYZE, true);
}

#[test]
fn test_http_worker_read_recovers_after_permit_rejection() {
    let fixture = WorkerHttpFixture::new(false, WorkerSnapshot::Memtable, 2);
    let worker = fixture.cluster.tikv_workers().values().next().unwrap();
    let limiter = worker.memory_limiter();
    let expected = fixture.finish(fixture.send(1));
    {
        let name = worker.permit_failpoint();
        fail::cfg(name, "return").unwrap();
        tikv_util::defer!(fail::remove(name));
        let (status, body) = fixture.runtime.block_on(fixture.send(1)).unwrap();
        assert_eq!(status, http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(&body[..], b"coprocessor permits exhausted");
    }
    let actual = fixture.finish(fixture.send(1));
    assert_eq!(actual.get_data(), expected.get_data());
    must_wait(
        || limiter.used() == 0,
        5,
        || "read retained quota".to_owned(),
    );
}

#[test]
fn test_http_worker_memory_exhaustion_releases_loading_state() {
    for fairness in [false, true] {
        let mut fixture = WorkerHttpFixture::with_execution(
            fairness,
            WorkerSnapshot::IaMemory,
            2,
            1,
            tikv::coprocessor::REQ_TYPE_ANALYZE,
        );
        fixture.requests[0]
            .0
            .mut_context()
            .set_max_execution_duration_ms(30_000);
        // Fill the real shared quota only after snapshot preparation. Analyze
        // reads cold SST blocks during execution, without DAG prefetch.
        let guard = FailpointGuard::new()
            .cfg("ia_memory_reserve_full", "off")
            .cfg_callback("worker_cop_before_execute", || {
                fail::cfg("ia_memory_reserve_full", "return").unwrap();
            });
        let sync_reads = kvengine::metrics::ENGINE_IA_COP_WORKER_SYNC_READ_COUNTER.get();
        let failures = remote_cop_failures("memory_limiter");
        let request = fixture.send(1);
        let (status, body) = fixture.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), request)
                .await
                .unwrap()
                .unwrap()
        });
        assert_eq!(status, http::StatusCode::SERVICE_UNAVAILABLE);
        assert!(String::from_utf8_lossy(&body).contains("exceeding memory quota"));
        assert_eq!(remote_cop_failures("memory_limiter"), failures + 1.0);
        must_wait(
            || worker_gauge("tikv_worker_memory_limiter_current_used") == 0.0,
            5,
            || "failed request retained quota".to_owned(),
        );
        drop(guard);
        fixture.requests[0]
            .0
            .mut_context()
            .set_max_execution_duration_ms(30_000);
        let response = fixture.finish(fixture.send(1));
        assert!(
            response
                .get_exec_details_v2()
                .get_scan_detail_v2()
                .get_ia_remote_read_segment_count()
                > 0
        );
        assert_eq!(
            kvengine::metrics::ENGINE_IA_COP_WORKER_SYNC_READ_COUNTER.get(),
            sync_reads
        );
    }
}

#[rstest::rstest]
#[case::disk_off(false, WorkerSnapshot::Ia)]
#[case::disk_on(true, WorkerSnapshot::Ia)]
#[case::memory_off(false, WorkerSnapshot::IaMemory)]
#[case::memory_on(true, WorkerSnapshot::IaMemory)]
fn test_http_worker_prefetch_returns_first_segment_error(
    #[case] fairness: bool,
    #[case] storage: WorkerSnapshot,
) {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    };

    let fixture = WorkerHttpFixture::with_execution(fairness, storage, 2, 1, REQ_TYPE_DAG);
    let failing = OperationGate::new();
    let slow = OperationGate::new();
    let (fail_gate, slow_gate) = (failing.0.clone(), slow.0.clone());
    let prefetch = Arc::new(AtomicBool::new(false));
    let in_prefetch = prefetch.clone();
    let reads = AtomicUsize::new(0);
    let (started, started_rx) = mpsc::channel();
    let guards = FailpointGuard::new()
        .cfg_callback("worker_cop_before_prefetch", move || {
            prefetch.store(true, Ordering::SeqCst);
        })
        .cfg_callback("mock_s3_before_get_object", move || {
            if in_prefetch.load(Ordering::SeqCst) {
                let gate = if reads.fetch_add(1, Ordering::SeqCst) == 1 {
                    &fail_gate
                } else {
                    &slow_gate
                };
                let _ = started.send(());
                tokio::task::block_in_place(|| OperationGate::wait(gate));
            }
        });

    // Keep the first GET pending and return NoSuchKey for the second.
    let request = fixture.send_with_accept(1, true);
    for _ in 0..2 {
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    }
    let reserved = &*kvengine::metrics::ENGINE_IA_MEMORY_STORE_READ_RESERVED_BYTES;
    if storage == WorkerSnapshot::IaMemory {
        assert!(reserved.get() > 0);
    }
    let guards = guards.cfg("mock_s3_get_object_not_found", "1*return");
    failing.release();
    let (status, body) = fixture.runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), request)
            .await
            .expect("failed segment should return while another GET is pending")
            .unwrap()
    });
    assert_eq!(status, http::StatusCode::INTERNAL_SERVER_ERROR);
    let mut error = kvproto::coprocessor::Response::default();
    error.merge_from_bytes(&body).unwrap();
    assert!(!error.has_region_error(), "{:?}", error);
    assert!(
        error.get_other_error().contains("does not exist"),
        "{:?}",
        error
    );

    // Retry the same segments while the original mock GETs are still held.
    drop(guards);
    if storage == WorkerSnapshot::IaMemory {
        must_wait(
            || reserved.get() == 0,
            5,
            || "failed prefetch retained download reservations".to_owned(),
        );
    }
    let retry = fixture.finish(fixture.send(1));
    assert!(
        retry
            .get_exec_details_v2()
            .get_scan_detail_v2()
            .get_ia_remote_read_segment_count()
            > 0
    );
    slow.release();
}

#[test]
fn test_http_worker_cancel_during_prefetch_releases_resources_before_io_finishes() {
    check_http_worker_cancel_during_ia_read(false, REQ_TYPE_DAG, true);
}

#[test]
fn test_http_worker_deadline_during_prefetch_releases_resources_before_io_finishes() {
    for fairness in [false, true] {
        check_http_worker_cancel_during_ia_read(true, REQ_TYPE_DAG, fairness);
    }
}

fn check_http_worker_cancel_during_ia_read(deadline: bool, request_type: i64, fairness: bool) {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    };
    let storage = if fairness {
        WorkerSnapshot::Ia
    } else {
        WorkerSnapshot::IaMemory
    };
    let mut fixture = WorkerHttpFixture::with_execution(fairness, storage, 2, 1, request_type);
    if deadline {
        fixture.requests[0]
            .0
            .mut_context()
            .set_max_execution_duration_ms(3000);
    }
    let executing = Arc::new(AtomicBool::new(false));
    let in_execution = executing.clone();
    let gate = OperationGate::new();
    let paused = gate.0.clone();
    let (reading, reading_rx) = mpsc::channel();
    let (disconnected, disconnected_rx) = mpsc::channel();
    let phase = if request_type == REQ_TYPE_DAG {
        "worker_cop_before_prefetch"
    } else {
        "worker_cop_before_execute"
    };
    let _guard = FailpointGuard::new()
        .cfg_callback(phase, move || {
            executing.store(true, Ordering::SeqCst);
        })
        .cfg_callback("mock_s3_before_get_object", move || {
            if in_execution.load(Ordering::SeqCst) {
                let _ = reading.send(());
                tokio::task::block_in_place(|| OperationGate::wait(&paused));
            }
        })
        .cfg_callback("worker_cop_http_waiter_dropped", move || {
            let _ = disconnected.send(());
        });
    let cancelled = remote_cop_failures("cancelled");
    let process_errors = remote_cop_failures("process_error");
    let timeout_reason = if fairness {
        "process_timeout"
    } else {
        "prefetch_timeout"
    };
    let timeouts = remote_cop_failures(timeout_reason);
    let request = (!deadline).then(|| fixture.connect(1));
    let response = deadline.then(|| fixture.send(1));
    reading_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(
        worker_gauge("tikv_unified_read_pool_running_tasks"),
        if fairness { 1.0 } else { 0.0 }
    );
    assert!(worker_gauge("tikv_worker_memory_limiter_current_used") > 0.0);
    if storage == WorkerSnapshot::IaMemory {
        assert!(kvengine::metrics::ENGINE_IA_MEMORY_STORE_READ_RESERVED_BYTES.get() > 0);
    }
    if let Some(response) = response {
        let (status, body) = fixture.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), response)
                .await
                .unwrap()
                .unwrap()
        });
        assert_eq!(status, http::StatusCode::INTERNAL_SERVER_ERROR);
        assert!(String::from_utf8_lossy(&body).contains("DeadlineExceeded"));
        assert_eq!(remote_cop_failures(timeout_reason), timeouts + 1.0);
    } else {
        drop(request);
        disconnected_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        must_wait(
            || remote_cop_failures("cancelled") == cancelled + 1.0,
            5,
            || "disconnect was not counted as cancellation".to_owned(),
        );
    }
    must_wait(
        || worker_gauge("tikv_unified_read_pool_running_tasks") == 0.0,
        5,
        || "cancelled IA execution did not drain".to_owned(),
    );
    if storage == WorkerSnapshot::IaMemory {
        // Cached backing can remain, but cancelled prefetch must return all
        // download reservations while the mock response is still blocked.
        must_wait(
            || kvengine::metrics::ENGINE_IA_MEMORY_STORE_READ_RESERVED_BYTES.get() == 0,
            5,
            || "cancelled prefetch retained download reservations".to_owned(),
        );
    } else {
        assert_eq!(worker_gauge("tikv_worker_memory_limiter_current_used"), 0.0);
    }
    assert_eq!(remote_cop_failures("process_error"), process_errors);
    gate.release();
    fixture.requests[0]
        .0
        .mut_context()
        .set_max_execution_duration_ms(30_000);
    // Retrying the same files must not hang on a cancelled loading-segment
    // owner. Analyze's scan details prove that real IA reads completed.
    let response = fixture.finish(fixture.send(1));
    assert!(
        response
            .get_exec_details_v2()
            .get_scan_detail_v2()
            .get_ia_remote_read_segment_count()
            > 0
    );
}

#[test]
fn test_http_worker_admission_keeps_keyspaces_separate() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    };
    let fixture = WorkerHttpFixture::new(true, WorkerSnapshot::Memtable, 4);
    let gate = OperationGate::new();
    let paused = gate.0.clone();
    let entered_count = Arc::new(AtomicUsize::new(0));
    let observed = entered_count.clone();
    let (entered, entered_rx) = mpsc::channel();
    let _guard = FailpointGuard::new().cfg_callback("worker_cop_before_execute", move || {
        if observed.fetch_add(1, Ordering::SeqCst) < 2 {
            entered.send(()).unwrap();
            OperationGate::wait(&paused);
        }
    });
    let first = fixture.send(1);
    let second = fixture.send(1);
    for _ in 0..2 {
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    }
    // Keyspace 1 has filled its fair-pool admission. Keyspace 2 must still
    // execute, including repeated HTTP requests while keyspace 1 is held.
    for _ in 0..2 {
        let response = fixture.finish(fixture.send(2));
        assert!(
            response
                .get_exec_details_v2()
                .get_read_pool_task_details()
                .get_fair_queue_enabled()
        );
    }
    assert_eq!(entered_count.load(Ordering::SeqCst), 4);
    gate.release();
    fixture.finish(first);
    fixture.finish(second);
    for keyspace in ["1", "2"] {
        assert!(
            prometheus::gather()
                .iter()
                .filter(|family| family.get_name()
                    == "tikv_yatp_pool_keyspace_task_dispatch_wait_duration_seconds")
                .flat_map(|family| family.get_metric())
                .any(|metric| metric
                    .get_label()
                    .iter()
                    .any(|l| l.get_name() == "name" && l.get_value() == "cop-worker")
                    && metric
                        .get_label()
                        .iter()
                        .any(|l| l.get_name() == "keyspace_id" && l.get_value() == keyspace)
                    && metric.get_histogram().get_sample_count() > 0)
        );
    }
}
