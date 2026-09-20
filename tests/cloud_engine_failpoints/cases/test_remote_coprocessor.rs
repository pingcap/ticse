// Copyright 2026 PingCAP, Inc.

use std::{sync::Mutex, thread::sleep, time::Duration};

use api_version::ApiV2;
use kvengine::WRITE_CF;
use kvproto::coprocessor::KeyRange;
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
use tikv::coprocessor::REQ_TYPE_DAG;
use tikv_util::config::ReadableSize;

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
    let send = |timeout_ms| {
        let mut request = request.clone();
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
    // A full keyspace returns retryable HTTP 503 without entering execution.
    let (parts, body) = runtime.block_on(send(30_000));
    assert_eq!(
        parts.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{}",
        String::from_utf8_lossy(&body)
    );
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
    drop(stream);
    must_wait(
        || gauge("tikv_worker_remote_cop_processing_requests_counter") == 0.0,
        5,
        || "HTTP disconnect did not cancel the handler".to_string(),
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
    assert_eq!(runtime.block_on(send(30_000)).0.status, StatusCode::OK);
    cluster.stop();
}
