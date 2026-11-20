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

// Prepare an L1-backed request for worker prefetch and execution failures.
fn remote_cop_request(memory_store: bool) -> kvproto::coprocessor::Response {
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
    let mut worker_options = TikvWorkerOptions::default();
    if memory_store {
        worker_options.ia_segment_store = cloud_worker::IaSegmentStore::Memory;
        worker_options.ia_segment_size = 4096;
    }
    cluster.start_tikv_workers(worker_ids, worker_options);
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
    req.set_ranges(vec![key_range.clone()].into());
    let resp = if memory_store {
        let shard = kvengine
            .get_shard(client.get_region_id(key_range.get_start()))
            .unwrap();
        let class: schema::schema::StorageClassSpec = schema::schema::StorageClass::Ia.into();
        shard.set_property(kvengine::STORAGE_CLASS_KEY, &class.marshal());
        let (mem, snap, context) = client
            .get_memtable_snapshot(None, req.get_start_ts(), vec![key_range])
            .unwrap();
        req.set_context(context);
        req.mut_context().set_keyspace_id(KEYSPACE_ID);
        req.mut_context()
            .set_api_version(kvproto::kvrpcpb::ApiVersion::V2);
        req.mut_context().set_max_execution_duration_ms(30_000);
        // Analyze reads cold SST blocks during execution without DAG prefetch.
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
        req.set_tp(tikv::coprocessor::REQ_TYPE_ANALYZE);
        req.set_data(analyze.write_to_bytes().unwrap());
        let body = tikv::coprocessor::remote_dispatcher::encode_remote_cop_request(
            &req.write_to_bytes().unwrap(),
            &mem,
            &snap,
        );
        let url = format!("http://{}/coprocessor", cluster.tikv_worker_endpoints()[0]);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let send = || async {
            let response = hyper::Client::new()
                .request(
                    http::Request::post(&url)
                        .body(hyper::Body::from(body.clone()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let (parts, body) = response.into_parts();
            (parts.status, hyper::body::to_bytes(body).await.unwrap())
        };
        // RSS rejection happens before decoding and has one unknown outcome.
        let unknown_failures = || {
            prometheus::gather()
                .iter()
                .filter(|f| f.get_name() == "tikv_worker_remote_cop_requests_total")
                .flat_map(|f| f.get_metric())
                .filter(|m| {
                    m.get_label().iter().all(|l| match l.get_name() {
                        "request_type" => l.get_value() == "unknown",
                        "outcome" => l.get_value() == "failure",
                        _ => true,
                    })
                })
                .map(|m| m.get_counter().get_value())
                .sum::<f64>()
        };
        let failures = unknown_failures();
        let pressure = FailpointGuard::new().cfg("worker_cop_memory_pressure", "return");
        let (status, data) = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), send())
                .await
                .unwrap()
        });
        assert_eq!(status, http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(&data[..], b"worker memory usage reached high water");
        assert_eq!(unknown_failures(), failures + 1.0);
        drop(pressure);

        // Exhaust the actual shared quota after snapshot preparation. The worker
        // must release it and return 503 promptly, then accept the same request.
        let guard = FailpointGuard::new()
            .cfg("ia_memory_reserve_full", "off")
            .cfg_callback("worker_cop_before_execute", || {
                fail::cfg("ia_memory_reserve_full", "return").unwrap();
            });
        let (status, body) = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), send())
                .await
                .unwrap()
        });
        assert_eq!(status, http::StatusCode::SERVICE_UNAVAILABLE);
        assert!(String::from_utf8_lossy(&body).contains("exceeding memory quota"));
        must_wait(
            || {
                prometheus::gather()
                    .iter()
                    .filter(|f| f.get_name() == "tikv_worker_memory_limiter_current_used")
                    .flat_map(|f| f.get_metric())
                    .map(|m| m.get_gauge().get_value())
                    .sum::<f64>()
                    == 0.0
            },
            5,
            || "failed request retained quota".to_owned(),
        );
        drop(guard);
        let (status, body) = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), send())
                .await
                .unwrap()
        });
        assert_eq!(status, http::StatusCode::OK);
        protobuf::parse_from_bytes(&body).unwrap()
    } else {
        client.simple_cop_request(req)
    };
    cluster.stop();
    resp
}

// A prefetch timeout on the worker must reach the client as a retryable
// server_is_busy region error, not a non-retryable other_error (issue #5608).
#[test]
fn test_remote_cop_prefetch_timeout_returns_server_is_busy() {
    let _guard = FailpointGuard::new().cfg("prefetch_ia_remote_segments_err", "return(deadline)");
    let resp = remote_cop_request(false);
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
    let resp = remote_cop_request(false);
    assert!(!resp.has_region_error(), "{:?}", resp);
    assert!(
        resp.get_other_error()
            .contains("injected prefetch segments failure"),
        "expected the injected error detail, got {:?}",
        resp
    );
}

#[test]
fn test_http_worker_memory_exhaustion_releases_loading_state() {
    let resp = remote_cop_request(true);
    assert!(!resp.has_region_error(), "{:?}", resp);
    assert!(resp.get_other_error().is_empty(), "{:?}", resp);
    assert!(
        resp.get_exec_details_v2()
            .get_scan_detail_v2()
            .get_ia_remote_read_segment_count()
            > 0
    );
}
