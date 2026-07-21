// Copyright 2026 PingCAP, Inc.

use std::{
    sync::Mutex,
    thread::sleep,
    time::{Duration, Instant},
};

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
fn remote_cop_request_with_prefetch_failure() -> kvproto::coprocessor::Response {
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
    cluster.start_tikv_workers(worker_ids, TikvWorkerOptions::default());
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
    // Compact to L1+: the remote-offload gate estimates request blocks from
    // L1+ tables only and skips L0. Wait for the flush first, or the manual
    // major compaction sees no tables and skips.
    let kvengine = cluster.get_kvengine(node_id);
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
    request_major_compaction(dfs.get_runtime(), pd_client.as_ref(), KEYSPACE_ID);
    // [DIAG] Wait for the L1+ IA SST (needed so the worker snapshot is async and
    // the prefetch failpoint fires). Dump full shard state periodically and on
    // timeout to pin whether the major compaction is missing / stuck mid-run /
    // stats-invisible when it flakes under CI load.
    let l1_present = || {
        kvengine.get_all_shard_stats().iter().any(|stats| {
            stats.keyspace == KEYSPACE_ID
                && stats.cfs[WRITE_CF].levels.iter().any(|l| l.num_tables > 0)
        })
    };
    let dump = || {
        kvengine
            .get_all_shard_stats()
            .iter()
            .filter(|s| s.keyspace == KEYSPACE_ID)
            .map(|s| {
                let sh = kvengine.get_shard(s.id);
                let pending = sh.as_ref().map(|sh| sh.has_pending_manual_major_compaction());
                let ready = sh.as_ref().map(|sh| sh.ready_to_compact());
                let init_flushed = sh.as_ref().map(|sh| sh.get_initial_flushed());
                let unconv_l0s = sh.as_ref().map(|sh| sh.has_unconverted_l0s());
                format!(
                    "shard(id={} active={} compacting={} flushed={} l0={} score={:.2} wcf_levels={:?} pending_manual={:?} ready={:?} init_flushed={:?} unconv_l0s={:?})",
                    s.id,
                    s.active,
                    s.compacting,
                    s.flushed,
                    s.l0_table_count,
                    s.compaction_score,
                    s.cfs[WRITE_CF].levels.iter().map(|l| l.num_tables).collect::<Vec<_>>(),
                    pending,
                    ready,
                    init_flushed,
                    unconv_l0s,
                )
            })
            .collect::<Vec<_>>()
            .join(" | ")
    };
    let wait_start = Instant::now();
    let mut last_log = Instant::now();
    while !l1_present() {
        let elapsed = wait_start.elapsed();
        if elapsed >= Duration::from_secs(120) {
            eprintln!(
                "DIAG L1_TIMEOUT after {}s stats=[{}]",
                elapsed.as_secs(),
                dump()
            );
            panic!("no L1+ table for the keyspace after major compaction");
        }
        if last_log.elapsed() >= Duration::from_secs(5) {
            eprintln!("DIAG L1_WAIT {}s stats=[{}]", elapsed.as_secs(), dump());
            last_log = Instant::now();
        }
        sleep(Duration::from_millis(200));
    }
    eprintln!(
        "DIAG L1_OK after {}ms stats=[{}]",
        wait_start.elapsed().as_millis(),
        dump()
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
    let resp = remote_cop_request_with_prefetch_failure();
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
    let resp = remote_cop_request_with_prefetch_failure();
    assert!(!resp.has_region_error(), "{:?}", resp);
    assert!(
        resp.get_other_error()
            .contains("injected prefetch segments failure"),
        "expected the injected error detail, got {:?}",
        resp
    );
}

// [DIAG] Run the flake-prone scenario many times in one CI job so a single run
// gives many independent attempts and timing samples. The helper prints each
// attempt's L1 wait (DIAG L1_OK / L1_WAIT) and, on a stall, dumps shard state
// and panics at 120s. Remove with the DIAG logging once the root cause is
// found.
#[test]
fn test_remote_cop_prefetch_diag_stress() {
    let _guard = FailpointGuard::new().cfg("prefetch_ia_remote_segments_err", "return(other)");
    for i in 0..40 {
        eprintln!("DIAG STRESS iter={}", i);
        let _ = remote_cop_request_with_prefetch_failure();
    }
}
