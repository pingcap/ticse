// Copyright 2026 PingCAP, Inc.

use std::{path::Path, thread, time::Duration};

use api_version::ApiV2;
use bytes::Bytes;
use futures::executor::block_on;
use kvengine::txn_chunk_manager::parse_txn_chunk_id;
use kvproto::kvrpcpb::{
    self, PessimisticRollbackRequest, PessimisticRollbackResponse, ResolveLockRequest,
    ResolveLockResponse,
};
use rfstore::store::test_util::assert_stale_prepare_txn_file_result_is_ignored_after_registration;
use security::SecurityConfig;
use test_cloud_server::{
    ServerClusterBuilder, TikvWorkerOptions, alloc_node_id_vec,
    client::{ClusterClient, ClusterClientOptions, RequestOptions, TxnMutations, TxnWriteMethod},
    oss::prepare_dfs,
    util::Mutation,
};
use test_pd_client::PdWrapper;
use tikv::storage::pause_next_kv_get_after_snapshot;
use tikv_util::time::Instant;
use txn_types::TimeStamp;

use crate::cases::cfg_notify_once;

const KEYSPACE_ID: u32 = 1;

#[test]
fn test_stale_prepare_txn_file_result_is_ignored_after_registration() {
    test_util::init_log_for_test();
    assert_stale_prepare_txn_file_result_is_ignored_after_registration();
}

#[test]
fn test_txn_file_resolve_lock_retries_after_stale_missing_snapshot() {
    test_util::init_log_for_test();

    let before_schedule_fp = "txn::before_schedule_txn_file_cmd";

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("txn_file_stale_resolve");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let mut cluster = ServerClusterBuilder::new(alloc_node_id_vec(1), |_, conf| {
        conf.dfs = dfs_config.clone();
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    client.split_keyspace(KEYSPACE_ID);

    let key = txn_file_key(0);
    let value = b"txn-file-stale-resolve-lock".to_vec();
    let start_ts = client.get_ts();
    let commit_ts = client.get_ts();

    let (rx, _before_schedule_guard) = cfg_notify_once(before_schedule_fp);
    let mut stale_resolve_client = cluster.new_client();
    let resolve_key = key.clone();
    let h = thread::spawn(move || {
        send_txn_file_resolve_lock(&mut stale_resolve_client, &resolve_key, start_ts, commit_ts)
    });

    let tx = rx.blocking_recv().unwrap();

    prewrite_txn_file_put(&mut client, key.clone(), value.clone(), start_ts);
    assert_ne!(
        get_key_without_resolving_locks(&mut client, &key),
        Some(value.clone()),
        "prewritten txn-file lock should block reads before resolve"
    );

    tx.send(()).unwrap();
    let resp = h.join().unwrap();
    assert!(
        resp.has_region_error() && resp.get_region_error().has_stale_command(),
        "resp {:?}",
        resp
    );
    assert_ne!(
        get_key_without_resolving_locks(&mut client, &key),
        Some(value.clone()),
        "stale resolve lock must not commit the txn-file lock"
    );

    let resp = send_txn_file_resolve_lock(&mut client, &key, start_ts, commit_ts);
    assert!(
        !resp.has_region_error() && !resp.has_error(),
        "resp {:?}",
        resp
    );
    assert_eq!(client.get_key_version(&key, u64::MAX).unwrap(), Some(value));

    fail::remove(before_schedule_fp);
    cluster.stop();
    oss.shutdown();
}

#[test]
fn test_txn_file_latch_returns_data_is_not_ready_after_retired_chunk_unlinked() {
    test_util::init_log_for_test();

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("txn_file_expired_latch");
    let pd_wrapper = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let nodes = alloc_node_id_vec(1);
    let node_id = nodes[0];
    let mut cluster = ServerClusterBuilder::new(nodes, |_, conf| {
        conf.dfs = dfs_config.clone();
    })
    .pd(pd_wrapper)
    .build();
    cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client_opt(ClusterClientOptions {
        txn_file_max_chunk_size: Some(1024),
        ..Default::default()
    });
    client.split_keyspace(KEYSPACE_ID);

    let key = txn_file_key(1);
    let value = b"txn-file-expired-latch".to_vec();
    let start_ts = client.get_ts();
    let commit_ts = client.get_ts();
    prewrite_txn_file_put(&mut client, key.clone(), value.clone(), start_ts);

    let config = cluster.get_node_config(node_id);
    let mut local_dirs = vec![Path::new(&config.storage.data_dir).join("db")];
    local_dirs.extend(
        config
            .kvengine
            .extra_dirs
            .iter()
            .map(Path::new)
            .map(Path::to_path_buf),
    );
    let chunk_ids = local_dirs
        .into_iter()
        .filter_map(|dir| std::fs::read_dir(dir.join("txn")).ok())
        .flatten()
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| parse_txn_chunk_id(entry.file_name().to_str().unwrap()))
        .collect::<Vec<_>>();
    assert!(
        !chunk_ids.is_empty(),
        "txn-file prewrite created no local chunks"
    );

    let (before_schedule, _before_schedule_guard) =
        cfg_notify_once("txn::before_schedule_txn_file_cmd");
    let mut stale_client = cluster.new_client();
    let stale_key = key.clone();
    let stale_resolve = thread::spawn(move || {
        send_txn_file_resolve_lock(&mut stale_client, &stale_key, start_ts, commit_ts)
    });
    let resume_schedule = before_schedule
        .blocking_recv()
        .expect("old resolve did not retain its txn-file snapshot");

    let replacement = send_txn_file_resolve_lock(&mut client, &key, start_ts, commit_ts);
    assert!(
        !replacement.has_region_error() && !replacement.has_error(),
        "replacement resolve failed: {:?}",
        replacement
    );
    assert_eq!(
        client.get_key_version(&key, u64::MAX).unwrap(),
        Some(value.clone())
    );

    let region_id = client.get_region_id(&key);
    cluster.flush_memtable(region_id).unwrap();
    assert!(
        cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)),
        "replacement state containing the committed value was not flushed"
    );

    let (acquired, _acquired_guard) = cfg_notify_once("txn_scheduler_acquire_success");
    resume_schedule.send(()).unwrap();
    let resume_acquired = acquired
        .blocking_recv()
        .expect("stale txn-file command did not acquire the region latch");

    let (fresh_entered_rx, resume_fresh) = pause_next_kv_get_after_snapshot(region_id);
    let mut fresh_client = cluster.new_client();
    let fresh_key = key.clone();
    let fresh_read =
        thread::spawn(move || fresh_client.get_key_version(&fresh_key, u64::MAX).unwrap());
    fresh_entered_rx
        .blocking_recv()
        .expect("fresh get did not retain the replacement snapshot");

    let manager = cluster.get_kvengine(node_id).get_txn_chunk_manager();
    for chunk_id in chunk_ids {
        manager.unsafe_remove(chunk_id);
    }

    let rollback_ts = client.get_ts();
    let response = send_pessimistic_rollback(&mut client, &key, rollback_ts);
    assert!(response.has_region_error(), "response {:?}", response);
    let region_error = response.get_region_error();
    assert!(
        region_error.has_data_is_not_ready(),
        "response {:?}",
        response
    );
    let expired = region_error.get_data_is_not_ready();
    assert_eq!(expired.get_region_id(), region_id);
    assert_eq!(expired.get_peer_id(), 0);
    assert_eq!(expired.get_safe_ts(), 0);

    resume_acquired.send(()).unwrap();
    let stale_response = stale_resolve.join().unwrap();
    assert!(
        stale_response.has_region_error() && stale_response.get_region_error().has_stale_command(),
        "stale response {:?}",
        stale_response
    );
    resume_fresh.send(()).unwrap();
    assert_eq!(fresh_read.join().unwrap(), Some(value));

    cluster.stop();
    oss.shutdown();
}

fn prewrite_txn_file_put(
    client: &mut ClusterClient,
    key: Vec<u8>,
    value: Vec<u8>,
    start_ts: TimeStamp,
) {
    let txn_muts = block_on(TxnMutations::build(
        vec![Mutation {
            key: Bytes::from(key.clone()),
            value: Bytes::from(value),
            op: kvrpcpb::Op::Put,
            ..Default::default()
        }],
        vec![],
        TxnWriteMethod::FileBased,
        client.txn_file_helper(),
    ))
    .unwrap();
    client
        .kv_prewrite(txn_muts.primary(), None, txn_muts, start_ts)
        .unwrap();
}

fn send_txn_file_resolve_lock(
    client: &mut ClusterClient,
    key: &[u8],
    start_ts: TimeStamp,
    commit_ts: TimeStamp,
) -> ResolveLockResponse {
    let region = client.get_region_by_key(key);
    let ctx = client.new_rpc_ctx(region.id, key).unwrap();
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

    let mut txn_info = kvrpcpb::TxnInfo::default();
    txn_info.set_txn(start_ts.into_inner());
    txn_info.set_status(commit_ts.into_inner());
    txn_info.set_is_txn_file(true);

    let mut req = ResolveLockRequest::new();
    req.set_context(ctx);
    req.set_txn_infos(vec![txn_info].into());
    kv_client.kv_resolve_lock(&req).unwrap()
}

fn send_pessimistic_rollback(
    client: &mut ClusterClient,
    key: &[u8],
    start_ts: TimeStamp,
) -> PessimisticRollbackResponse {
    let region_id = client.get_region_id(key);
    let ctx = client.new_rpc_ctx(region_id, key).unwrap();
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());
    let mut req = PessimisticRollbackRequest::default();
    req.set_context(ctx);
    req.set_keys(vec![key.to_vec()].into());
    req.set_start_version(start_ts.into_inner());
    req.set_for_update_ts(start_ts.into_inner());
    kv_client.kv_pessimistic_rollback(&req).unwrap()
}

fn get_key_without_resolving_locks(client: &mut ClusterClient, key: &[u8]) -> Option<Vec<u8>> {
    client
        .get_key_version_opt(
            key,
            u64::MAX,
            Instant::now(),
            &RequestOptions::no_resolve_lock(),
        )
        .unwrap()
        .0
}

fn txn_file_key(i: usize) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    key.extend(format!("txn_file_key_{i:08}").into_bytes());
    key
}
