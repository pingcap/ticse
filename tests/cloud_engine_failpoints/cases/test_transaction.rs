// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    assert_matches::assert_matches,
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

use bytes::Bytes;
use cloud_server::ASYNC_WRITE_CALLBACK_DROPPED_ERR_MSG;
use futures::executor::block_on;
use hyper::Method;
use kvproto::kvrpcpb::{self, Op};
use pd_client::PdClient;
use security::{RestfulClient, SecurityConfig, SecurityManager};
use test_cloud_server::{
    ServerCluster, alloc_node_id_vec,
    client::{ClusterClient, Error as ClientError, TxnMutations},
    try_wait,
    util::Mutation,
};
use test_pd_client::PdClientExt;
use tikv_util::config::ReadableDuration;

use crate::cases::{FailpointGuard, i_to_key};

#[test]
fn test_undetermined_write_err() {
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, _| {});
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();

    let mut mutation = Mutation::default();
    let k1 = i_to_key(1);
    mutation.set_op(Op::Put);
    mutation.set_key(k1.clone());
    mutation.set_value(b"v".to_vec());
    let primary_key = k1;
    let start_ts = client.get_ts();
    let mutations = vec![mutation];

    fail::cfg("applied_cb_return_undetermined_err", "return()").unwrap();
    let err = client
        .kv_prewrite(
            primary_key.to_vec().into(),
            None,
            TxnMutations::from_normal(mutations.clone()),
            start_ts,
        )
        .unwrap_err();
    assert_matches!(err, ClientError::RegionError(ref region_err) if {
        assert!(region_err.has_undetermined_result());
        assert_eq!(
            region_err.get_undetermined_result().get_message(),
            ASYNC_WRITE_CALLBACK_DROPPED_ERR_MSG,
        );
        true
    });
    fail::remove("applied_cb_return_undetermined_err");
}

#[test]
fn test_raftkv_early_error_report() {
    test_util::init_log_for_test();
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, _| {});
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();

    let mut mutation = Mutation::default();
    let k1 = i_to_key(1);
    mutation.set_op(Op::Put);
    mutation.set_key(k1.clone());
    mutation.set_value(b"v".to_vec());
    let primary_key = k1;
    let start_ts = client.get_ts();
    let mutations = vec![mutation];

    fail::cfg("raftkv_early_error_report", "return").unwrap();
    let prewrite_resp = client
        .kv_prewrite_single_region_without_retry(
            primary_key.to_vec().into(),
            None,
            TxnMutations::from_normal(mutations.clone()),
            start_ts,
        )
        .unwrap();
    assert!(prewrite_resp.has_region_error(), "{:?}", prewrite_resp);
    assert!(
        prewrite_resp.get_region_error().has_region_not_found(),
        "{:?}",
        prewrite_resp
    );
    fail::remove("raftkv_early_error_report");
}
#[test]
fn test_scheduler_shard_is_active() {
    let nodes = alloc_node_id_vec(3);
    let cluster = ServerCluster::new(nodes.clone(), |_, _| {});
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    fail::cfg("check_leader_peer_is_leader", "return(false)").unwrap();

    let mut mutation = Mutation::default();
    let k1 = i_to_key(1);
    mutation.set_op(Op::Put);
    mutation.set_key(k1.clone());
    mutation.set_value(b"v".to_vec());
    let primary_key = k1;
    let start_ts = client.get_ts();
    let mutations = vec![mutation];

    let prewrite_resp = client
        .kv_prewrite_single_region_without_retry(
            primary_key.to_vec().into(),
            None,
            TxnMutations::from_normal(mutations.clone()),
            start_ts,
        )
        .unwrap();
    let err = prewrite_resp.get_region_error();
    assert!(err.has_not_leader(), "{:?}", err);
    assert!(err.get_not_leader().has_leader(), "{:?}", err);
    assert!(err.get_not_leader().get_leader().get_id() > 0);
    fail::remove("check_leader_peer_is_leader");
}

fn scan_locks_in_range(
    client: &mut ClusterClient,
    start_key: &[u8],
    end_key: &[u8],
    max_ts: u64,
    limit: u32,
) -> Vec<kvrpcpb::LockInfo> {
    let region = client.get_region_by_key(start_key);
    let (mut region_meta, leader) = block_on(client.pd_client().get_region_leader_by_id(region.id))
        .unwrap()
        .unwrap();
    let mut ctx = client.new_rpc_ctx(region.id, start_key).unwrap();
    ctx.set_region_epoch(region_meta.take_region_epoch());
    ctx.set_peer(leader);
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

    let mut req = kvrpcpb::ScanLockRequest::default();
    req.set_context(ctx);
    req.set_start_key(start_key.to_vec());
    req.set_end_key(end_key.to_vec());
    req.set_max_version(max_ts);
    req.set_limit(limit);

    let mut resp = kv_client.kv_scan_lock(&req).unwrap();
    assert!(
        !resp.has_region_error() && !resp.has_error(),
        "resp {:?}",
        resp
    );
    resp.take_locks().into_vec()
}

fn send_async_region_resolve_lock(
    client: &mut ClusterClient,
    representative_key: &[u8],
    start_ts: u64,
    commit_ts: u64,
) {
    let region = client.get_region_by_key(representative_key);
    let (mut region_meta, leader) = block_on(client.pd_client().get_region_leader_by_id(region.id))
        .unwrap()
        .unwrap();
    let mut ctx = client.new_rpc_ctx(region.id, representative_key).unwrap();
    ctx.set_region_epoch(region_meta.take_region_epoch());
    ctx.set_peer(leader);
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

    let txn_info = kvrpcpb::TxnInfo {
        txn: start_ts,
        status: commit_ts,
        ..Default::default()
    };
    let mut req = kvrpcpb::ResolveLockRequest::default();
    req.set_context(ctx);
    req.set_is_async(true);
    req.set_txn_infos(vec![txn_info].into());

    let resp = kv_client.kv_resolve_lock(&req).unwrap();
    assert!(
        !resp.has_region_error() && !resp.has_error(),
        "resp {:?}",
        resp
    );
}

fn update_async_resolve_lock_batch_interval(status_addr: String, interval: &str) {
    let security_mgr = Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap());
    let rt = tokio::runtime::Runtime::new().unwrap();
    let change = HashMap::from([(
        "storage.scheduler-async-resolve-lock-batch-interval".to_owned(),
        interval.to_owned(),
    )]);
    rt.block_on(async move {
        RestfulClient::new("async-resolve-lock-config", vec![status_addr], security_mgr)
            .unwrap()
            .request(
                "config",
                Method::POST,
                Some(Bytes::from(serde_json::to_vec(&change).unwrap())),
            )
            .await
            .unwrap();
    });
}

#[test]
fn test_async_region_resolve_lock_online_batch_interval_update() {
    test_util::init_log_for_test();
    let node_id = 1;
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});
    assert_eq!(
        cluster
            .get_node_config(node_id)
            .storage
            .scheduler_async_resolve_lock_batch_interval,
        ReadableDuration::millis(500)
    );
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();

    update_async_resolve_lock_batch_interval(cluster.status_addr(node_id), "0s");
    let key = i_to_key(20);
    let value = b"async-resolve-fallback".to_vec();
    let start_ts = client.get_ts();
    let commit_ts = client.get_ts();
    let txn = TxnMutations::from_normal(vec![Mutation {
        key: key.clone().into(),
        value: value.clone().into(),
        op: Op::Put,
        ..Default::default()
    }]);
    client
        .kv_prewrite_with_retry(txn.primary(), None, txn, start_ts)
        .expect("kv_prewrite");

    let max_ts = client.get_ts().into_inner();
    assert_eq!(
        scan_locks_in_range(
            &mut client,
            key.as_slice(),
            i_to_key(21).as_slice(),
            max_ts,
            10,
        )
        .len(),
        1
    );

    let schedule_guard =
        FailpointGuard::new().cfg("before_async_batch_resolve_lock_schedule", "pause");
    send_async_region_resolve_lock(
        &mut client,
        &key,
        start_ts.into_inner(),
        commit_ts.into_inner(),
    );

    let max_ts = client.get_ts().into_inner();
    assert!(
        scan_locks_in_range(
            &mut client,
            key.as_slice(),
            i_to_key(21).as_slice(),
            max_ts,
            10,
        )
        .is_empty(),
        "async ResolveLock should synchronously clear the lock when async batching is disabled"
    );
    assert_eq!(
        client
            .get_key_version(&key, u64::MAX)
            .expect("get committed key should succeed"),
        Some(value)
    );
    drop(schedule_guard);

    update_async_resolve_lock_batch_interval(cluster.status_addr(node_id), "50ms");
    let key = i_to_key(21);
    let value = b"async-resolve-after-online-enable".to_vec();
    let start_ts = client.get_ts();
    let commit_ts = client.get_ts();
    let txn = TxnMutations::from_normal(vec![Mutation {
        key: key.clone().into(),
        value: value.clone().into(),
        op: Op::Put,
        ..Default::default()
    }]);
    client
        .kv_prewrite_with_retry(txn.primary(), None, txn, start_ts)
        .expect("kv_prewrite");

    let max_ts = client.get_ts().into_inner();
    assert_eq!(
        scan_locks_in_range(
            &mut client,
            key.as_slice(),
            i_to_key(22).as_slice(),
            max_ts,
            10,
        )
        .len(),
        1
    );

    let schedule_guard =
        FailpointGuard::new().cfg("before_async_batch_resolve_lock_schedule", "pause");
    send_async_region_resolve_lock(
        &mut client,
        &key,
        start_ts.into_inner(),
        commit_ts.into_inner(),
    );
    let max_ts = client.get_ts().into_inner();
    assert_eq!(
        scan_locks_in_range(
            &mut client,
            key.as_slice(),
            i_to_key(22).as_slice(),
            max_ts,
            10,
        )
        .len(),
        1,
        "async ResolveLock should stay pending while async scheduling is paused"
    );
    drop(schedule_guard);
    assert!(
        try_wait(
            || {
                let mut check_client = cluster.new_client();
                let max_ts = check_client.get_ts().into_inner();
                scan_locks_in_range(
                    &mut check_client,
                    key.as_slice(),
                    i_to_key(22).as_slice(),
                    max_ts,
                    10,
                )
                .is_empty()
            },
            10
        ),
        "async ResolveLock should clear the lock after async scheduling resumes"
    );
    assert_eq!(
        client
            .get_key_version(&key, u64::MAX)
            .expect("get committed key should succeed"),
        Some(value)
    );

    cluster.stop();
}

#[test]
fn test_async_region_resolve_lock_retries_after_leader_change() {
    test_util::init_log_for_test();
    let nodes = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(nodes, |_, _| {});
    for config in cluster.get_node_configs().values() {
        assert_eq!(
            config.storage.scheduler_async_resolve_lock_batch_interval,
            ReadableDuration::millis(500)
        );
    }
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();
    pd_client.disable_default_operator();
    let mut client = cluster.new_client();

    // Create a real prewrite lock so the background worker resolves the lock
    // through the same scan-and-resolve path used in production.
    let key = i_to_key(20);
    let value = b"async-resolve-leader-change".to_vec();
    let start_ts = client.get_ts();
    let commit_ts = client.get_ts();
    let txn = TxnMutations::from_normal(vec![Mutation {
        key: key.clone().into(),
        value: value.clone().into(),
        op: Op::Put,
        ..Default::default()
    }]);
    client
        .kv_prewrite_with_retry(txn.primary(), None, txn, start_ts)
        .expect("kv_prewrite");
    let max_ts = client.get_ts().into_inner();
    assert_eq!(
        scan_locks_in_range(
            &mut client,
            key.as_slice(),
            i_to_key(21).as_slice(),
            max_ts,
            10,
        )
        .len(),
        1
    );

    let region = client.get_region_by_key(&key);
    let (_, old_leader) = block_on(pd_client.get_region_leader_by_id(region.id))
        .unwrap()
        .unwrap();
    let new_leader = region
        .peers
        .iter()
        .find(|peer| peer.get_id() != old_leader.get_id())
        .unwrap()
        .clone();

    // Pause after the request is queued in the original leader's background worker,
    // then transfer the leader before the worker schedules the actual resolve
    // command.
    let stale_task_failed = Arc::new(AtomicBool::new(false));
    let stale_task_failed_clone = stale_task_failed.clone();
    let _stale_task_failed_guard = FailpointGuard::new().cfg_callback(
        "async_batch_resolve_lock_background_task_failed",
        move || stale_task_failed_clone.store(true, Ordering::SeqCst),
    );
    let schedule_guard =
        FailpointGuard::new().cfg("before_async_batch_resolve_lock_schedule", "pause");
    send_async_region_resolve_lock(
        &mut client,
        &key,
        start_ts.into_inner(),
        commit_ts.into_inner(),
    );
    thread::sleep(Duration::from_secs(1));

    pd_client.must_transfer_leader(region.id, new_leader);
    drop(schedule_guard);

    // Wait until the stale leader task has actually observed the region error,
    // then verify it did not resolve the lock under an outdated leader context.
    assert!(
        try_wait(|| stale_task_failed.load(Ordering::SeqCst), 10),
        "the stale-leader background resolve should fail before retry"
    );
    let max_ts = client.get_ts().into_inner();
    assert_eq!(
        scan_locks_in_range(
            &mut client,
            key.as_slice(),
            i_to_key(21).as_slice(),
            max_ts,
            10,
        )
        .len(),
        1,
        "the stale-leader background resolve should not clear the lock"
    );

    // A later async resolve request against the new leader should still be able to
    // schedule a fresh background task and finish the transaction.
    let mut retry_client = cluster.new_client();
    send_async_region_resolve_lock(
        &mut retry_client,
        &key,
        start_ts.into_inner(),
        commit_ts.into_inner(),
    );
    assert!(
        try_wait(
            || {
                let mut check_client = cluster.new_client();
                let max_ts = check_client.get_ts().into_inner();
                scan_locks_in_range(
                    &mut check_client,
                    key.as_slice(),
                    i_to_key(21).as_slice(),
                    max_ts,
                    10,
                )
                .is_empty()
            },
            10
        ),
        "retry on the new leader should clear the lock"
    );
    assert_eq!(
        retry_client
            .get_key_version(&key, u64::MAX)
            .expect("get committed key should succeed"),
        Some(value)
    );

    cluster.stop();
}
