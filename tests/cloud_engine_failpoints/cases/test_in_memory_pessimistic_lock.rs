// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{thread, time::Duration};

use kvproto::kvrpcpb::{self, Op};
use test_cloud_server::cluster::ServerCluster;
use tikv_util::info;
use txn_types::{Key, PessimisticLock};

use super::*;

#[test]
fn test_merge_with_concurrent_pessimistic_locking() {
    test_util::init_log_for_test();

    let cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    cluster.get_pd_client().disable_default_operator();

    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Create two adjacent regions.
    let left_key = i_to_key(10);
    let right_key = i_to_key(30);
    client.put_kv([10, 30], i_to_key, i_to_val);
    client.split(&i_to_key(20));
    cluster.wait_keys_split(&left_key, &right_key);

    client.clear_region_cache();
    let node_ids = cluster.get_nodes();
    let store_ids = node_ids
        .iter()
        .map(|&n| cluster.get_store_id(n))
        .collect::<Vec<_>>();
    let left = client.get_region_by_key(&left_key);
    let right = client.get_region_by_key(&right_key);

    // The leaders of source and target regions don't need to be on the same store.
    cluster.transfer_leader(
        left.id,
        left.peers
            .iter()
            .find(|p| p.store_id == store_ids[0])
            .cloned()
            .unwrap(),
    );
    cluster.transfer_leader(
        right.id,
        right
            .peers
            .iter()
            .find(|p| p.store_id == store_ids[1])
            .cloned()
            .unwrap(),
    );

    info!("left region: {:?}, right region: {:?}", left.id, right.id);

    // Inject a pessimistic lock into the left region so merge will propose locks.
    // let lock_key = i_to_key(10);
    let lock = PessimisticLock {
        primary: i_to_key(0).into_boxed_slice(),
        start_ts: 10.into(),
        ttl: 3000,
        for_update_ts: 20.into(),
        min_commit_ts: 30.into(),
        last_change_ts: 15.into(),
        versions_to_last_change: 3,
    };
    let txn_ext = cluster.get_txn_ext(left.id).unwrap();
    txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![
            (Key::from_raw(&i_to_key(0)), lock.clone()),
            (Key::from_raw(&i_to_key(1)), lock),
        ])
        .unwrap();

    let before_propose_locks_fp = "before_propose_locks_before_prepare_merge";
    fail::cfg(before_propose_locks_fp, "pause").unwrap();

    // 1. Locking before proposing pessimistic locks in the source region can
    // succeed.
    client.clear_region_cache();
    let ctx = client.new_rpc_ctx(left.id, &left_key).unwrap();
    let raw_client = client.get_kv_client(ctx.get_peer().get_store_id());
    let mut mutation = kvrpcpb::Mutation::default();
    mutation.set_op(Op::PessimisticLock);
    mutation.set_key(left_key.clone());
    let mut req = kvrpcpb::PessimisticLockRequest::default();
    req.set_context(ctx.clone());
    req.set_mutations(vec![mutation].into());
    req.set_start_version(10);
    req.set_for_update_ts(10);
    req.set_primary_lock(left_key.clone());
    fail::cfg("txn_before_process_write", "pause").unwrap();
    let res = thread::spawn(move || raw_client.kv_pessimistic_lock(&req).unwrap());
    thread::sleep(Duration::from_millis(150));
    client.pd_client.merge_region(left.id, right.id);
    thread::sleep(Duration::from_millis(150));
    fail::remove("txn_before_process_write");
    let resp = res.join().unwrap();
    assert!(!resp.has_region_error(), "{:?}", resp);
    fail::remove(before_propose_locks_fp);

    // 2. After locks are proposed, later pessimistic lock request should fail.
    let ctx = client.new_rpc_ctx(left.id, &i_to_key(11)).unwrap();
    let mid_key = i_to_key(11);
    let raw_client = client.get_kv_client(ctx.get_peer().get_store_id());
    let mut mutation = kvrpcpb::Mutation::default();
    mutation.set_op(Op::PessimisticLock);
    mutation.set_key(mid_key.clone());
    let mut req = kvrpcpb::PessimisticLockRequest::default();
    req.set_context(ctx);
    req.set_mutations(vec![mutation].into());
    req.set_start_version(10);
    req.set_for_update_ts(10);
    req.set_primary_lock(mid_key);
    fail::cfg("txn_before_process_write", "pause").unwrap();
    let lock_handle = thread::spawn(move || raw_client.kv_pessimistic_lock(&req).unwrap());
    thread::sleep(Duration::from_millis(200));
    fail::remove("txn_before_process_write");
    let resp = lock_handle.join().unwrap();
    assert!(resp.has_region_error(), "{:?}", resp);
}
