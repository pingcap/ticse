// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::mpsc::channel, thread, time::Duration};

use kvproto::kvrpcpb::{self, Op};
use raftstore::store::LocksStatus;
use test_cloud_server::{cluster::ServerCluster, util::scan_locks_from_storage};
use test_pd_client::PdClientExt;
use tikv_util::{config::ReadableDuration, defer, info};
use txn_types::{Key, PessimisticLock};

use super::*;

fn must_unlocked(client: &mut test_cloud_server::client::ClusterClient, key: &[u8]) {
    if let Some(info) = client
        .kv_get_mvcc_by_key(key)
        .expect("kv_get_mvcc_by_key failed")
    {
        assert!(
            !info.has_lock(),
            "key should be unlocked but has lock: key={:?} lock={:?}",
            key,
            info.get_lock()
        );
    }
}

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

#[test]
fn test_merge_pessimistic_locks_with_concurrent_prewrite() {
    test_util::init_log_for_test();

    let cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
        // Adjust these raft tick & lease related configs to default to avoid unexpected
        // leader transferring during the test while not making the test execution
        // too long.
        cfg.raft_store.merge_check_tick_interval = ReadableDuration::millis(100);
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

    let txn_ext = cluster.get_txn_ext(left.id).unwrap();
    let lock = PessimisticLock {
        primary: i_to_key(0).into_boxed_slice(),
        start_ts: 10.into(),
        ttl: 3000,
        for_update_ts: 20.into(),
        min_commit_ts: 30.into(),
        last_change_ts: 15.into(),
        versions_to_last_change: 3,
    };
    txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![
            (Key::from_raw(&i_to_key(0)), lock.clone()),
            (Key::from_raw(&i_to_key(1)), lock),
        ])
        .unwrap();

    client.clear_region_cache();

    let mut mutation = kvrpcpb::Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(i_to_key(0));
    mutation.set_value(b"v".to_vec());
    let mut req = kvrpcpb::PrewriteRequest::default();
    let ctx = client.new_rpc_ctx(left.id, &i_to_key(0)).unwrap();
    let store_id = ctx.get_peer().get_store_id();
    req.set_context(ctx);
    req.set_mutations(vec![mutation].into());
    req.set_pessimistic_actions(vec![
        kvrpcpb::PrewriteRequestPessimisticAction::DoPessimisticCheck,
    ]);
    req.set_start_version(10);
    req.set_for_update_ts(40);
    req.set_primary_lock(i_to_key(0));

    // First, pause apply and prewrite. But before that, we have to wait for
    // applying initial_flush. Otherwise, merging will be blocked unexpectedly.
    {
        let mut all_initial_flusehd = false;
        'retry: for _ in 0..20 {
            for &region_id in &[left.id, right.id] {
                for &node_id in &node_ids {
                    if !cluster
                        .get_kvengine(node_id)
                        .get_shard(region_id)
                        .unwrap()
                        .get_initial_flushed()
                    {
                        thread::sleep(Duration::from_millis(100));
                        continue 'retry;
                    }
                }
            }
            all_initial_flusehd = true;
            break;
        }
        if !all_initial_flusehd {
            panic!("failed to wait for initial flushed");
        }
    }
    let on_handle_apply_fp = "rfstore_on_handle_apply";
    fail::cfg(on_handle_apply_fp, "pause").unwrap();
    let req2 = req.clone();
    let raw_client = client.get_kv_client(store_id);
    let resp = thread::spawn(move || raw_client.kv_prewrite(&req2).unwrap());
    thread::sleep(Duration::from_millis(300));

    // Then, start merging. PrepareMerge should wait until prewrite is done.
    client.pd_client.merge_region(left.id, right.id);
    thread::sleep(Duration::from_millis(300));
    assert!(
        !resp.is_finished(),
        "unexpected resp: {:?}",
        resp.join().unwrap()
    );
    assert!(txn_ext.pessimistic_locks.read().is_writable());

    // But a later prewrite request should fail because we have already banned all
    // later proposals.
    req.mut_mutations()[0].set_key(i_to_key(1));
    let raw_client = client.get_kv_client(store_id);
    let resp2 = thread::spawn(move || raw_client.kv_prewrite(&req).unwrap());
    thread::sleep(Duration::from_millis(200));

    fail::remove(on_handle_apply_fp);
    let resp = resp.join().unwrap();
    assert!(
        !resp.has_region_error(),
        "unexpected region error: {:?}",
        resp
    );

    let resp2 = resp2.join().unwrap();
    assert!(
        resp2.has_region_error(),
        "region error expected but not preset, resp: {:?}",
        resp2
    );
}

#[test]
fn test_merge_pessimistic_locks_propose_fail() {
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

    cluster.transfer_leader(
        left.id,
        left.peers
            .iter()
            .find(|p| p.store_id == store_ids[0])
            .cloned()
            .unwrap(),
    );

    // Sending a TransferLeaeder message to make left region fail to propose.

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
        .insert(vec![(Key::from_raw(&i_to_key(0)), lock)])
        .unwrap();

    fail::cfg("raft_propose_pause", "pause").unwrap();

    client.pd_client.merge_region(left.id, right.id);
    for _ in 0..5 {
        thread::sleep(Duration::from_millis(100));
        if txn_ext.pessimistic_locks.read().status == LocksStatus::MergingRegion {
            break;
        }
    }
    if txn_ext.pessimistic_locks.read().status != LocksStatus::MergingRegion {
        fail::remove("raft_propose_pause");
        panic!(
            "pessimistic locks status should become MergingRegion, but got {:?}",
            txn_ext.pessimistic_locks.read().status
        );
    }

    // With the fail point set, we will fail to propose the locks or the
    // PrepareMerge request.
    fail::cfg("raft_propose", "return()").unwrap();
    fail::remove("raft_propose_pause");

    // But after that, the pessimistic locks status should remain unchanged.
    for _ in 0..5 {
        thread::sleep(Duration::from_millis(500));
        if txn_ext.pessimistic_locks.read().status == LocksStatus::Normal {
            let (storage_locks, has_remain) =
                scan_locks_from_storage(&cluster, &left, None, None, 10);
            assert!(!has_remain);
            assert!(storage_locks.is_empty(), "{:?}", storage_locks);
            fail::remove("raft_propose");
            return;
        }
    }
    fail::remove("raft_propose");
    panic!(
        "pessimistic locks status should return to Normal, but got {:?}",
        txn_ext.pessimistic_locks.read().status
    );
}

/// Concurrent pessimistic locking during region split.
///
/// The lock request uses an old epoch and should be rejected with EpochNotMatch
/// when the split invalidates in-memory pessimistic locks.
#[test]
fn test_split_with_concurrent_pessimistic_locking() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    // Avoid background operators changing epochs/leaders unexpectedly.
    cluster.get_pd_client().disable_default_operator();
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Choose split_key < target_key so target stays in the derived (right) region.
    let split_key_1 = i_to_key(50);
    let target_key = i_to_key(100);

    let region_id = client.get_region_id(&target_key);
    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");
    let kv_client = client.get_kv_client(leader.get_store_id());
    let ctx = client
        .new_rpc_ctx(region_id, &target_key)
        .expect("failed to create context");

    let mut mutation = kvrpcpb::Mutation::default();
    mutation.set_op(Op::PessimisticLock);
    mutation.set_key(target_key.clone());
    let mut req = kvrpcpb::PessimisticLockRequest::default();
    req.set_context(ctx);
    req.set_mutations(vec![mutation].into());
    req.set_start_version(10);
    req.set_for_update_ts(10);
    req.set_primary_lock(target_key.clone());

    // 1) Split invalidates lock-table version, then lock request (old epoch)
    // must hit EpochNotMatch.
    let before = cluster.get_pd_client().get_regions_number();

    let (fp_tx, fp_rx) = channel();
    let (resume_tx, resume_rx) = channel();
    let resume_rx = std::sync::Arc::new(std::sync::Mutex::new(resume_rx));
    let resume_tx_guard = resume_tx.clone();
    defer!({
        // Avoid hanging store threads if the test aborts.
        let _ = resume_tx_guard.send(());
    });
    let fp_hit = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fp_hit_cb = fp_hit.clone();
    let resume_rx_cb = resume_rx.clone();
    fail::cfg_callback("on_split_invalidate_locks", move || {
        if fp_hit_cb
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
        {
            let _ = fp_tx.send(());
            let _ = resume_rx_cb
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30));
        }
    })
    .unwrap();
    defer!(fail::remove("on_split_invalidate_locks"));

    let mut split_client = cluster.new_client();
    split_client.split_keyspace(keyspace_id);
    let split_key_1_clone = split_key_1.clone();
    let split_handle = thread::spawn(move || split_client.split(&split_key_1_clone));

    fp_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("on_split_invalidate_locks should be hit");

    let req1 = req.clone();
    let resp1 = thread::spawn(move || kv_client.kv_pessimistic_lock(&req1).unwrap());

    resume_tx.send(()).unwrap();
    split_handle.join().unwrap();

    let resp = resp1.join().unwrap();
    assert!(resp.get_region_error().has_epoch_not_match(), "{:?}", resp);
    cluster.wait_pd_region_count(before + 1);

    // 2) After split finished, using stale epoch should still get EpochNotMatch.
    let before = cluster.get_pd_client().get_regions_number();

    // Refresh context after the first split.
    let region_id = client.get_region_id(&target_key);
    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");
    let kv_client = client.get_kv_client(leader.get_store_id());
    let ctx = client
        .new_rpc_ctx(region_id, &target_key)
        .expect("failed to create context");
    let mut req2 = req;
    req2.set_context(ctx);

    // Split again so req2's epoch becomes stale. Choose split_key > target_key
    // so target_key stays in the left (original) region id.
    let split_key_2 = i_to_key(150);
    client.split(&split_key_2);
    cluster.wait_pd_region_count(before + 1);

    let resp = kv_client.kv_pessimistic_lock(&req2).unwrap();
    assert!(resp.get_region_error().has_epoch_not_match(), "{:?}", resp);

    // 3) After split finished, locking with latest epoch should succeed and the
    // lock should still be in-memory.
    let (_, key_errors) = client
        .kv_pessimistic_lock(
            target_key.clone().into(),
            vec![target_key.clone().into()],
            20.into(),
            3000,
            20.into(),
            None,
        )
        .unwrap();
    assert!(key_errors.is_empty(), "{:?}", key_errors);
    let region = client.get_region_by_key(&target_key);
    let txn_ext = cluster.get_txn_ext(region.id).unwrap();
    {
        let locks = txn_ext.pessimistic_locks.read();
        let (lock, deleted) = locks.get(&Key::from_raw(&target_key)).unwrap();
        assert!(!deleted);
        assert_eq!(lock.start_ts, 20.into());
        assert_eq!(lock.for_update_ts, 20.into());
        assert_eq!(lock.primary.as_ref(), target_key.as_slice());
    }
    let (storage_locks, has_remain) = scan_locks_from_storage(&cluster, &region, None, None, 10);
    assert!(!has_remain);
    assert!(storage_locks.is_empty(), "{:?}", storage_locks);
    client
        .kv_pessimistic_rollback(vec![target_key.clone()], 20.into(), 20.into())
        .unwrap();

    must_unlocked(&mut client, &target_key);
    cluster.stop();
}

/// Concurrent prewrite while region split invalidates in-memory pessimistic
/// locks.
#[test]
fn test_split_pessimistic_locks_with_concurrent_prewrite() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key_a = i_to_key(1);
    let key_c = i_to_key(3);
    let split_key = i_to_key(2);

    // Step 1: Create a committed record to derive a 1PC commit_ts.
    let region_id = client.get_region_id(&key_a);
    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");
    let kv_client = client.get_kv_client(leader.get_store_id());
    let ctx = client
        .new_rpc_ctx(region_id, &key_a)
        .expect("failed to create context");

    let mut mutation = kvrpcpb::Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(key_a.clone());
    mutation.set_value(i_to_val(1));
    let mut req = kvrpcpb::PrewriteRequest::default();
    req.set_context(ctx);
    req.set_mutations(vec![mutation].into());
    req.set_try_one_pc(true);
    req.set_start_version(20);
    req.set_primary_lock(key_a.clone());

    let resp = kv_client.kv_prewrite(&req).unwrap();
    let commit_ts = resp.one_pc_commit_ts;
    assert!(commit_ts > 0, "unexpected one_pc_commit_ts: {}", commit_ts);

    // Step 2: Insert two in-memory pessimistic locks into the original region.
    let txn_ext = cluster.get_txn_ext(region_id).expect("TxnExt not found");
    let lock_a = PessimisticLock {
        primary: key_a.clone().into_boxed_slice(),
        start_ts: 10.into(),
        ttl: 3000,
        for_update_ts: (commit_ts + 10).into(),
        min_commit_ts: (commit_ts + 10).into(),
        last_change_ts: 5.into(),
        versions_to_last_change: 3,
    };
    let lock_c = PessimisticLock {
        primary: key_c.clone().into_boxed_slice(),
        start_ts: 15.into(),
        ttl: 3000,
        for_update_ts: (commit_ts + 10).into(),
        min_commit_ts: (commit_ts + 10).into(),
        last_change_ts: 5.into(),
        versions_to_last_change: 3,
    };
    txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![
            (Key::from_raw(&key_a), lock_a),
            (Key::from_raw(&key_c), lock_c),
        ])
        .unwrap();

    // Step 3: Pessimistic prewrite on key_a. Block prewrite early, then split.
    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");
    let kv_client = client.get_kv_client(leader.get_store_id());
    let ctx = client
        .new_rpc_ctx(region_id, &key_a)
        .expect("failed to create context");
    let mut mutation = kvrpcpb::Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(key_a.clone());
    mutation.set_value(i_to_val(2));
    let mut req = kvrpcpb::PrewriteRequest::default();
    req.set_context(ctx);
    req.set_mutations(vec![mutation].into());
    req.set_pessimistic_actions(vec![
        kvrpcpb::PrewriteRequestPessimisticAction::DoPessimisticCheck,
    ]);
    req.set_start_version(10);
    req.set_for_update_ts(commit_ts + 20);
    req.set_primary_lock(key_a.clone());

    // First let prewrite get snapshot.
    let before = cluster.get_pd_client().get_regions_number();

    let (prewrite_fp_tx, prewrite_fp_rx) = channel();
    let (prewrite_resume_tx, prewrite_resume_rx) = channel();
    let prewrite_resume_rx = std::sync::Arc::new(std::sync::Mutex::new(prewrite_resume_rx));
    let prewrite_resume_tx_guard = prewrite_resume_tx.clone();
    defer!({
        let _ = prewrite_resume_tx_guard.send(());
    });
    let prewrite_fp_hit = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let prewrite_fp_hit_cb = prewrite_fp_hit.clone();
    let prewrite_resume_rx_cb = prewrite_resume_rx.clone();
    fail::cfg_callback("txn_before_process_write", move || {
        if prewrite_fp_hit_cb
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
        {
            let _ = prewrite_fp_tx.send(());
            let _ = prewrite_resume_rx_cb
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30));
        }
    })
    .unwrap();
    defer!(fail::remove("txn_before_process_write"));

    let req2 = req.clone();
    let resp = thread::spawn(move || {
        kv_client
            .kv_prewrite_opt(
                &req2,
                grpcio::CallOption::default().timeout(Duration::from_secs(20)),
            )
            .unwrap()
    });
    prewrite_fp_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("txn_before_process_write should be hit");

    // In the meantime, split region.
    let (split_fp_tx, split_fp_rx) = channel();
    let (split_resume_tx, split_resume_rx) = channel();
    let split_resume_rx = std::sync::Arc::new(std::sync::Mutex::new(split_resume_rx));
    let split_resume_tx_guard = split_resume_tx.clone();
    defer!({
        let _ = split_resume_tx_guard.send(());
    });
    let split_fp_hit = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let split_fp_hit_cb = split_fp_hit.clone();
    let split_resume_rx_cb = split_resume_rx.clone();
    fail::cfg_callback("on_split_invalidate_locks", move || {
        if split_fp_hit_cb
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
        {
            let _ = split_fp_tx.send(());
            let _ = split_resume_rx_cb
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30));
        }
    })
    .unwrap();
    defer!(fail::remove("on_split_invalidate_locks"));

    let mut split_client = cluster.new_client();
    split_client.split_keyspace(keyspace_id);
    let split_key_clone = split_key.clone();
    let split_handle = thread::spawn(move || split_client.split(&split_key_clone));

    split_fp_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("on_split_invalidate_locks should be hit");

    // Prewrite should fail with epoch-related region errors.
    prewrite_resume_tx.send(()).unwrap();
    let resp = resp.join().unwrap();
    assert!(
        resp.get_region_error().has_epoch_not_match()
            || resp.get_region_error().has_stale_command(),
        "{:?}",
        resp
    );
    assert!(resp.get_errors().is_empty(), "{:?}", resp);

    // Resume paused split and wait completes.
    split_resume_tx.send(()).unwrap();
    split_handle.join().unwrap();
    cluster.wait_pd_region_count(before + 1);

    client.clear_region_cache();
    let left = client.get_region_by_key(&key_a);
    let right = client.get_region_by_key(&key_c);
    assert_ne!(left.id, right.id);
    let left_ext = cluster.get_txn_ext(left.id).unwrap();
    let right_ext = cluster.get_txn_ext(right.id).unwrap();
    // Check the pessimistic locks are reset back to valid state.
    assert!(left_ext.pessimistic_locks.read().is_writable());
    assert!(right_ext.pessimistic_locks.read().is_writable());
    // Check the locks are derived to the new regions.
    assert_eq!(
        left_ext
            .pessimistic_locks
            .read()
            .get(&Key::from_raw(&key_a))
            .map(|(_, deleted)| *deleted),
        Some(false)
    );
    assert_eq!(
        right_ext
            .pessimistic_locks
            .read()
            .get(&Key::from_raw(&key_c))
            .map(|(_, deleted)| *deleted),
        Some(false)
    );

    cluster.stop();
}

#[test]
fn test_split_pessimistic_locks_with_concurrent_rollback() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let split_key = i_to_key(2);

    let region_id = client.get_region_id(&key);
    let txn_ext = cluster.get_txn_ext(region_id).unwrap();

    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![(
            Key::from_raw(&key),
            PessimisticLock {
                primary: key.clone().into_boxed_slice(),
                start_ts,
                ttl: 1000,
                for_update_ts,
                min_commit_ts: for_update_ts,
                last_change_ts: start_ts.prev(),
                versions_to_last_change: 1,
            },
        )])
        .unwrap();

    let ctx = client.new_rpc_ctx(region_id, &key).unwrap();
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

    let mut req = kvrpcpb::BatchRollbackRequest::default();
    req.set_context(ctx);
    req.set_start_version(start_ts.into_inner());
    req.set_keys(vec![key.clone()].into_iter().collect());

    let before = cluster.get_pd_client().get_regions_number();

    let (split_fp_tx, split_fp_rx) = channel();
    let (split_resume_tx, split_resume_rx) = channel();
    let split_resume_rx = std::sync::Arc::new(std::sync::Mutex::new(split_resume_rx));
    let split_resume_tx_guard = split_resume_tx.clone();
    defer!({
        let _ = split_resume_tx_guard.send(());
    });
    let split_fp_hit = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let split_fp_hit_cb = split_fp_hit.clone();
    let split_resume_rx_cb = split_resume_rx.clone();
    fail::cfg_callback("on_split_invalidate_locks", move || {
        if split_fp_hit_cb
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
        {
            let _ = split_fp_tx.send(());
            let _ = split_resume_rx_cb
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_millis(1000));
        }
    })
    .unwrap();
    defer!(fail::remove("on_split_invalidate_locks"));

    let mut split_client = cluster.new_client();
    let split_key_clone = split_key.clone();
    let split_handle = thread::spawn(move || split_client.split(&split_key_clone));

    split_fp_rx
        .recv_timeout(Duration::from_millis(800))
        .expect("on_split_invalidate_locks should be hit");

    let lock_key = Key::from_raw(&key);
    let (resp_tx, resp_rx) = channel();
    let req2 = req.clone();
    thread::spawn(move || {
        let resp = kv_client
            .kv_batch_rollback_opt(
                &req2,
                grpcio::CallOption::default().timeout(Duration::from_millis(1000)),
            )
            .unwrap();
        resp_tx.send(resp).unwrap();
    });

    assert_eq!(
        resp_rx.try_recv().unwrap_err(),
        std::sync::mpsc::TryRecvError::Empty
    );

    split_resume_tx.send(()).unwrap();
    split_handle.join().unwrap();
    cluster.wait_pd_region_count(before + 1);

    let resp = resp_rx.recv_timeout(Duration::from_millis(1000)).unwrap();
    assert!(
        resp.get_region_error().has_epoch_not_match()
            || resp.get_region_error().has_stale_command(),
        "{:?}",
        resp
    );
    assert!(!resp.has_error(), "{:?}", resp);

    client.clear_region_cache();
    let new_region = client.get_region_by_key(&key);
    assert_ne!(new_region.id, region_id);
    let new_ext = cluster.get_txn_ext(new_region.id).unwrap();
    assert_eq!(
        new_ext
            .pessimistic_locks
            .read()
            .get(&lock_key)
            .map(|(_, deleted)| *deleted),
        Some(false)
    );

    cluster.stop();
}

#[test]
fn test_in_memory_pessimistic_lock_mark_deleted_and_removes_after_apply() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let prewrite_key = i_to_key(1);
    let rollback_key = i_to_key(2);
    cluster.wait_region_replicated(&prewrite_key, 1);
    cluster.wait_region_replicated(&rollback_key, 1);

    {
        let region_id = client.get_region_id(&prewrite_key);
        let txn_ext = cluster.get_txn_ext(region_id).unwrap();

        let start_ts = client.get_ts();
        let for_update_ts = client.get_ts();
        txn_ext
            .pessimistic_locks
            .write()
            .insert(vec![(
                Key::from_raw(&prewrite_key),
                PessimisticLock {
                    primary: prewrite_key.clone().into_boxed_slice(),
                    start_ts,
                    ttl: 1000,
                    for_update_ts,
                    min_commit_ts: for_update_ts,
                    last_change_ts: start_ts.prev(),
                    versions_to_last_change: 1,
                },
            )])
            .unwrap();

        let ctx = client.new_rpc_ctx(region_id, &prewrite_key).unwrap();
        let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

        let mut mutation = kvrpcpb::Mutation::default();
        mutation.set_op(Op::Put);
        mutation.set_key(prewrite_key.clone());
        mutation.set_value(i_to_val(1));
        let mut req = kvrpcpb::PrewriteRequest::default();
        req.set_context(ctx);
        req.set_mutations(vec![mutation].into());
        req.set_pessimistic_actions(vec![
            kvrpcpb::PrewriteRequestPessimisticAction::DoPessimisticCheck,
        ]);
        req.set_start_version(start_ts.into_inner());
        req.set_for_update_ts(for_update_ts.into_inner());
        req.set_primary_lock(prewrite_key.clone());
        req.set_lock_ttl(20000);

        fail::cfg("raft_propose_pause", "pause").unwrap();
        defer!(fail::remove("raft_propose_pause"));

        let lock_key = Key::from_raw(&prewrite_key);
        let (resp_tx, resp_rx) = channel();
        let req2 = req.clone();
        thread::spawn(move || {
            let resp = kv_client
                .kv_prewrite_opt(
                    &req2,
                    grpcio::CallOption::default().timeout(Duration::from_millis(1000)),
                )
                .unwrap();
            resp_tx.send(resp).unwrap();
        });

        let start = std::time::Instant::now();
        loop {
            let deleted = txn_ext
                .pessimistic_locks
                .read()
                .get(&lock_key)
                .map(|(_, deleted)| *deleted)
                .unwrap_or(false);
            if deleted {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_millis(800),
                "timeout waiting for lock to be marked deleted"
            );
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            resp_rx.try_recv().unwrap_err(),
            std::sync::mpsc::TryRecvError::Empty
        );

        fail::remove("raft_propose_pause");
        let resp = resp_rx.recv_timeout(Duration::from_millis(1000)).unwrap();
        assert!(!resp.has_region_error(), "prewrite resp: {:?}", resp);
        assert!(resp.get_errors().is_empty(), "prewrite resp: {:?}", resp);

        assert!(txn_ext.pessimistic_locks.read().get(&lock_key).is_none());
    }

    {
        let region_id = client.get_region_id(&rollback_key);
        let txn_ext = cluster.get_txn_ext(region_id).unwrap();

        let start_ts = client.get_ts();
        let for_update_ts = client.get_ts();
        txn_ext
            .pessimistic_locks
            .write()
            .insert(vec![(
                Key::from_raw(&rollback_key),
                PessimisticLock {
                    primary: rollback_key.clone().into_boxed_slice(),
                    start_ts,
                    ttl: 1000,
                    for_update_ts,
                    min_commit_ts: for_update_ts,
                    last_change_ts: start_ts.prev(),
                    versions_to_last_change: 1,
                },
            )])
            .unwrap();

        let ctx = client.new_rpc_ctx(region_id, &rollback_key).unwrap();
        let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

        let mut req = kvrpcpb::BatchRollbackRequest::default();
        req.set_context(ctx);
        req.set_start_version(start_ts.into_inner());
        req.set_keys(vec![rollback_key.clone()].into_iter().collect());

        fail::cfg("raft_propose_pause", "pause").unwrap();
        defer!(fail::remove("raft_propose_pause"));

        let lock_key = Key::from_raw(&rollback_key);
        let (resp_tx, resp_rx) = channel();
        let req2 = req.clone();
        thread::spawn(move || {
            let resp = kv_client
                .kv_batch_rollback_opt(
                    &req2,
                    grpcio::CallOption::default().timeout(Duration::from_millis(1000)),
                )
                .unwrap();
            resp_tx.send(resp).unwrap();
        });

        let start = std::time::Instant::now();
        loop {
            let deleted = txn_ext
                .pessimistic_locks
                .read()
                .get(&lock_key)
                .map(|(_, deleted)| *deleted)
                .unwrap_or(false);
            if deleted {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_millis(800),
                "timeout waiting for lock to be marked deleted"
            );
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            resp_rx.try_recv().unwrap_err(),
            std::sync::mpsc::TryRecvError::Empty
        );

        fail::remove("raft_propose_pause");
        let resp = resp_rx.recv_timeout(Duration::from_millis(1000)).unwrap();
        assert!(!resp.has_region_error(), "rollback resp: {:?}", resp);
        assert!(!resp.has_error(), "rollback resp: {:?}", resp);

        assert!(txn_ext.pessimistic_locks.read().get(&lock_key).is_none());
    }

    cluster.stop();
}

#[test]
fn test_in_memory_pessimistic_lock_remains_deleted_when_raft_propose_fails() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let prewrite_key = i_to_key(3);
    let rollback_key = i_to_key(4);
    cluster.wait_region_replicated(&prewrite_key, 1);
    cluster.wait_region_replicated(&rollback_key, 1);

    {
        let region_id = client.get_region_id(&prewrite_key);
        let txn_ext = cluster.get_txn_ext(region_id).unwrap();

        let start_ts = client.get_ts();
        let for_update_ts = client.get_ts();
        let lock_key = Key::from_raw(&prewrite_key);
        txn_ext
            .pessimistic_locks
            .write()
            .insert(vec![(
                lock_key.clone(),
                PessimisticLock {
                    primary: prewrite_key.clone().into_boxed_slice(),
                    start_ts,
                    ttl: 1000,
                    for_update_ts,
                    min_commit_ts: for_update_ts,
                    last_change_ts: start_ts.prev(),
                    versions_to_last_change: 1,
                },
            )])
            .unwrap();

        let ctx = client
            .new_rpc_ctx(region_id, &prewrite_key)
            .unwrap();
        let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

        let mut mutation = kvrpcpb::Mutation::default();
        mutation.set_op(Op::Put);
        mutation.set_key(prewrite_key.clone());
        mutation.set_value(i_to_val(1));
        let mut req = kvrpcpb::PrewriteRequest::default();
        req.set_context(ctx);
        req.set_mutations(vec![mutation].into());
        req.set_pessimistic_actions(vec![
            kvrpcpb::PrewriteRequestPessimisticAction::DoPessimisticCheck,
        ]);
        req.set_start_version(start_ts.into_inner());
        req.set_for_update_ts(for_update_ts.into_inner());
        req.set_primary_lock(prewrite_key.clone());
        req.set_lock_ttl(20000);

        fail::cfg("raft_propose", "return()").unwrap();
        defer!(fail::remove("raft_propose"));
        let resp = kv_client
            .kv_prewrite_opt(
                &req,
                grpcio::CallOption::default().timeout(Duration::from_millis(1500)),
            )
            .unwrap();
        assert!(
            resp.get_region_error().has_not_leader()
                || resp.get_region_error().has_stale_command()
                || resp.get_region_error().has_epoch_not_match(),
            "{:?}",
            resp
        );
        assert!(resp.get_errors().is_empty(), "{:?}", resp);
        // Currently, if a prewrite or rollback fails after marking the in-memory pessimistic lock
        // deleted and before committing (thus will never apply to storage), the in-memory
        // pessimistic lock will be left with the deleted mark. It's not an normal state, but
        // can be tolerated.
        assert_eq!(
            txn_ext
                .pessimistic_locks
                .read()
                .get(&lock_key)
                .map(|(_, deleted)| *deleted),
            Some(true)
        );
    }

    {
        let region_id = client.get_region_id(&rollback_key);
        let txn_ext = cluster.get_txn_ext(region_id).unwrap();

        let start_ts = client.get_ts();
        let for_update_ts = client.get_ts();
        let lock_key = Key::from_raw(&rollback_key);
        txn_ext
            .pessimistic_locks
            .write()
            .insert(vec![(
                lock_key.clone(),
                PessimisticLock {
                    primary: rollback_key.clone().into_boxed_slice(),
                    start_ts,
                    ttl: 1000,
                    for_update_ts,
                    min_commit_ts: for_update_ts,
                    last_change_ts: start_ts.prev(),
                    versions_to_last_change: 1,
                },
            )])
            .unwrap();

        let ctx = client
            .new_rpc_ctx(region_id, &rollback_key)
            .unwrap();
        let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

        let mut req = kvrpcpb::BatchRollbackRequest::default();
        req.set_context(ctx);
        req.set_start_version(start_ts.into_inner());
        req.set_keys(vec![rollback_key.clone()].into_iter().collect());

        fail::cfg("raft_propose", "return()").unwrap();
        defer!(fail::remove("raft_propose"));
        let resp = kv_client
            .kv_batch_rollback_opt(
                &req,
                grpcio::CallOption::default().timeout(Duration::from_millis(1500)),
            )
            .unwrap();
        assert!(
            resp.get_region_error().has_not_leader()
                || resp.get_region_error().has_stale_command()
                || resp.get_region_error().has_epoch_not_match(),
            "{:?}",
            resp
        );
        assert!(!resp.has_error(), "{:?}", resp);
        assert_eq!(
            txn_ext
                .pessimistic_locks
                .read()
                .get(&lock_key)
                .map(|(_, deleted)| *deleted),
            Some(true)
        );
    }

    cluster.stop();
}
