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

    // Wait for requests to reach both new leaders before installing blocking
    // failpoints. Under suite load, PD can observe the transfer before the
    // corresponding gRPC channel is ready.
    assert_eq!(
        client.get_key_version(&left_key, u64::MAX).unwrap(),
        Some(i_to_val(10))
    );
    assert_eq!(
        client.get_key_version(&right_key, u64::MAX).unwrap(),
        Some(i_to_val(30))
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
    let (merge_reached, merge_guard) = cfg_notify_once(before_propose_locks_fp);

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
    let (write_reached, write_guard) = cfg_notify_once("txn_before_process_write");
    let res = thread::spawn(move || raw_client.kv_pessimistic_lock(&req).unwrap());
    let resume_write = write_reached
        .blocking_recv()
        .expect("pessimistic lock should reach write processing");
    client.pd_client().merge_region(left.id, right.id);
    let resume_merge = merge_reached
        .blocking_recv()
        .expect("merge should reach pessimistic lock proposal");
    resume_write.send(()).unwrap();
    drop(write_guard);
    let resp = res.join().unwrap();
    assert!(!resp.has_region_error(), "{:?}", resp);
    resume_merge.send(()).unwrap();
    drop(merge_guard);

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
    client.pd_client().merge_region(left.id, right.id);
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

/// A failed merge proposal must restore the source lock table to writable
/// state without persisting its in-memory pessimistic locks.
#[test]
fn test_merge_pessimistic_locks_proposal_failure() {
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

    let left_key = i_to_key(10);
    let right_key = i_to_key(30);
    client.put_kv([10, 30], i_to_key, i_to_val);
    client.split(&i_to_key(20));
    cluster.wait_keys_split(&left_key, &right_key);

    client.clear_region_cache();
    let left = client.get_region_by_key(&left_key);
    let right = client.get_region_by_key(&right_key);
    let txn_ext = cluster.get_txn_ext(left.id).unwrap();
    txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![(
            Key::from_raw(&left_key),
            PessimisticLock {
                primary: left_key.clone().into_boxed_slice(),
                start_ts: 10.into(),
                ttl: 3000,
                for_update_ts: 20.into(),
                min_commit_ts: 30.into(),
                last_change_ts: 15.into(),
                versions_to_last_change: 3,
            },
        )])
        .unwrap();

    // Wait for both regions' initial flushes before pausing proposal. Otherwise
    // prepare-merge may legitimately wait for an unrelated flush.
    let initial_flush_finished = (0..20).any(|_| {
        let finished = [left.id, right.id].iter().all(|&region_id| {
            cluster.get_nodes().iter().all(|&node_id| {
                cluster
                    .get_kvengine(node_id)
                    .get_shard(region_id)
                    .unwrap()
                    .get_initial_flushed()
            })
        });
        if !finished {
            thread::sleep(Duration::from_millis(100));
        }
        finished
    });
    assert!(initial_flush_finished, "initial flush should finish");

    // Pause exactly when raft proposal is reached so the MergingRegion
    // transition is observed deterministically.
    let (proposal_reached, proposal_guard) = cfg_notify_once("raft_propose_pause");

    client.pd_client().merge_region(left.id, right.id);
    let resume_proposal = proposal_reached
        .blocking_recv()
        .expect("merge should reach raft proposal");
    assert_eq!(
        txn_ext.pessimistic_locks.read().status,
        LocksStatus::MergingRegion
    );

    // Make the paused proposal fail, then verify rollback of both lock-table
    // status and storage state.
    fail::cfg("raft_propose", "return()").unwrap();
    defer!(fail::remove("raft_propose"));
    resume_proposal.send(()).unwrap();
    drop(proposal_guard);
    let status_restored = (0..50).any(|_| {
        let restored = txn_ext.pessimistic_locks.read().status == LocksStatus::Normal;
        if !restored {
            thread::sleep(Duration::from_millis(100));
        }
        restored
    });
    assert!(status_restored, "lock table should return to Normal");

    let (storage_locks, has_remain) = scan_locks_from_storage(&cluster, &left, None, None, 10);
    assert!(!has_remain);
    assert!(storage_locks.is_empty(), "{:?}", storage_locks);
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

    // Create a committed record and obtain a fresh timestamp for the lock
    // metadata below. A hard-coded 1PC start_ts can legitimately fall back to
    // 2PC under concurrent suite load, making one_pc_commit_ts zero.
    let region_id = client.get_region_id(&key_a);
    client.put_kv([1], i_to_key, i_to_val);
    let commit_ts = client.get_ts().into_inner();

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

/// Split completion in PD does not mean every peer has applied the split or
/// that the new regions have elected leaders. Establish those conditions
/// before installing failpoints, then allow a full election interval to move
/// each leader rather than using the harness's shorter fixed transfer wait.
fn prepare_cross_keyspace_merge_leaders(
    cluster: &ServerCluster,
    client: &mut test_cloud_server::client::ClusterClient,
    source_key: &[u8],
    target_key: &[u8],
) {
    let nodes = cluster.get_nodes();
    for key in [source_key, target_key] {
        cluster.wait_region_replicated(key, nodes.len());
    }
    let source = client.get_region_by_key(source_key);
    let target = client.get_region_by_key(target_key);
    assert!(test_cloud_server::try_wait(
        || [&source, &target].iter().all(|region| {
            nodes.iter().all(|&node| {
                cluster
                    .get_kvengine(node)
                    .get_shard_with_ver(region.id, region.epoch.version)
                    .is_ok_and(|shard| shard.get_initial_flushed())
            })
        }),
        30
    ));

    for (region, node, key) in [
        (&source, nodes[0], source_key),
        (&target, nodes[1], target_key),
    ] {
        // A successful read also waits for the split region's current-term
        // entry to apply, so leader transfer starts from a usable leader.
        assert!(client.get_key_version(key, u64::MAX).unwrap().is_none());
        let peer = region
            .peers
            .iter()
            .find(|peer| peer.store_id == cluster.get_store_id(node))
            .unwrap()
            .clone();
        cluster
            .get_pd_client()
            .transfer_leader(region.id, peer.clone(), vec![]);
        assert!(
            cluster.wait_leader(region.id, peer.clone(), Duration::from_secs(30)),
            "region {} must transfer leadership to {:?}",
            region.id,
            peer
        );
        client.clear_region_cache();
        assert!(client.get_key_version(key, u64::MAX).unwrap().is_none());
    }
    assert_ne!(
        cluster.leader_of_region(source.id).unwrap().store_id,
        cluster.leader_of_region(target.id).unwrap().store_id
    );
}

#[test]
fn test_cross_keyspace_merge_rejects_late_memory_locks() {
    test_util::init_log_for_test();
    for lock_source in [true, false] {
        let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
            cfg.pessimistic_txn.pipelined = true;
            cfg.pessimistic_txn.in_memory = true;
            cfg.raft_store.raft_election_timeout_ticks = 50;
        });
        cluster.wait_region_replicated(&[], 3);
        cluster.get_pd_client().disable_default_operator();
        let mut client = cluster.new_client();
        let start = api_version::ApiV2::get_txn_keyspace_prefix(100);
        let mut middle = start.clone();
        middle.extend_from_slice(b"m");
        let end = api_version::ApiV2::get_txn_keyspace_prefix(102);
        // The right region spans two keyspaces; both inputs initially have no
        // rows, so the merge passes the engine check before the injected lock.
        for key in [&start, &middle, &end] {
            client.try_split(key, 10).unwrap();
        }
        cluster.wait_pd_region_count(4);
        prepare_cross_keyspace_merge_leaders(&cluster, &mut client, &start, &middle);
        let left = client.get_region_by_key(&start);
        let right = client.get_region_by_key(&middle);
        let id = if lock_source { left.id } else { right.id };
        let lock_key = if lock_source {
            start.clone()
        } else {
            middle.clone()
        };
        let ext = cluster.get_txn_ext(id).unwrap();
        let hook = if lock_source {
            "before_propose_locks_before_prepare_merge"
        } else {
            "before_freeze_cross_keyspace_merge_target"
        };
        let (reached, guard) = cfg_notify_once(hook);
        let (rejected_tx, rejected_rx) = channel();
        let rejected_guard = FailpointGuard::new().cfg_callback(
            "cross_keyspace_merge_rejected_memory_locks",
            move || {
                let _ = rejected_tx.send(());
            },
        );
        let mut merge_client = cluster.new_client();
        let (src, dst) = (start.clone(), middle.clone());
        let merge = thread::spawn(move || merge_client.try_merge_and_wait(&src, &dst, 30));
        let resume = reached
            .blocking_recv()
            .expect("merge must reach the lock fence");
        let lock = PessimisticLock {
            primary: lock_key.clone().into_boxed_slice(),
            start_ts: 10.into(),
            ttl: 3000,
            for_update_ts: 20.into(),
            min_commit_ts: 30.into(),
            last_change_ts: 15.into(),
            versions_to_last_change: 3,
        };
        ext.pessimistic_locks
            .write()
            .insert(vec![(Key::from_raw(&lock_key), lock)])
            .unwrap();
        resume.send(()).unwrap();
        drop(guard);
        rejected_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("late lock must reject the merge");
        drop(rejected_guard);
        assert_eq!(ext.pessimistic_locks.read().status, LocksStatus::Normal);
        assert!(!ext.pessimistic_locks.read().is_empty());
        for node in cluster.get_nodes() {
            assert!(
                !cluster
                    .get_snap(node, &lock_key)
                    .has_data_in_prefix(&lock_key),
                "late lock must never be persisted and then discarded"
            );
        }
        // Once the concurrent lock is gone, the same merge can finish and the
        // target lock table must become writable at its new epoch.
        ext.pessimistic_locks.write().clear();
        assert!(merge.join().unwrap());
        client.clear_region_cache();
        let merged = client.get_region_id(&start);
        assert!(test_cloud_server::try_wait(
            || cluster
                .get_txn_ext(merged)
                .is_some_and(|ext| ext.pessimistic_locks.read().status == LocksStatus::Normal),
            10
        ));
        cluster.stop();
    }
}

#[test]
fn test_cross_keyspace_merge_rejects_committed_unapplied_writes() {
    use std::sync::{Arc, Condvar, Mutex};

    test_util::init_log_for_test();
    for write_source in [true, false] {
        let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
            cfg.raft_store.raft_election_timeout_ticks = 100;
        });
        cluster.wait_region_replicated(&[], 3);
        cluster.get_pd_client().disable_default_operator();
        let mut client = cluster.new_client();
        let start = api_version::ApiV2::get_txn_keyspace_prefix(100);
        let mut middle = start.clone();
        middle.extend_from_slice(b"m");
        let end = api_version::ApiV2::get_txn_keyspace_prefix(102);
        for key in [&start, &middle, &end] {
            client.try_split(key, 10).unwrap();
        }
        cluster.wait_pd_region_count(4);
        prepare_cross_keyspace_merge_leaders(&cluster, &mut client, &start, &middle);
        let source = client.get_region_by_key(&start);
        let target = client.get_region_by_key(&middle);

        // Block only the region receiving a real transactional write. The
        // other region must still apply PrepareMerge on its different leader.
        let id = if write_source { source.id } else { target.id };
        let mut key = if write_source {
            start.clone()
        } else {
            middle.clone()
        };
        key.extend_from_slice(b"a");
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let resume = release.clone();
        defer!({
            *resume.0.lock().unwrap() = true;
            resume.1.notify_all();
        });
        let (applied_tx, applied_rx) = channel();
        let apply_guard =
            FailpointGuard::new().cfg_callback("rfstore_on_handle_apply", move || {
                if tikv_util::get_current_region() != id {
                    return;
                }
                let _ = applied_tx.send(());
                tokio::task::block_in_place(|| {
                    let released = release.0.lock().unwrap();
                    let (released, timeout) = release
                        .1
                        .wait_timeout_while(released, Duration::from_secs(30), |released| {
                            !*released
                        })
                        .unwrap();
                    assert!(*released && !timeout.timed_out(), "apply was never resumed");
                });
            });
        let mut writer = cluster.new_client();
        let write_key = key.clone();
        let write =
            thread::spawn(move || writer.put_kv([0], |_| write_key.clone(), |_| b"keep".to_vec()));
        applied_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("write must reach apply");
        assert!(!write.is_finished());

        let (rejected_tx, rejected_rx) = channel();
        let reject_guard = FailpointGuard::new().cfg_callback(
            "cross_keyspace_merge_rejected_unapplied_data",
            move || {
                // A transient unrelated proposal on the other leader must not
                // satisfy the assertion for the deliberately paused region.
                if tikv_util::get_current_region() == id {
                    let _ = rejected_tx.send(());
                }
            },
        );
        client.pd_client().merge_region(source.id, target.id);
        rejected_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("merge must reject unapplied writes");
        drop(reject_guard);

        // Once apply resumes, the write must survive. It makes the range
        // nonempty, so retrying the merge must not discard it either.
        *resume.0.lock().unwrap() = true;
        resume.1.notify_all();
        drop(apply_guard);
        write.join().unwrap();
        client.clear_region_cache();
        assert_eq!(
            client.get_key_version(&key, u64::MAX).unwrap(),
            Some(b"keep".to_vec())
        );
        assert_ne!(client.get_region_id(&start), client.get_region_id(&middle));
        cluster.stop();
    }
}
