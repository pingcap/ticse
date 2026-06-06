// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

//! Integration tests for in-memory pessimistic locks.
//!
//! These tests verify that in-memory pessimistic locks are correctly handled
//! during region changes (split, leader transfer).

use std::{sync::mpsc::sync_channel, thread, time::Duration};

use kvproto::kvrpcpb::{self, Op};
use raftstore::store::LocksStatus;
use test_cloud_server::{
    client::TxnMutations, util::scan_locks_from_storage, ServerCluster, TryWaiter,
};
use test_pd_client::PdClientExt;
use tikv_util::{defer, info};
use txn_types::{Key, LockType, PessimisticLock, WriteType};

use super::helper::*;
use crate::{alloc_node_id_vec, i_to_key, i_to_val};

/// Test basic in-memory pessimistic lock functionality.
///
/// This test verifies that pessimistic locks can be acquired and the
/// transaction can successfully commit when pipelined and in_memory modes are
/// enabled.
#[test]
fn test_basic_in_memory_pessimistic_lock() {
    test_util::init_log_for_test();

    // Setup: 3-node cluster with in-memory locks enabled
    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    // Split keyspace to ensure we have a valid region
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Step 1: Acquire pessimistic lock on a key
    let key = i_to_key(1);
    let value = i_to_val(1);
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    let lock_ttl = 5000;

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts,
            lock_ttl,
            for_update_ts,
            None,
        )
        .expect("pessimistic lock should succeed");
    assert!(key_errors.is_empty(), "No key errors expected");

    // Check the state of the in-memory pessimistic locks
    let region = client.get_region_by_key(&i_to_key(1));
    let txn_ext = cluster.get_txn_ext(region.id).unwrap();
    {
        let pessimistic_locks = txn_ext.pessimistic_locks.read();
        let (locks, has_remain) = pessimistic_locks.scan_locks(None, None, |_, _| true, 10);
        assert!(!has_remain);
        assert_eq!(locks.len(), 1);
        let (key, lock) = &locks[0];
        assert_eq!(key, &Key::from_raw(&i_to_key(1)));
        assert_eq!(lock.ts, start_ts);
        assert_eq!(lock.for_update_ts, for_update_ts);
        assert_eq!(lock.primary, i_to_key(1));
    }

    let (storage_locks, has_remain) = scan_locks_from_storage(&cluster, &region, None, None, 10);
    assert!(!has_remain);
    assert!(storage_locks.is_empty());

    // Step 2: Prewrite and commit should work
    let mutations = vec![new_put_mutation(key.clone(), value.clone())];
    let commit_ts = client
        .prewrite_and_commit(start_ts, &mutations, start_ts)
        .expect("commit should succeed");

    // Step 3: Verify commit succeeded
    must_unlocked(&mut client, &key);
    must_written_with_properties(&mut client, &key, start_ts, commit_ts, WriteType::Put);

    // Step 4: Verify value can be read
    let read_ts = client.get_ts();
    let val = client
        .get_key_version(&key, read_ts.into_inner())
        .expect("get should succeed")
        .expect("value should exist");
    assert_eq!(val, value, "value should match");

    cluster.stop();
}

/// Test that in-memory pessimistic locks survive leader transfer.
///
/// When a leader transfer occurs, in-memory locks should be proposed to raft
/// before the transfer completes, ensuring they are persisted to storage.
#[test]
fn test_transfer_leader_with_in_memory_pessimistic_locks() {
    test_util::init_log_for_test();

    // Setup: 3-node cluster with in-memory locks enabled
    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    // Split keyspace to ensure we have a valid region
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Step 1: Acquire pessimistic lock on a key
    let key = i_to_key(1);
    let value = i_to_val(1);
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    let lock_ttl = 5000;

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts,
            lock_ttl,
            for_update_ts,
            None,
        )
        .expect("pessimistic lock should succeed");
    assert!(key_errors.is_empty(), "No key errors expected");

    let region_id = client.get_region_id(&key);
    let txn_ext = cluster.get_txn_ext(region_id).unwrap();
    assert!(
        txn_ext
            .pessimistic_locks
            .read()
            .get(&Key::from_raw(&key))
            .is_some(),
        "lock should be visible in the in-memory lock table"
    );

    // Step 2: Get region and transfer leader
    // Note: With in-memory locks, the lock may only be in memory, not in storage.
    // The MVCC query reads from storage, so we verify after leader transfer
    // when the lock should have been persisted.
    let current_leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");
    let new_leader = cluster
        .get_other_peer(region_id)
        .expect("no other peer found");

    assert_ne!(
        current_leader.get_id(),
        new_leader.get_id(),
        "new leader should be different from current leader"
    );

    // Transfer leader - this should trigger proposing in-memory locks to raft
    cluster.transfer_leader(region_id, new_leader.clone());

    // Wait for leader transfer to complete
    assert!(
        cluster.wait_leader(region_id, new_leader, Duration::from_secs(10)),
        "leader transfer should complete"
    );

    // Wait for the lock proposal to be applied on the new leader
    thread::sleep(Duration::from_millis(500));

    // Step 3: Verify lock still exists after transfer (it was persisted)
    // After leader transfer, the lock should be in storage and visible via MVCC
    must_locked_with_properties(&mut client, &key, &key, start_ts, LockType::Pessimistic);

    // Step 4: Prewrite and commit should still work
    let mutations = vec![new_put_mutation(key.clone(), value.clone())];
    let commit_ts = client
        .prewrite_and_commit(start_ts, &mutations, start_ts)
        .expect("commit should succeed");

    // Step 5: Verify commit succeeded
    must_unlocked(&mut client, &key);
    must_written_with_properties(&mut client, &key, start_ts, commit_ts, WriteType::Put);

    // Step 6: Verify value can be read
    let read_ts = client.get_ts();
    let val = client
        .get_key_version(&key, read_ts.into_inner())
        .expect("get should succeed")
        .expect("value should exist");
    assert_eq!(val, value, "value should match");

    cluster.stop();
}

#[test]
fn test_delete_lock_proposed_after_proposing_locks_1() {
    test_delete_lock_proposed_after_proposing_locks_impl(1);
}

#[test]
fn test_delete_lock_proposed_after_proposing_locks_2() {
    // Repeated transfer leader requests before proposing the delete-lock write.
    test_delete_lock_proposed_after_proposing_locks_impl(2);
}

fn test_delete_lock_proposed_after_proposing_locks_impl(transfer_msg_count: usize) {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    // Split keyspace to ensure we have a valid region.
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    cluster.wait_region_replicated(&key, 3);

    let region = client.get_region_by_key(&key);
    let region_id = region.id;

    // Insert one in-memory pessimistic lock (not persisted in CF_LOCK).
    let txn_ext = cluster.get_txn_ext(region_id).unwrap();
    let lock_key = Key::from_raw(&key);
    txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![(
            lock_key.clone(),
            PessimisticLock {
                primary: key.clone().into_boxed_slice(),
                start_ts: 10.into(),
                ttl: 1000,
                for_update_ts: 10.into(),
                min_commit_ts: 20.into(),
                last_change_ts: 5.into(),
                versions_to_last_change: 3,
            },
        )])
        .unwrap();

    let (storage_locks, has_remain) = scan_locks_from_storage(&cluster, &region, None, None, 10);
    assert!(!has_remain);
    assert!(
        storage_locks.is_empty(),
        "in-memory lock should not be persisted to storage: {:?}",
        storage_locks
    );

    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");
    let transfer_to = cluster
        .get_other_peer(region_id)
        .expect("no other peer found");
    assert_ne!(leader.get_id(), transfer_to.get_id());

    let ctx = client
        .new_rpc_ctx(region_id, &key)
        .expect("failed to create rpc context");
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

    let mut req = kvrpcpb::CleanupRequest::default();
    req.set_context(ctx);
    req.set_key(key.clone());
    req.set_start_version(10);
    req.set_current_ts(u64::MAX);

    // Pause the cleanup write right after it marks the in-memory lock as deleted.
    fail::cfg("raftkv_async_write", "pause").unwrap();
    defer!(fail::remove("raftkv_async_write"));

    let (resp_tx, resp_rx) = sync_channel(1);
    thread::spawn(move || resp_tx.send(kv_client.kv_cleanup(&req).unwrap()).unwrap());

    // Wait until the lock is marked as deleted but the request is still blocked.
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
            start.elapsed() < Duration::from_secs(5),
            "timeout waiting for lock to be marked deleted"
        );
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        resp_rx.try_recv().unwrap_err(),
        std::sync::mpsc::TryRecvError::Empty,
        "cleanup response should be blocked by raftkv_async_write"
    );

    // Trigger leader transfer before the cleanup write is proposed.
    for _ in 0..transfer_msg_count {
        cluster
            .get_pd_client_ext()
            .transfer_leader(region_id, transfer_to.clone(), vec![]);
    }
    // Give the transfer-leader path a chance to run while the cleanup write is
    // still blocked at `raftkv_async_write`.
    thread::sleep(Duration::from_millis(200));

    // Leader transfer should not make the cleanup fail.
    fail::remove("raftkv_async_write");
    let resp = resp_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("cleanup response should arrive");
    assert!(!resp.has_region_error(), "cleanup resp: {:?}", resp);

    assert!(
        cluster.wait_leader(region_id, transfer_to.clone(), Duration::from_secs(10)),
        "region should succeed to transfer leader"
    );

    let region = client.get_region_by_key(&key);
    let (storage_locks, has_remain) = scan_locks_from_storage(&cluster, &region, None, None, 10);
    assert!(!has_remain);
    assert!(
        storage_locks.is_empty(),
        "lock should be removed from storage after cleanup+transfer: {:?}",
        storage_locks
    );

    cluster.stop();
}

/// Transfer leader should not resurrect a lock if the delete-lock write is
/// already proposed before proposing in-memory locks.
///
/// This ports the old `test_delete_lock_proposed_before_proposing_locks`
/// failpoint test into cloud-engine transaction integration tests.
#[test]
fn test_delete_lock_proposed_before_proposing_locks() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    // Split keyspace to ensure we have a valid region.
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    cluster.wait_region_replicated(&key, 3);

    let region = client.get_region_by_key(&key);
    let region_id = region.id;

    // Insert one in-memory pessimistic lock (not persisted in CF_LOCK).
    let txn_ext = cluster.get_txn_ext(region_id).unwrap();
    txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![(
            Key::from_raw(&key),
            PessimisticLock {
                primary: key.clone().into_boxed_slice(),
                start_ts: 10.into(),
                ttl: 1000,
                for_update_ts: 10.into(),
                min_commit_ts: 20.into(),
                last_change_ts: 5.into(),
                versions_to_last_change: 3,
            },
        )])
        .unwrap();

    let (storage_locks, has_remain) = scan_locks_from_storage(&cluster, &region, None, None, 10);
    assert!(!has_remain);
    assert!(
        storage_locks.is_empty(),
        "in-memory lock should not be persisted to storage: {:?}",
        storage_locks
    );

    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");
    let transfer_to = cluster
        .get_other_peer(region_id)
        .expect("no other peer found");
    assert_ne!(leader.get_id(), transfer_to.get_id());

    let ctx = client
        .new_rpc_ctx(region_id, &key)
        .expect("failed to create rpc context");
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

    let mut req = kvrpcpb::CleanupRequest::default();
    req.set_context(ctx);
    req.set_key(key.clone());
    req.set_start_version(10);
    req.set_current_ts(u64::MAX);

    // Pause the command after the async write is finished but before the
    // scheduler processes the finish event and replies.
    fail::cfg("scheduler_async_write_finish", "pause").unwrap();
    defer!(fail::remove("scheduler_async_write_finish"));

    let (resp_tx, resp_rx) = sync_channel(1);
    thread::spawn(move || resp_tx.send(kv_client.kv_cleanup(&req).unwrap()).unwrap());

    thread::sleep(Duration::from_millis(200));
    assert_eq!(
        resp_rx.try_recv().unwrap_err(),
        std::sync::mpsc::TryRecvError::Empty,
        "cleanup response should be blocked by scheduler_async_write_finish"
    );

    // Trigger leader transfer while the cleanup response is still blocked.
    cluster
        .get_pd_client_ext()
        .transfer_leader(region_id, transfer_to.clone(), vec![]);
    thread::sleep(Duration::from_millis(200));

    // Leader transfer should not make the cleanup fail.
    fail::remove("scheduler_async_write_finish");
    let resp = resp_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("cleanup response should arrive");
    assert!(!resp.has_region_error(), "cleanup resp: {:?}", resp);

    assert!(
        cluster.wait_leader(region_id, transfer_to, Duration::from_secs(10)),
        "region should succeed to transfer leader"
    );

    let region = client.get_region_by_key(&key);
    let (storage_locks, has_remain) = scan_locks_from_storage(&cluster, &region, None, None, 10);
    assert!(!has_remain);
    assert!(
        storage_locks.is_empty(),
        "lock should be removed from storage after cleanup+transfer: {:?}",
        storage_locks
    );

    cluster.stop();
}

/// Test that in-memory pessimistic locks are cleared when a former leader
/// becomes leader again.
///
/// This ports the old `test_leader_drop_with_pessimistic_lock` (classic
/// raftstore integration test) into the cloud-engine transaction integration
/// tests.
#[test]
fn test_leader_drop_with_pessimistic_lock() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    // Split keyspace to ensure we have a valid region.
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let region_id = client.get_region_id(&key);
    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");
    let txn_ext = cluster.get_txn_ext(region_id).expect("TxnExt not found");
    txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![(
            Key::from_raw(&key),
            PessimisticLock {
                primary: key.clone().into_boxed_slice(),
                start_ts: 10.into(),
                ttl: 1000,
                for_update_ts: 10.into(),
                min_commit_ts: 10.into(),
                last_change_ts: 5.into(),
                versions_to_last_change: 3,
            },
        )])
        .unwrap();
    assert!(
        !txn_ext.pessimistic_locks.read().is_empty(),
        "lock should exist before leader drop"
    );

    // Approximate "leader drop" (old test used network isolation and election)
    // by transferring leader away while preventing in-memory locks from being
    // proposed and persisted during the transfer.
    fail::cfg("propose_locks_before_transfer_leader", "return").unwrap();
    // `defer!` is scope-bound; keep the guard alive until the end of the test.
    defer!(fail::remove("propose_locks_before_transfer_leader"));

    let other_peer = cluster.get_other_peer(region_id).expect("no other peer");
    cluster.transfer_leader(region_id, other_peer);

    // Wait for role change to take effect on the old leader.
    let start = std::time::Instant::now();
    while !txn_ext.pessimistic_locks.read().is_empty() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "pessimistic locks not cleared after leader drop"
        );
        thread::sleep(Duration::from_millis(50));
    }

    // When the original leader becomes leader again, the pessimistic locks must
    // still be empty.
    cluster.transfer_leader(region_id, leader);
    assert!(txn_ext.pessimistic_locks.read().is_empty());

    cluster.stop();
}

/// Prewrite should return a stale command error (instead of
/// PessimisticLockNotFound) if the leader becomes follower while the request is
/// blocked.
///
/// This ports `test_read_lock_after_become_follower` from
/// `tests/failpoints/cases/test_transfer_leader.rs` into the cloud-engine
/// transaction integration tests.
#[test]
fn test_read_lock_after_become_follower() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    // Split keyspace to ensure we have a valid region.
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    cluster.wait_region_replicated(&key, 3);
    let region_id = client.get_region_id(&key);

    // Pin the request to the current leader.
    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");
    let transfer_to = cluster
        .get_other_peer(region_id)
        .expect("no other peer found");
    assert_ne!(leader.get_id(), transfer_to.get_id());

    let start_ts = client.get_ts();

    // Write a committed record after `start_ts` so that if the pessimistic lock is
    // missing during prewrite, `amend_pessimistic_lock` will return
    // PessimisticLockNotFound.
    client
        .kv_mutate(vec![new_put_mutation(key.clone(), i_to_val(1))])
        .expect("kv_mutate should succeed");

    // Ensure `for_update_ts` is newer than the committed record above so the
    // pessimistic prewrite does not treat it as a conflict when the in-memory lock
    // exists.
    let for_update_ts = client.get_ts();

    let txn_ext = cluster.get_txn_ext(region_id).expect("TxnExt not found");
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

    let ctx = client
        .new_rpc_ctx(region_id, &key)
        .expect("failed to create context");
    assert_eq!(
        ctx.get_peer().get_id(),
        leader.get_id(),
        "rpc context should target the current leader"
    );
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

    let mut mutation = kvrpcpb::Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(key.clone());
    mutation.set_value(i_to_val(2));

    let mut req = kvrpcpb::PrewriteRequest::default();
    req.set_context(ctx);
    req.set_mutations(vec![mutation].into());
    req.set_primary_lock(key.clone());
    req.set_start_version(start_ts.into_inner());
    req.set_for_update_ts(for_update_ts.into_inner());
    req.set_lock_ttl(20000);
    req.set_pessimistic_actions(vec![
        kvrpcpb::PrewriteRequestPessimisticAction::DoPessimisticCheck,
    ]);

    // Block the prewrite right before it reads the in-memory pessimistic lock, so
    // we can transfer leader and turn the leader into a follower.
    let (fp_tx, fp_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let resume_rx = std::sync::Arc::new(std::sync::Mutex::new(resume_rx));
    let resume_tx_guard = resume_tx.clone();
    defer!({
        // Avoid hanging the storage thread if the test aborts before resuming.
        let _ = resume_tx_guard.send(());
    });
    let fp_hit = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fp_hit_cb = fp_hit.clone();
    let resume_rx_cb = resume_rx.clone();
    fail::cfg_callback("pessimistic_prewrite", move || {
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
    defer!(fail::remove("pessimistic_prewrite"));

    let (resp_tx, resp_rx) = sync_channel(1);
    thread::spawn(move || {
        let resp = kv_client
            .kv_prewrite_opt(
                &req,
                grpcio::CallOption::default().timeout(Duration::from_secs(20)),
            )
            .unwrap();
        resp_tx.send(resp).unwrap();
    });

    fp_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("failpoint should be hit");

    // Transfer leader while the prewrite is blocked.
    cluster.transfer_leader(region_id, transfer_to.clone());
    assert!(
        cluster.wait_leader(region_id, transfer_to, Duration::from_secs(10)),
        "leader transfer should complete"
    );

    // Resume and verify we get stale command instead of PessimisticLockNotFound.
    resume_tx.send(()).unwrap();
    let resp = resp_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("prewrite response should arrive");
    assert!(
        resp.get_region_error().has_stale_command(),
        "unexpected prewrite resp: {:?}",
        resp
    );
    assert!(
        resp.get_errors().is_empty(),
        "unexpected key errors: {:?}",
        resp.get_errors()
    );

    cluster.stop();
}

/// Test that in-memory pessimistic locks are correctly distributed during
/// region split.
///
/// When a region splits, locks should be distributed to the appropriate
/// new region based on their keys.
#[test]
fn test_split_with_in_memory_pessimistic_locks() {
    test_util::init_log_for_test();

    fn wait_in_memory_pessimistic_lock(
        cluster: &ServerCluster,
        region_id: u64,
        key: &[u8],
        start_ts: txn_types::TimeStamp,
        for_update_ts: txn_types::TimeStamp,
        primary: &[u8],
    ) {
        let start = std::time::Instant::now();
        loop {
            let txn_ext = cluster.get_txn_ext(region_id).expect("TxnExt not found");
            let locks = txn_ext.pessimistic_locks.read();
            if let Some((lock, deleted)) = locks.get(&Key::from_raw(key)) {
                assert!(!deleted);
                assert_eq!(lock.start_ts, start_ts);
                assert_eq!(lock.for_update_ts, for_update_ts);
                assert_eq!(lock.primary.as_ref(), primary);
                return;
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "timeout waiting for in-memory pessimistic lock: region={} key={:?}",
                region_id,
                key
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    // Setup: 3-node cluster with in-memory locks enabled
    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    // Split keyspace to get an initial region
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Step 1: Acquire locks on keys that will be in different regions after split
    let key_a = i_to_key(1); // Will be in left region
    let key_c = i_to_key(100); // Will be in right region
    let split_key = i_to_key(50);
    let lock_ttl = 5000;

    let start_ts_a = client.get_ts();
    let for_update_ts_a = client.get_ts();

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key_a.clone().into(),
            vec![key_a.clone().into()],
            start_ts_a,
            lock_ttl,
            for_update_ts_a,
            None,
        )
        .expect("lock on key_a should succeed");
    assert!(key_errors.is_empty());

    let region_id_before_split = client.get_region_id(&key_a);
    wait_in_memory_pessimistic_lock(
        &cluster,
        region_id_before_split,
        &key_a,
        start_ts_a,
        for_update_ts_a,
        &key_a,
    );

    let start_ts_c = client.get_ts();
    let for_update_ts_c = client.get_ts();

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key_c.clone().into(),
            vec![key_c.clone().into()],
            start_ts_c,
            lock_ttl,
            for_update_ts_c,
            None,
        )
        .expect("lock on key_c should succeed");
    assert!(key_errors.is_empty());

    wait_in_memory_pessimistic_lock(
        &cluster,
        region_id_before_split,
        &key_c,
        start_ts_c,
        for_update_ts_c,
        &key_c,
    );

    // Step 2: Split the region
    // Note: The split operation should trigger distribution of in-memory locks
    let initial_region_count = cluster.get_pd_client().get_regions_number();
    client.split(&split_key);
    cluster.wait_pd_region_count(initial_region_count + 1);

    // Verify keys are now in different regions
    let region_a = client.get_region_id(&key_a);
    let region_c = client.get_region_id(&key_c);
    assert_ne!(
        region_a, region_c,
        "keys should be in different regions after split"
    );

    // Step 3: Verify in-memory locks are distributed to the correct regions.
    {
        let txn_ext = cluster.get_txn_ext(region_a).expect("TxnExt not found");
        let locks = txn_ext.pessimistic_locks.read();
        let (lock, deleted) = locks
            .get(&Key::from_raw(&key_a))
            .expect("lock for key_a should exist after split");
        assert!(!deleted);
        assert_eq!(lock.start_ts, start_ts_a);
        assert_eq!(lock.for_update_ts, for_update_ts_a);
        assert_eq!(lock.primary.as_ref(), key_a.as_slice());
    }
    {
        let txn_ext = cluster.get_txn_ext(region_c).expect("TxnExt not found");
        let locks = txn_ext.pessimistic_locks.read();
        let (lock, deleted) = locks
            .get(&Key::from_raw(&key_c))
            .expect("lock for key_c should exist after split");
        assert!(!deleted);
        assert_eq!(lock.start_ts, start_ts_c);
        assert_eq!(lock.for_update_ts, for_update_ts_c);
        assert_eq!(lock.primary.as_ref(), key_c.as_slice());
    }

    // Step 4: Both transactions can still commit
    // This verifies the locks were correctly distributed during split
    let mutations_a = vec![new_put_mutation(key_a.clone(), i_to_val(1))];
    client
        .prewrite_and_commit(start_ts_a, &mutations_a, start_ts_a)
        .expect("commit key_a should succeed");

    let mutations_c = vec![new_put_mutation(key_c.clone(), i_to_val(100))];
    client
        .prewrite_and_commit(start_ts_c, &mutations_c, start_ts_c)
        .expect("commit key_c should succeed");

    // Verify commits
    must_unlocked(&mut client, &key_a);
    must_unlocked(&mut client, &key_c);

    cluster.stop();
}

/// Test that in-memory pessimistic lock status can be verified via TxnExt.
///
/// This test verifies that we can access the in-memory lock status through
/// the test infrastructure.
#[test]
fn test_in_memory_lock_status() {
    test_util::init_log_for_test();

    // Setup: 3-node cluster with in-memory locks enabled
    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    // Split keyspace
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let region_id = client.get_region_id(&key);

    // Check initial status
    let txn_ext = cluster.get_txn_ext(region_id).expect("TxnExt not found");
    {
        let locks = txn_ext.pessimistic_locks.read();
        assert_eq!(
            locks.status,
            LocksStatus::Normal,
            "initial status should be Normal"
        );
        assert!(locks.is_empty(), "initially no locks");
    }

    // Acquire a pessimistic lock
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    let lock_ttl = 5000;

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts,
            lock_ttl,
            for_update_ts,
            None,
        )
        .expect("pessimistic lock should succeed");
    assert!(key_errors.is_empty());

    // Verify lock appears in in-memory table with expected fields.
    let lock_key = Key::from_raw(&key);
    let txn_ext = cluster.get_txn_ext(region_id).expect("TxnExt not found");
    let ok = TryWaiter::timeout_dur(Duration::from_secs(5)).try_wait(|| {
        let locks = txn_ext.pessimistic_locks.read();
        if let Some((lock, deleted)) = locks.get(&lock_key) {
            locks.status == LocksStatus::Normal
                && !*deleted
                && lock.start_ts == start_ts
                && lock.for_update_ts == for_update_ts
                && lock.primary.as_ref() == key.as_slice()
        } else {
            false
        }
    });
    assert!(ok, "lock should be present in in-memory lock table");

    // In-memory mode should not persist this lock to storage.
    let region = client.get_region_by_key(&key);
    let (storage_locks, has_remain) = scan_locks_from_storage(&cluster, &region, None, None, 10);
    assert!(!has_remain);
    assert!(
        storage_locks.is_empty(),
        "in-memory lock should not be persisted to storage: {:?}",
        storage_locks
    );

    // Commit the transaction
    let mutations = vec![new_put_mutation(key.clone(), i_to_val(1))];
    client
        .prewrite_and_commit(start_ts, &mutations, start_ts)
        .expect("commit should succeed");

    must_unlocked(&mut client, &key);

    cluster.stop();
}

/// Test that new pessimistic locks can be acquired after leader transfer.
///
/// After a leader transfer completes, the new leader should be able to accept
/// new pessimistic lock requests.
#[test]
fn test_new_lock_after_transfer() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let region_id = client.get_region_id(&key);

    // Transfer leader
    let _current_leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");
    let new_leader = cluster
        .get_other_peer(region_id)
        .expect("no other peer found");

    cluster.transfer_leader(region_id, new_leader.clone());
    assert!(
        cluster.wait_leader(region_id, new_leader, Duration::from_secs(10)),
        "leader transfer should complete"
    );

    // Now try to acquire a lock on the new leader
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    let lock_ttl = 5000;

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts,
            lock_ttl,
            for_update_ts,
            None,
        )
        .expect("pessimistic lock should succeed after transfer");
    assert!(key_errors.is_empty());

    // Verify the new lock is held in memory and not persisted to storage.
    let lock_key = Key::from_raw(&key);
    let txn_ext = cluster.get_txn_ext(region_id).expect("TxnExt not found");
    let ok = TryWaiter::timeout_dur(Duration::from_secs(5)).try_wait(|| {
        if let Some((lock, deleted)) = txn_ext.pessimistic_locks.read().get(&lock_key) {
            !*deleted
                && lock.start_ts == start_ts
                && lock.for_update_ts == for_update_ts
                && lock.primary.as_ref() == key.as_slice()
        } else {
            false
        }
    });
    assert!(
        ok,
        "lock should be visible in in-memory lock table after leader transfer"
    );

    let region = client.get_region_by_key(&key);
    let txn_ext = cluster.get_txn_ext(region.id).unwrap();
    {
        let pessimistic_locks = txn_ext.pessimistic_locks.read();
        assert!(
            pessimistic_locks.is_writable(),
            "in-memory lock table should be back to Normal after transfer"
        );
        assert_eq!(pessimistic_locks.status, LocksStatus::Normal);
        let (locks, has_remain) = pessimistic_locks.scan_locks(None, None, |_, _| true, 10);
        assert!(!has_remain);
        assert_eq!(locks.len(), 1);
        let (locked_key, lock) = &locks[0];
        assert_eq!(locked_key, &Key::from_raw(&key));
        assert_eq!(lock.ts, start_ts);
        assert_eq!(lock.for_update_ts, for_update_ts);
    }

    // In in-memory mode, pessimistic lock should not be persisted in lock CF.
    let (storage_locks, has_remain) = scan_locks_from_storage(&cluster, &region, None, None, 10);
    assert!(!has_remain);
    assert!(
        storage_locks.is_empty(),
        "newly acquired lock should stay in memory: {:?}",
        storage_locks
    );

    // Commit
    let mutations = vec![new_put_mutation(key.clone(), i_to_val(1))];
    client
        .prewrite_and_commit(start_ts, &mutations, start_ts)
        .expect("commit should succeed");

    must_unlocked(&mut client, &key);

    cluster.stop();
}

/// Test multiple locks across multiple regions with in-memory locks enabled.
#[test]
fn test_multiple_locks_multiple_regions() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Split to create multiple regions
    let split_keys = [50, 100, 150];
    for &i in &split_keys {
        client.split(&i_to_key(i));
    }
    cluster.wait_pd_region_min_count(split_keys.len() + 2);

    // Acquire locks in different regions
    let keys = [i_to_key(25), i_to_key(75), i_to_key(125), i_to_key(175)];
    let lock_ttl = 5000;
    let mut start_tss = vec![];
    let mut for_update_tss = vec![];

    for key in &keys {
        let start_ts = client.get_ts();
        let for_update_ts = client.get_ts();
        start_tss.push(start_ts);
        for_update_tss.push(for_update_ts);

        let (_, key_errors) = client
            .kv_pessimistic_lock(
                key.clone().into(),
                vec![key.clone().into()],
                start_ts,
                lock_ttl,
                for_update_ts,
                None,
            )
            .expect("pessimistic lock should succeed");
        assert!(key_errors.is_empty());
    }

    // Verify keys are in different regions
    let mut region_ids = vec![];
    for key in &keys {
        region_ids.push(client.get_region_id(key));
    }
    // At least some regions should be different
    region_ids.sort();
    region_ids.dedup();
    assert!(
        region_ids.len() > 1,
        "keys should be in multiple regions: {:?}",
        region_ids
    );

    // Verify each lock is present in the corresponding region's in-memory table.
    for ((key, start_ts), for_update_ts) in
        keys.iter().zip(start_tss.iter()).zip(for_update_tss.iter())
    {
        let region_id = client.get_region_id(key);
        let txn_ext = cluster.get_txn_ext(region_id).expect("TxnExt not found");
        let lock_key = Key::from_raw(key);
        {
            let locks = txn_ext.pessimistic_locks.read();
            let (lock, deleted) = locks.get(&lock_key).unwrap_or_else(|| {
                panic!(
                    "lock should exist in region {} for key {:?}",
                    region_id, key
                )
            });
            assert!(!deleted);
            assert_eq!(lock.start_ts, *start_ts);
            assert_eq!(lock.for_update_ts, *for_update_ts);
            assert_eq!(lock.primary.as_ref(), key.as_slice());
        }
    }

    // No lock should be persisted to storage in these regions.
    for region_id in &region_ids {
        let region = client.get_region_by_id(*region_id);
        let (storage_locks, has_remain) =
            scan_locks_from_storage(&cluster, &region, None, None, 100);
        assert!(!has_remain);
        assert!(
            storage_locks.is_empty(),
            "region {} should not have storage locks: {:?}",
            region_id,
            storage_locks
        );
    }

    // Commit all transactions
    for (key, start_ts) in keys.iter().zip(start_tss.iter()) {
        let mutations = vec![new_put_mutation(key.clone(), i_to_val(1))];
        client
            .prewrite_and_commit(*start_ts, &mutations, *start_ts)
            .expect("commit should succeed");
    }

    // Verify all unlocked
    for key in &keys {
        must_unlocked(&mut client, key);
    }

    cluster.stop();
}

/// Test that scan_lock returns in-memory pessimistic locks.
///
/// When in-memory mode is enabled, pessimistic locks are stored in memory only
/// (not in storage). The scan_lock API should still be able to find these locks
/// by merging in-memory locks with storage locks.
#[test]
fn test_scan_lock_returns_in_memory_pessimistic_locks() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Acquire multiple pessimistic locks
    let keys = [i_to_key(10), i_to_key(20), i_to_key(30)];
    let lock_ttl = 5000;
    let mut start_tss = vec![];

    for key in &keys {
        let start_ts = client.get_ts();
        let for_update_ts = client.get_ts();
        start_tss.push(start_ts);

        let (_, key_errors) = client
            .kv_pessimistic_lock(
                key.clone().into(),
                vec![key.clone().into()],
                start_ts,
                lock_ttl,
                for_update_ts,
                None,
            )
            .expect("pessimistic lock should succeed");
        assert!(key_errors.is_empty());
    }

    // Wait for pipelined locks to be processed
    thread::sleep(Duration::from_millis(200));

    // Scan locks - should find all in-memory pessimistic locks
    let max_ts = client.get_ts();
    let scan_start = i_to_key(0);
    let scan_end = i_to_key(100);
    let locks = client
        .kv_scan_lock(&scan_start, &scan_end, max_ts, 100)
        .expect("scan_lock should succeed");

    // Verify all locks are found
    assert_eq!(
        locks.len(),
        keys.len(),
        "should find all {} in-memory locks, found {}",
        keys.len(),
        locks.len()
    );

    // Verify lock properties
    for (i, lock_info) in locks.iter().enumerate() {
        assert_eq!(
            lock_info.get_lock_version(),
            start_tss[i].into_inner(),
            "lock {} should have correct start_ts",
            i
        );
    }

    // Cleanup: rollback all transactions
    for (key, start_ts) in keys.iter().zip(start_tss.iter()) {
        let muts = TxnMutations::from_normal(vec![new_pessimistic_lock_mutation(key.clone())]);
        client
            .kv_rollback(muts, *start_ts)
            .expect("rollback should succeed");
    }

    cluster.stop();
}

/// Test that scan_lock correctly merges storage locks and in-memory locks.
///
/// This test creates both regular (prewritten) locks in storage and in-memory
/// pessimistic locks, then verifies scan_lock returns both types merged in
/// correct key order.
#[test]
fn test_scan_lock_merges_storage_and_in_memory_locks() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Create a storage lock via prewrite (key_20)
    let storage_key = i_to_key(20);
    let storage_start_ts = client.get_ts();
    let mutations = vec![new_put_mutation(storage_key.clone(), i_to_val(20))];
    let txn_muts = TxnMutations::from_normal(mutations);
    client
        .kv_prewrite_with_retry(txn_muts.primary(), None, txn_muts.clone(), storage_start_ts)
        .expect("prewrite should succeed");

    // Create in-memory pessimistic locks (key_10 and key_30)
    let mem_key_before = i_to_key(10); // Before storage key
    let mem_key_after = i_to_key(30); // After storage key
    let lock_ttl = 5000;

    let mem_start_ts_before = client.get_ts();
    let for_update_ts_before = client.get_ts();
    let (_, key_errors) = client
        .kv_pessimistic_lock(
            mem_key_before.clone().into(),
            vec![mem_key_before.clone().into()],
            mem_start_ts_before,
            lock_ttl,
            for_update_ts_before,
            None,
        )
        .expect("pessimistic lock should succeed");
    assert!(key_errors.is_empty());

    let mem_start_ts_after = client.get_ts();
    let for_update_ts_after = client.get_ts();
    let (_, key_errors) = client
        .kv_pessimistic_lock(
            mem_key_after.clone().into(),
            vec![mem_key_after.clone().into()],
            mem_start_ts_after,
            lock_ttl,
            for_update_ts_after,
            None,
        )
        .expect("pessimistic lock should succeed");
    assert!(key_errors.is_empty());

    // Wait for pipelined locks
    thread::sleep(Duration::from_millis(200));

    // Scan all locks
    let max_ts = client.get_ts();
    let scan_start = i_to_key(0);
    let scan_end = i_to_key(100);
    let locks = client
        .kv_scan_lock(&scan_start, &scan_end, max_ts, 100)
        .expect("scan_lock should succeed");

    // Should find all 3 locks (1 storage + 2 in-memory)
    assert_eq!(locks.len(), 3, "should find all 3 locks");

    // Verify correct order: key_10 < key_20 < key_30
    assert_eq!(
        locks[0].get_lock_version(),
        mem_start_ts_before.into_inner(),
        "first lock should be key_10"
    );
    assert_eq!(
        locks[1].get_lock_version(),
        storage_start_ts.into_inner(),
        "second lock should be key_20 (storage lock)"
    );
    assert_eq!(
        locks[2].get_lock_version(),
        mem_start_ts_after.into_inner(),
        "third lock should be key_30"
    );

    // Cleanup: rollback in-memory pessimistic locks
    let muts_before =
        TxnMutations::from_normal(vec![new_pessimistic_lock_mutation(mem_key_before.clone())]);
    client
        .kv_rollback(muts_before, mem_start_ts_before)
        .expect("rollback should succeed");

    let muts_after =
        TxnMutations::from_normal(vec![new_pessimistic_lock_mutation(mem_key_after.clone())]);
    client
        .kv_rollback(muts_after, mem_start_ts_after)
        .expect("rollback should succeed");

    // Rollback storage lock (prewrite lock uses Op::Put)
    let muts_storage =
        TxnMutations::from_normal(vec![new_put_mutation(storage_key.clone(), i_to_val(20))]);
    client
        .kv_rollback(muts_storage, storage_start_ts)
        .expect("rollback should succeed");

    cluster.stop();
}

/// Test scan_lock with limit correctly handles merged results.
///
/// When the limit is smaller than total locks, the merged result should
/// still respect the limit and return locks in correct key order.
#[test]
fn test_scan_lock_merge_with_limit() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Create storage locks via prewrite
    let storage_keys = [i_to_key(20), i_to_key(40)];
    let mut storage_start_tss = vec![];
    for key in &storage_keys {
        let start_ts = client.get_ts();
        storage_start_tss.push(start_ts);
        let mutations = vec![new_put_mutation(key.clone(), i_to_val(1))];
        let txn_muts = TxnMutations::from_normal(mutations);
        client
            .kv_prewrite_with_retry(txn_muts.primary(), None, txn_muts.clone(), start_ts)
            .expect("prewrite should succeed");
    }

    // Create in-memory pessimistic locks
    let mem_keys = [i_to_key(10), i_to_key(30), i_to_key(50)];
    let mut mem_start_tss = vec![];
    let lock_ttl = 5000;

    for key in &mem_keys {
        let start_ts = client.get_ts();
        let for_update_ts = client.get_ts();
        mem_start_tss.push(start_ts);

        let (_, key_errors) = client
            .kv_pessimistic_lock(
                key.clone().into(),
                vec![key.clone().into()],
                start_ts,
                lock_ttl,
                for_update_ts,
                None,
            )
            .expect("pessimistic lock should succeed");
        assert!(key_errors.is_empty());
    }

    // Wait for pipelined locks
    thread::sleep(Duration::from_millis(200));

    // Scan with limit = 3 (should get first 3 keys: 10, 20, 30)
    let max_ts = client.get_ts();
    let scan_start = i_to_key(0);
    let scan_end = i_to_key(100);
    let locks = client
        .kv_scan_lock(&scan_start, &scan_end, max_ts, 3)
        .expect("scan_lock should succeed");

    assert_eq!(locks.len(), 3, "should return exactly 3 locks due to limit");

    // Verify correct order: key_10, key_20, key_30
    assert_eq!(
        locks[0].get_lock_version(),
        mem_start_tss[0].into_inner(),
        "first lock should be key_10 (in-memory)"
    );
    assert_eq!(
        locks[1].get_lock_version(),
        storage_start_tss[0].into_inner(),
        "second lock should be key_20 (storage)"
    );
    assert_eq!(
        locks[2].get_lock_version(),
        mem_start_tss[1].into_inner(),
        "third lock should be key_30 (in-memory)"
    );

    // Cleanup: rollback in-memory pessimistic locks
    for (key, start_ts) in mem_keys.iter().zip(mem_start_tss.iter()) {
        let muts = TxnMutations::from_normal(vec![new_pessimistic_lock_mutation(key.clone())]);
        client
            .kv_rollback(muts, *start_ts)
            .expect("rollback should succeed");
    }
    // Rollback storage locks
    for (key, start_ts) in storage_keys.iter().zip(storage_start_tss.iter()) {
        let muts = TxnMutations::from_normal(vec![new_put_mutation(key.clone(), i_to_val(1))]);
        client
            .kv_rollback(muts, *start_ts)
            .expect("rollback should succeed");
    }

    cluster.stop();
}

/// Test that in-memory pessimistic lock status is set to MergingRegion during
/// merge.
///
/// Note: Full merge testing is complex due to CSE-specific requirements
/// (initial flush, etc.). This test verifies the status transition and that
/// locks can be committed after failed merge.
#[test]
fn test_merge_status_with_in_memory_pessimistic_locks() {
    test_util::init_log_for_test();

    // Setup: 3-node cluster with in-memory locks enabled
    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();
    pd_client.disable_default_operator();
    let mut client = cluster.new_client();

    // Split keyspace
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Split to create two regions
    let split_key = i_to_key(50);
    client.split(&split_key);

    // Keys in left region
    let left_key = i_to_key(25);
    let lock_ttl = 5000;

    let left_region = client.get_region_id(&left_key);

    // Acquire lock in left region
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            left_key.clone().into(),
            vec![left_key.clone().into()],
            start_ts,
            lock_ttl,
            for_update_ts,
            None,
        )
        .expect("lock should succeed");
    assert!(key_errors.is_empty());

    // Wait for lock to be processed
    thread::sleep(Duration::from_millis(200));

    // Verify lock status is Normal
    let txn_ext = cluster.get_txn_ext(left_region).expect("TxnExt not found");
    {
        let locks = txn_ext.pessimistic_locks.read();
        assert_eq!(
            locks.status,
            LocksStatus::Normal,
            "status should be Normal before merge attempt"
        );
    }

    // Pause proposing to observe the intermediate MergingRegion status
    // deterministically.
    fail::cfg("raft_propose_pause", "pause").unwrap();
    defer!(fail::remove("raft_propose_pause"));

    let right_key = i_to_key(75);
    client.try_merge(&left_key, &right_key);

    let entered_merging = TryWaiter::timeout_dur(Duration::from_secs(5))
        .try_wait(|| txn_ext.pessimistic_locks.read().status == LocksStatus::MergingRegion);
    assert!(
        entered_merging,
        "lock table should enter MergingRegion during merge attempt"
    );

    fail::remove("raft_propose_pause");

    // If merge succeeds, `left_region` may be destroyed and the old lock table can
    // stay in MergingRegion. If merge doesn't finish within this test window, the
    // source lock table may also remain MergingRegion transiently. Do a best-effort
    // wait for recovery but don't make it a hard requirement.
    client.clear_region_cache();
    let effective_region_id = client.get_region_id(&left_key);
    if effective_region_id == left_region {
        let _ = TryWaiter::timeout_dur(Duration::from_secs(10))
            .try_wait(|| txn_ext.pessimistic_locks.read().status != LocksStatus::MergingRegion);
    } else {
        let effective_ext = cluster
            .get_txn_ext(effective_region_id)
            .expect("effective TxnExt not found");
        let _ = TryWaiter::timeout_dur(Duration::from_secs(10))
            .try_wait(|| effective_ext.pessimistic_locks.read().status == LocksStatus::Normal);
    }

    // The transaction should still be able to commit regardless of merge
    // success/failure This verifies locks are preserved even when merge is
    // attempted
    let mutations = vec![new_put_mutation(left_key.clone(), i_to_val(25))];
    client
        .prewrite_and_commit(start_ts, &mutations, start_ts)
        .expect("commit should succeed");

    // Verify commit
    must_unlocked(&mut client, &left_key);

    cluster.stop();
}

#[test]
fn test_propose_in_memory_pessimistic_locks_when_merging() {
    test_util::init_log_for_test();

    let cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Prepare two keys and split them.
    {
        let start_ts = client.get_ts();
        let for_update_ts = start_ts;
        client
            .prewrite_and_commit(
                start_ts,
                &[
                    new_put_mutation(i_to_key(1), i_to_val(1)),
                    new_put_mutation(i_to_key(3), i_to_val(3)),
                ],
                for_update_ts,
            )
            .unwrap();

        client.split(&i_to_key(2));
        cluster.wait_keys_split(&i_to_key(1), &i_to_key(3));
    }

    let node_ids = cluster.get_nodes();
    let store_ids = node_ids
        .iter()
        .map(|&n| cluster.get_store_id(n))
        .collect::<Vec<_>>();
    let left = client.get_region_by_key(&i_to_key(1));
    let right = client.get_region_by_key(&i_to_key(3));

    // Transfer the leader of the right region to store 2 and left to store 1. The
    // leaders of source and target regions don't need to be on the same store.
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

    info!("ServerCluster and regions prepared";
        "node_ids" => ?node_ids,
        "store_ids" => ?store_ids,
        "left_region" => ?left,
        "right_region" => ?right,
    );

    let locks_start_ts = client.get_ts();
    let locks_for_update_ts = client.get_ts();
    let locks_min_commit_ts = client.get_ts();

    // Insert two locks into the left region:
    // - l1_deleted: marked deleted=true
    // - l1_normal: keep deleted=false
    let txn_ext = cluster.get_txn_ext(left.id).unwrap();
    let l1_deleted = PessimisticLock {
        primary: i_to_key(1).into_boxed_slice(),
        start_ts: locks_start_ts,
        ttl: 3000,
        for_update_ts: locks_for_update_ts,
        min_commit_ts: locks_min_commit_ts,
        last_change_ts: 5.into(),
        versions_to_last_change: 3,
    };
    let l1_normal = PessimisticLock {
        primary: i_to_key(0).into_boxed_slice(),
        start_ts: locks_start_ts,
        ttl: 3000,
        for_update_ts: locks_for_update_ts,
        min_commit_ts: locks_min_commit_ts,
        last_change_ts: 5.into(),
        versions_to_last_change: 3,
    };
    {
        let mut pessimistic_locks = txn_ext.pessimistic_locks.write();
        pessimistic_locks
            .insert(vec![
                (Key::from_raw(&i_to_key(1)), l1_deleted.clone()),
                (Key::from_raw(&i_to_key(0)), l1_normal.clone()),
            ])
            .unwrap();
        // Merge should include locks even if they are marked deleted.
        let (_, deleted) = pessimistic_locks
            .get_mut(&Key::from_raw(&i_to_key(1)))
            .unwrap();
        *deleted = true;
    }

    // Insert lock l2 into the right region
    let txn_ext = cluster.get_txn_ext(right.id).unwrap();
    let l2 = PessimisticLock {
        primary: i_to_key(3).into_boxed_slice(),
        start_ts: locks_start_ts,
        ttl: 3000,
        for_update_ts: locks_for_update_ts,
        min_commit_ts: locks_min_commit_ts,
        last_change_ts: 5.into(),
        versions_to_last_change: 3,
    };
    txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![(Key::from_raw(&i_to_key(3)), l2.clone())])
        .unwrap();

    // Merge left region into the right region
    client.merge(&i_to_key(1), &i_to_key(3));
    cluster.wait_keys_merged(&i_to_key(1), &i_to_key(3));

    // After the left region is merged into the right region, its pessimistic locks
    // should be proposed and applied to the storage, while the lock belonging to
    // the target region should remain unchanged.
    client.clear_region_cache();
    let new_region = client.get_region_by_id(right.id);
    assert!(new_region.epoch.version > right.epoch.version);
    let (storage_locks, has_remain) =
        scan_locks_from_storage(&cluster, &new_region, None, None, 10);
    assert!(!has_remain);
    assert_eq!(
        storage_locks.len(),
        2,
        "incorrect storage locks: {:?}",
        storage_locks
    );
    let l1_deleted_storage = storage_locks
        .iter()
        .find(|(k, _)| k == &Key::from_raw(&i_to_key(1)))
        .unwrap();
    assert_eq!(l1_deleted_storage.1, l1_deleted.clone().into_lock());
    let l1_normal_storage = storage_locks
        .iter()
        .find(|(k, _)| k == &Key::from_raw(&i_to_key(0)))
        .unwrap();
    assert_eq!(l1_normal_storage.1, l1_normal.clone().into_lock());

    let txn_ext = cluster.get_txn_ext(right.id).unwrap();
    let pessimistic_locks = txn_ext.pessimistic_locks.read();
    assert!(
        pessimistic_locks.is_writable(),
        "in-memory lock table should be valid after merge"
    );
    assert_eq!(pessimistic_locks.status, LocksStatus::Normal);
    assert_eq!(pessimistic_locks.version, new_region.epoch.version);
    assert!(
        pessimistic_locks
            .get(&Key::from_raw(&i_to_key(1)))
            .is_none()
    );
    assert!(
        pessimistic_locks
            .get(&Key::from_raw(&i_to_key(0)))
            .is_none()
    );
    assert_eq!(
        pessimistic_locks.get(&Key::from_raw(&i_to_key(3))),
        Some(&(l2, false))
    );
}

/// Test that pessimistic rollback correctly removes in-memory pessimistic
/// locks.
///
/// When a pessimistic transaction decides to abort, the in-memory locks should
/// be removed via pessimistic rollback without needing a full rollback.
#[test]
fn test_pessimistic_rollback_in_memory() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    // Step 1: Acquire pessimistic lock
    let key = i_to_key(1);
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();
    let lock_ttl = 5000;

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts,
            lock_ttl,
            for_update_ts,
            None,
        )
        .expect("pessimistic lock should succeed");
    assert!(key_errors.is_empty());

    // Wait for pipelined lock
    thread::sleep(Duration::from_millis(200));

    // Step 2: Verify lock exists via scan_lock
    let max_ts = client.get_ts();
    let locks = client
        .kv_scan_lock(&i_to_key(0), &i_to_key(100), max_ts, 100)
        .expect("scan_lock should succeed");
    assert_eq!(locks.len(), 1, "should find one lock before rollback");

    // Step 3: Pessimistic rollback
    let errors = client
        .kv_pessimistic_rollback(vec![key.clone()], start_ts, for_update_ts)
        .expect("pessimistic rollback should succeed");
    assert!(errors.is_empty(), "no errors expected from rollback");

    // Wait for rollback to be applied
    thread::sleep(Duration::from_millis(200));

    // Step 4: Verify lock is gone
    let max_ts = client.get_ts();
    let locks = client
        .kv_scan_lock(&i_to_key(0), &i_to_key(100), max_ts, 100)
        .expect("scan_lock should succeed");
    assert!(locks.is_empty(), "lock should be removed after rollback");

    // Step 5: Another transaction should be able to acquire lock on the same key
    let start_ts2 = client.get_ts();
    let for_update_ts2 = client.get_ts();
    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts2,
            lock_ttl,
            for_update_ts2,
            None,
        )
        .expect("second pessimistic lock should succeed");
    assert!(key_errors.is_empty());

    // Cleanup
    client
        .kv_pessimistic_rollback(vec![key.clone()], start_ts2, for_update_ts2)
        .expect("cleanup rollback should succeed");

    cluster.stop();
}

/// Test that prewrite correctly detects conflict with in-memory pessimistic
/// lock.
///
/// When a transaction tries to prewrite to a key that has an in-memory
/// pessimistic lock held by another transaction, the prewrite should fail
/// with a lock conflict error.
#[test]
fn test_prewrite_conflict_with_in_memory_lock() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let lock_ttl = 5000;

    // Step 1: Transaction A acquires pessimistic lock
    let start_ts_a = client.get_ts();
    let for_update_ts_a = client.get_ts();

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts_a,
            lock_ttl,
            for_update_ts_a,
            None,
        )
        .expect("txn A pessimistic lock should succeed");
    assert!(key_errors.is_empty());

    // Wait for pipelined lock
    thread::sleep(Duration::from_millis(200));

    // Step 2: Transaction B tries to prewrite to the same key - should fail
    // Use kv_prewrite_single_region to avoid automatic lock resolution
    let start_ts_b = client.get_ts();
    let mutations_b = vec![new_put_mutation(key.clone(), i_to_val(2))];
    let txn_muts_b = TxnMutations::from_normal(mutations_b);

    let prewrite_resp = client
        .kv_prewrite_single_region(txn_muts_b.primary(), None, txn_muts_b.clone(), start_ts_b)
        .expect("prewrite RPC should complete");

    // Prewrite should return a lock error
    let key_errors = prewrite_resp.get_errors();
    assert!(
        !key_errors.is_empty(),
        "prewrite should fail with lock conflict, got errors: {:?}",
        key_errors
    );

    // Verify the error indicates the key is locked by txn A
    let key_err = &key_errors[0];
    assert!(
        key_err.has_locked(),
        "error should indicate key is locked: {:?}",
        key_err
    );
    let lock_info = key_err.get_locked();
    assert_eq!(
        lock_info.get_lock_version(),
        start_ts_a.into_inner(),
        "lock should belong to txn A"
    );

    // Step 3: Transaction A can still commit successfully
    let mutations_a = vec![new_put_mutation(key.clone(), i_to_val(1))];
    client
        .prewrite_and_commit(start_ts_a, &mutations_a, start_ts_a)
        .expect("txn A commit should succeed");

    // Verify commit
    must_unlocked(&mut client, &key);

    cluster.stop();
}

/// Test that check_txn_status correctly reads in-memory pessimistic locks.
///
/// CheckTxnStatus is used by the deadlock detector and lock resolver to check
/// the status of a transaction. It should correctly detect in-memory locks.
#[test]
fn test_check_txn_status_in_memory() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let lock_ttl = 5000;

    // Step 1: Acquire pessimistic lock
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts,
            lock_ttl,
            for_update_ts,
            None,
        )
        .expect("pessimistic lock should succeed");
    assert!(key_errors.is_empty());

    // Wait for pipelined lock
    thread::sleep(Duration::from_millis(200));

    // Step 2: Check transaction status - lock should be found
    let caller_start_ts = client.get_ts();
    let current_ts = client.get_ts();

    let resp = client
        .kv_check_txn_status(
            &key,
            start_ts,
            caller_start_ts,
            current_ts,
            false, // rollback_if_not_exist
            false, // force_sync_commit
            true,  // resolving_pessimistic_lock
            false, // is_txn_file
            false, // verify_is_primary
        )
        .expect("check_txn_status should succeed");

    // The lock should be found (lock_ttl > 0 means lock exists)
    assert!(
        resp.get_lock_ttl() > 0 || resp.has_lock_info(),
        "check_txn_status should find the in-memory lock, resp: {:?}",
        resp
    );

    // Step 3: Cleanup
    client
        .kv_pessimistic_rollback(vec![key.clone()], start_ts, for_update_ts)
        .expect("cleanup should succeed");

    cluster.stop();
}

/// Test that resolve_lock correctly handles in-memory pessimistic locks.
///
/// ResolveLock is used to clean up locks after a transaction commits or
/// rolls back. It should correctly handle in-memory pessimistic locks.
#[test]
fn test_resolve_lock_in_memory() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let lock_ttl = 5000;

    // Step 1: Acquire pessimistic lock
    let start_ts = client.get_ts();
    let for_update_ts = client.get_ts();

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts,
            lock_ttl,
            for_update_ts,
            None,
        )
        .expect("pessimistic lock should succeed");
    assert!(key_errors.is_empty());

    // Wait for pipelined lock
    thread::sleep(Duration::from_millis(200));

    // Step 2: Verify lock exists
    let max_ts = client.get_ts();
    let locks = client
        .kv_scan_lock(&i_to_key(0), &i_to_key(100), max_ts, 100)
        .expect("scan_lock should succeed");
    assert_eq!(locks.len(), 1, "should find one lock");

    // Step 3: Resolve lock (rollback - no commit_version)
    let mut clean_regions = std::collections::HashSet::new();
    client
        .kv_resolve_lock(
            start_ts.into_inner(),
            None,
            key.clone(),
            false,
            &mut clean_regions,
        )
        .expect("resolve_lock should succeed");

    // Wait for resolve to be applied
    thread::sleep(Duration::from_millis(200));

    // Step 4: Verify lock is gone
    let max_ts = client.get_ts();
    let locks = client
        .kv_scan_lock(&i_to_key(0), &i_to_key(100), max_ts, 100)
        .expect("scan_lock should succeed");
    assert!(
        locks.is_empty(),
        "lock should be removed after resolve_lock"
    );

    cluster.stop();
}

/// Test concurrent pessimistic lock acquisition on different keys.
///
/// Multiple transactions should be able to acquire pessimistic locks on
/// different keys concurrently without conflict.
#[test]
fn test_concurrent_lock_acquisition() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let lock_ttl = 5000;
    let num_txns = 5usize;
    let mut txn_info = Vec::new();
    let mut handles = Vec::new();
    let start_barrier = std::sync::Arc::new(std::sync::Barrier::new(num_txns + 1));

    // Step 1: Acquire locks on different keys concurrently.
    for i in 0..num_txns {
        let key = i_to_key(i * 10);
        let start_ts = client.get_ts();
        let for_update_ts = client.get_ts();
        let region_id = client.get_region_id(&key);
        let ctx = client
            .new_rpc_ctx(region_id, &key)
            .expect("failed to create context");
        let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());

        let mut mutation = kvrpcpb::Mutation::default();
        mutation.set_op(Op::PessimisticLock);
        mutation.set_key(key.clone());
        let mut req = kvrpcpb::PessimisticLockRequest::default();
        req.set_context(ctx);
        req.set_mutations(vec![mutation].into());
        req.set_start_version(start_ts.into_inner());
        req.set_for_update_ts(for_update_ts.into_inner());
        req.set_primary_lock(key.clone());
        req.set_lock_ttl(lock_ttl);

        let barrier = start_barrier.clone();
        let handle = thread::spawn(move || {
            barrier.wait();
            kv_client.kv_pessimistic_lock(&req).unwrap()
        });
        handles.push((i, handle));
        txn_info.push((key, start_ts, for_update_ts));
    }

    start_barrier.wait();
    for (i, handle) in handles {
        let resp = handle.join().unwrap();
        assert!(
            !resp.has_region_error(),
            "txn {} should not have region error: {:?}",
            i,
            resp
        );
        assert!(
            resp.get_errors().is_empty(),
            "txn {} lock request should succeed: {:?}",
            i,
            resp.get_errors()
        );
    }

    // Step 2: Verify all locks exist via scan_lock
    let max_ts = client.get_ts();
    let locks = client
        .kv_scan_lock(&i_to_key(0), &i_to_key(100), max_ts, 100)
        .expect("scan_lock should succeed");
    assert_eq!(locks.len(), num_txns, "should find {} locks", num_txns);

    // Step 3: All transactions can commit successfully
    for (i, (key, start_ts, _for_update_ts)) in txn_info.iter().enumerate() {
        let mutations = vec![new_put_mutation(key.clone(), i_to_val(i * 10))];
        client
            .prewrite_and_commit(*start_ts, &mutations, *start_ts)
            .unwrap_or_else(|e| panic!("txn {} commit should succeed: {:?}", i, e));
    }

    // Step 4: Verify all locks are gone
    for (key, ..) in &txn_info {
        must_unlocked(&mut client, key);
    }

    cluster.stop();
}

/// Test pessimistic lock conflict detection between two transactions.
///
/// When transaction B tries to acquire a pessimistic lock on a key already
/// locked by transaction A, it should either wait or fail depending on
/// the wait_timeout setting.
#[test]
fn test_lock_conflict_in_memory() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let lock_ttl = 5000;

    // Step 1: Transaction A acquires pessimistic lock
    let start_ts_a = client.get_ts();
    let for_update_ts_a = client.get_ts();

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts_a,
            lock_ttl,
            for_update_ts_a,
            None,
        )
        .expect("txn A pessimistic lock should succeed");
    assert!(key_errors.is_empty());

    // Wait for pipelined lock
    thread::sleep(Duration::from_millis(200));

    // Step 2: Transaction B tries to acquire lock on the same key with no wait
    let start_ts_b = client.get_ts();
    let for_update_ts_b = client.get_ts();

    let result = client.kv_pessimistic_lock(
        key.clone().into(),
        vec![key.clone().into()],
        start_ts_b,
        lock_ttl,
        for_update_ts_b,
        Some(0), // No wait - should fail immediately
    );

    // Transaction B should fail or get a key error indicating lock conflict
    match result {
        Ok((_, key_errors)) => {
            assert!(
                !key_errors.is_empty(),
                "txn B should get lock conflict error"
            );
            let err = &key_errors[0];
            assert!(
                err.has_locked(),
                "error should indicate key is locked: {:?}",
                err
            );
        }
        Err(e) => {
            // Also acceptable - request failed due to conflict
            let err_msg = format!("{:?}", e);
            assert!(
                err_msg.contains("lock")
                    || err_msg.contains("Lock")
                    || err_msg.contains("conflict"),
                "error should indicate lock conflict: {}",
                err_msg
            );
        }
    }

    // Step 3: Transaction A commits successfully
    let mutations_a = vec![new_put_mutation(key.clone(), i_to_val(1))];
    client
        .prewrite_and_commit(start_ts_a, &mutations_a, start_ts_a)
        .expect("txn A commit should succeed");

    // Step 4: Now transaction B can acquire the lock
    let start_ts_c = client.get_ts();
    let for_update_ts_c = client.get_ts();

    let (_, key_errors) = client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts_c,
            lock_ttl,
            for_update_ts_c,
            None,
        )
        .expect("txn C pessimistic lock should succeed after A commits");
    assert!(key_errors.is_empty());

    // Cleanup
    client
        .kv_pessimistic_rollback(vec![key.clone()], start_ts_c, for_update_ts_c)
        .expect("cleanup should succeed");

    cluster.stop();
}

/// Test that in-memory pessimistic locks respect memory limits.
///
/// When the per-region or per-instance memory limit is exceeded, new locks
/// should fall back to being written to storage (LOCK_CF) instead of growing
/// the in-memory lock table.
#[test]
fn test_memory_limit_enforcement() {
    test_util::init_log_for_test();

    // Setup: cluster with very small memory limits
    // 1KB per region limit means we can only store a few locks
    let peer_size_limit = tikv_util::config::ReadableSize::kb(1);
    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
        // Set a very small limit - 1KB per region
        cfg.pessimistic_txn.in_memory_peer_size_limit = peer_size_limit;
        // Keep instance limit reasonable
        cfg.pessimistic_txn.in_memory_instance_size_limit =
            tikv_util::config::ReadableSize::mb(100);
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let lock_ttl = 5000;
    let region = client.get_region_by_key(&i_to_key(0));

    // Step 1: Acquire enough locks to exceed the in-memory limit.
    let mut acquired_locks = Vec::new();
    for i in 0..200 {
        let key = i_to_key(i);
        let start_ts = client.get_ts();
        let for_update_ts = client.get_ts();

        let result = client
            .kv_pessimistic_lock(
                key.clone().into(),
                vec![key.clone().into()],
                start_ts,
                lock_ttl,
                for_update_ts,
                Some(0), // No wait
            )
            .expect("pessimistic lock should succeed");
        assert!(result.1.is_empty());

        acquired_locks.push((key, start_ts, for_update_ts));
    }

    // Step 2: In-memory lock table should not exceed the configured limit.
    let txn_ext = cluster.get_txn_ext(region.id).unwrap();
    let (mem_size, mem_count) = {
        let pessimistic_locks = txn_ext.pessimistic_locks.read();
        (pessimistic_locks.memory_size, pessimistic_locks.len())
    };
    assert!(mem_size as u64 <= peer_size_limit.0);
    assert!(mem_count < acquired_locks.len());

    // Step 3: We should have fallen back to storage for some locks.
    let ok = TryWaiter::timeout_dur(Duration::from_secs(5)).try_wait(|| {
        let (storage_locks, _has_remain) =
            scan_locks_from_storage(&cluster, &region, None, None, 10);
        !storage_locks.is_empty()
    });
    assert!(ok);

    cluster.stop();
}

#[test]
fn test_lock_table_check_epoch() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let region_id = client.get_region_id(&key);
    let txn_ext = cluster.get_txn_ext(region_id).unwrap();
    let initial_term = txn_ext.pessimistic_locks.read().term;
    assert!(initial_term > 0, "lock table term should be initialized");

    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");
    let other_peer = cluster
        .get_other_peer(region_id)
        .expect("no other peer found");

    let (fp_tx, fp_rx) = sync_channel(0);
    fail::cfg_callback("acquire_pessimistic_lock", move || {
        fp_tx.send(()).unwrap();
    })
    .unwrap();

    let store_id = leader.get_store_id();
    let kv_client = client.get_kv_client(store_id);
    let ctx = client
        .new_rpc_ctx(region_id, &key)
        .expect("failed to create context");

    let mut mutation = kvrpcpb::Mutation::default();
    mutation.set_op(Op::PessimisticLock);
    mutation.set_key(key.clone());
    let mut req = kvrpcpb::PessimisticLockRequest::default();
    req.set_context(ctx);
    req.set_mutations(vec![mutation].into());
    req.set_start_version(10);
    req.set_for_update_ts(10);
    req.set_primary_lock(key.clone());

    let lock_resp = thread::spawn(move || kv_client.kv_pessimistic_lock(&req).unwrap());

    // transfer leader twice, the leader is in the original node, but version is
    // changed
    cluster.transfer_leader(region_id, other_peer.clone());
    assert!(
        cluster.wait_leader(region_id, other_peer.clone(), Duration::from_secs(10)),
        "leader transfer to other peer should complete"
    );
    let term_after_first_transfer = {
        let start = std::time::Instant::now();
        loop {
            let term = cluster
                .get_txn_ext(region_id)
                .unwrap()
                .pessimistic_locks
                .read()
                .term;
            if term > initial_term {
                break term;
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "lock table term should increase after transfer, initial={}, current={}",
                initial_term,
                term
            );
            thread::sleep(Duration::from_millis(20));
        }
    };
    cluster.transfer_leader(region_id, leader.clone());
    assert!(
        cluster.wait_leader(region_id, leader, Duration::from_secs(10)),
        "leader transfer back should complete"
    );
    let term_after_second_transfer = {
        let start = std::time::Instant::now();
        loop {
            let term = cluster
                .get_txn_ext(region_id)
                .unwrap()
                .pessimistic_locks
                .read()
                .term;
            if term > term_after_first_transfer {
                break term;
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "lock table term should keep increasing, previous={}, current={}",
                term_after_first_transfer,
                term
            );
            thread::sleep(Duration::from_millis(20));
        }
    };
    assert!(term_after_second_transfer > term_after_first_transfer);

    // assert: version change should cause the request to fail with stale command
    // error
    fp_rx.recv().unwrap();
    let resp = lock_resp.join().unwrap();
    assert!(resp.get_region_error().has_stale_command());

    fail::remove("acquire_pessimistic_lock");
    cluster.stop();
}

#[test]
fn test_pessimistic_lock_check_valid() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let region_id = client.get_region_id(&key);

    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");

    let txn_ext = cluster.get_txn_ext(region_id).expect("TxnExt not found");
    assert!(txn_ext.pessimistic_locks.read().is_empty());

    let (fp_tx, fp_rx) = sync_channel(0);
    fail::cfg_callback("acquire_pessimistic_lock", move || {
        fp_tx.send(()).unwrap();
        fp_tx.send(()).unwrap();
    })
    .unwrap();

    let store_id = leader.get_store_id();
    let kv_client = client.get_kv_client(store_id);
    let ctx = client
        .new_rpc_ctx(region_id, &key)
        .expect("failed to create context");

    let mut mutation = kvrpcpb::Mutation::default();
    mutation.set_op(Op::PessimisticLock);
    mutation.set_key(key.clone());
    let mut req = kvrpcpb::PessimisticLockRequest::default();
    req.set_context(ctx);
    req.set_mutations(vec![mutation].into());
    req.set_start_version(10);
    req.set_for_update_ts(10);
    req.set_primary_lock(key.clone());

    let lock_resp = thread::spawn(move || kv_client.kv_pessimistic_lock(&req).unwrap());

    fp_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    txn_ext.pessimistic_locks.write().status = LocksStatus::TransferringLeader;
    fp_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let resp = lock_resp.join().unwrap();
    assert!(!resp.has_region_error());
    // The lock should not be written to the in-memory pessimistic lock table.
    assert!(txn_ext.pessimistic_locks.read().is_empty());

    fail::remove("acquire_pessimistic_lock");
    cluster.stop();
}

/// Test that in-memory pessimistic locks are proposed to raft before leader
/// transfer completes.
///
/// This test directly inserts a lock into the in-memory pessimistic lock table
/// and verifies it is persisted to storage after leader transfer. This is a
/// port of the classic raftstore test
/// `test_propose_in_memory_pessimistic_locks` from `tests/integrations/
/// raftstore/test_transfer_leader.rs`.
#[test]
fn test_propose_in_memory_pessimistic_locks() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let region = client.get_region_by_key(&key);
    let region_id = region.id;

    // Ensure we have a stable leader
    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");

    // Directly insert a pessimistic lock into the in-memory lock table
    let lock = PessimisticLock {
        primary: key.clone().into_boxed_slice(),
        start_ts: 10.into(),
        ttl: 3000,
        for_update_ts: 20.into(),
        min_commit_ts: 30.into(),
        last_change_ts: 5.into(),
        versions_to_last_change: 3,
    };

    let txn_ext = cluster.get_txn_ext(region_id).expect("TxnExt not found");
    {
        let mut pessimistic_locks = txn_ext.pessimistic_locks.write();
        assert!(
            pessimistic_locks.is_writable(),
            "pessimistic locks should be writable"
        );
        pessimistic_locks
            .insert(vec![(Key::from_raw(&key), lock.clone())])
            .expect("insert lock should succeed");
    }

    // Verify lock is in memory but not in storage
    let (storage_locks, _) = scan_locks_from_storage(&cluster, &region, None, None, 10);
    assert!(
        storage_locks.is_empty(),
        "lock should not be in storage before transfer"
    );

    // Transfer leader to another peer
    let new_leader = cluster
        .get_other_peer(region_id)
        .expect("no other peer found");
    assert_ne!(
        leader.get_id(),
        new_leader.get_id(),
        "new leader should be different"
    );

    cluster.transfer_leader(region_id, new_leader.clone());
    assert!(
        cluster.wait_leader(region_id, new_leader, Duration::from_secs(10)),
        "leader transfer should complete"
    );

    client.clear_region_cache();
    let new_region = client.get_region_by_key(&key);

    let start = std::time::Instant::now();
    let timeout = Duration::from_secs(10);
    let expected_lock = lock.into_lock();
    loop {
        let (storage_locks, has_remain) =
            scan_locks_from_storage(&cluster, &new_region, None, None, 10);
        if !has_remain && storage_locks.len() == 1 {
            assert_eq!(storage_locks[0].0, Key::from_raw(&key));
            assert_eq!(storage_locks[0].1, expected_lock);
            break;
        }
        assert!(
            start.elapsed() < timeout,
            "timed out waiting for lock to be persisted to storage after transfer"
        );
        thread::sleep(Duration::from_millis(50));
    }

    cluster.stop();
}

/// Test that in-memory pessimistic locks status recovers after transfer leader
/// failure.
///
/// When leader transfer is initiated, locks status becomes
/// `TransferringLeader`. If the transfer fails (times out), the status should
/// recover to `Normal` after `reactive_memory_lock_timeout_tick` ticks.
///
/// This is a port of
/// `test_memory_pessimistic_locks_status_after_transfer_leader_failure`
/// from `tests/integrations/raftstore/test_transfer_leader.rs`.
///
/// Note: The original test uses network filtering to block MsgTimeoutNow.
/// Since ServerCluster doesn't support network filtering, this test triggers
/// a transfer attempt and simulates failure by stopping the transferee before
/// it can apply the `TransferLeader` "fence" command and ACK back to the
/// leader. This ensures the leader-side lock table does not stay stuck in
/// `TransferringLeader`.
#[test]
fn test_memory_pessimistic_locks_status_after_transfer_leader_failure() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
        cfg.raft_store.reactive_memory_lock_tick_interval =
            tikv_util::config::ReadableDuration::millis(200);
        cfg.raft_store.reactive_memory_lock_timeout_tick = 3;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let region = client.get_region_by_key(&key);
    let region_id = region.id;

    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");

    let lock = PessimisticLock {
        primary: key.clone().into_boxed_slice(),
        start_ts: 10.into(),
        ttl: 3000,
        for_update_ts: 20.into(),
        min_commit_ts: 30.into(),
        last_change_ts: 5.into(),
        versions_to_last_change: 3,
    };

    let txn_ext = cluster.get_txn_ext(region_id).expect("TxnExt not found");
    txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![(Key::from_raw(&key), lock.clone())])
        .unwrap();

    assert_eq!(
        txn_ext.pessimistic_locks.read().status,
        LocksStatus::Normal,
        "initial status should be Normal"
    );
    {
        let pessimistic_locks = txn_ext.pessimistic_locks.read();
        let (locks, has_remain) = pessimistic_locks.scan_locks(None, None, |_, _| true, 10);
        assert!(!has_remain);
        assert_eq!(locks.len(), 1);
        let (locked_key, lock_in_memory) = &locks[0];
        assert_eq!(locked_key, &Key::from_raw(&key));
        assert_eq!(lock_in_memory.ts, lock.start_ts);
        assert_eq!(lock_in_memory.for_update_ts, lock.for_update_ts);
    }
    let (storage_locks, has_remain) = scan_locks_from_storage(&cluster, &region, None, None, 10);
    assert!(!has_remain);
    assert!(
        storage_locks.is_empty(),
        "lock should stay in memory and not be written to storage"
    );

    let other_peer = cluster
        .get_other_peer(region_id)
        .expect("no other peer found");

    // Pause after the lock table write guard has been downgraded to a read
    // guard. This gives us a deterministic point to simulate failure while the
    // lock table is already in TransferringLeader status.
    let (fp_tx, fp_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    // fail::cfg_callback requires the callback to be Sync, while std::mpsc
    // Receiver is not. Wrap it so we can block inside the callback.
    let resume_rx = std::sync::Arc::new(std::sync::Mutex::new(resume_rx));
    let resume_tx_guard = resume_tx.clone();
    defer!({
        // Avoid hanging the raft thread if the test aborts before resuming.
        let _ = resume_tx_guard.send(());
    });
    let fp_hit = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fp_hit_cb = fp_hit.clone();
    let resume_rx_cb = resume_rx.clone();
    fail::cfg_callback("invalidate_locks_before_transfer_leader", move || {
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
    defer!(fail::remove("invalidate_locks_before_transfer_leader"));

    // Trigger transfer attempt. We use try_transfer_leader to avoid blocking the
    // test thread (the actual transfer is intentionally made to fail).
    cluster
        .get_pd_client()
        .try_transfer_leader(region_id, other_peer.clone());

    fp_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("failpoint should be hit");

    // At first, the locks status will become invalid.
    assert_eq!(
        txn_ext.pessimistic_locks.read().status,
        LocksStatus::TransferringLeader
    );

    // Simulate transfer failure: stop the transferee node before it can apply
    // the fence TransferLeader command and ACK back.
    let other_node_id = cluster
        .get_server_node_id(other_peer.get_store_id())
        .expect("transferee node must exist");
    cluster.stop_node(other_node_id);

    // Resume proposing locks; the transfer won't proceed because the transferee
    // is down, so the reactivation tick should eventually restore Normal.
    let _ = resume_tx.send(());

    // After several ticks, in-memory pessimistic locks should become available
    // again.
    let start = std::time::Instant::now();
    let timeout = Duration::from_secs(5);
    loop {
        if txn_ext.pessimistic_locks.read().status == LocksStatus::Normal {
            break;
        }
        assert!(
            start.elapsed() < timeout,
            "pessimistic locks status not recovered after transfer failure"
        );
        thread::sleep(Duration::from_millis(50));
    }

    assert_eq!(
        cluster.leader_of_region(region_id).unwrap().get_id(),
        leader.get_id(),
        "leader should remain unchanged on failed transfer"
    );
    {
        let pessimistic_locks = txn_ext.pessimistic_locks.read();
        let (locks, has_remain) = pessimistic_locks.scan_locks(None, None, |_, _| true, 10);
        assert!(!has_remain);
        assert_eq!(locks.len(), 1);
        let (locked_key, lock_in_memory) = &locks[0];
        assert_eq!(locked_key, &Key::from_raw(&key));
        assert_eq!(lock_in_memory.ts, lock.start_ts);
        assert_eq!(lock_in_memory.for_update_ts, lock.for_update_ts);
    }

    // After recovering to Normal, new lock requests should be written to
    // in-memory pessimistic locks again.
    let new_key = i_to_key(2);
    let new_start_ts = client.get_ts();
    let new_for_update_ts = client.get_ts();
    let (_, key_errors) = client
        .kv_pessimistic_lock(
            new_key.clone().into(),
            vec![new_key.clone().into()],
            new_start_ts,
            5000,
            new_for_update_ts,
            None,
        )
        .expect("new pessimistic lock should succeed after recovering to Normal");
    assert!(key_errors.is_empty());

    {
        let pessimistic_locks = txn_ext.pessimistic_locks.read();
        assert!(
            pessimistic_locks.is_writable(),
            "in-memory lock table should stay writable after transfer failure recovery"
        );
        let (locks, has_remain) = pessimistic_locks.scan_locks(None, None, |_, _| true, 10);
        assert!(!has_remain);
        let (new_locked_key, new_lock) = locks
            .iter()
            .find(|(k, _)| k == &Key::from_raw(&new_key))
            .expect("new key should exist in in-memory pessimistic lock table");
        assert_eq!(new_locked_key, &Key::from_raw(&new_key));
        assert_eq!(new_lock.ts, new_start_ts);
        assert_eq!(new_lock.for_update_ts, new_for_update_ts);
    }
    let region = client.get_region_by_key(&new_key);
    let (storage_locks, has_remain) = scan_locks_from_storage(&cluster, &region, None, None, 10);
    assert!(!has_remain);
    assert!(
        storage_locks
            .iter()
            .all(|(locked_key, _)| locked_key != &Key::from_raw(&new_key)),
        "{:?}",
        storage_locks
    );

    cluster.stop();
}

/// Test that concurrent writes see in-memory locks during leader transfer
/// invalidation phase.
///
/// During leader transfer, there's a phase where locks are being invalidated
/// (status set to TransferringLeader). A concurrent prewrite during this phase
/// should still see the memory lock and return a locked error.
///
/// This is a port of
/// `test_concurrent_write_after_transfer_leader_invalidates_locks` from `tests/
/// failpoints/cases/test_transaction.rs`.
///
/// Note: The original test uses a single-node cluster and doesn't actually
/// trigger a transfer. In CSE, we explicitly trigger a leader transfer and use
/// a failpoint to pause at the point where the lock table write guard has been
/// downgraded to a read guard, then verify a concurrent prewrite can proceed
/// and observes the in-memory lock.
#[test]
fn test_concurrent_write_after_transfer_leader_invalidates_locks() {
    test_util::init_log_for_test();

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();

    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(1);
    let region_id = client.get_region_id(&key);

    let leader = cluster
        .leader_of_region(region_id)
        .expect("leader not found");
    let transferee = cluster
        .get_other_peer(region_id)
        .expect("no other peer found");

    let lock = PessimisticLock {
        primary: key.clone().into_boxed_slice(),
        start_ts: 10.into(),
        ttl: 3000,
        for_update_ts: 20.into(),
        min_commit_ts: 30.into(),
        last_change_ts: 5.into(),
        versions_to_last_change: 3,
    };

    let txn_ext = cluster.get_txn_ext(region_id).expect("TxnExt not found");
    txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![(Key::from_raw(&key), lock.clone())])
        .unwrap();

    // Pause at the same point as the classic test: after the lock table write
    // guard has been downgraded to a read guard while proposing locks.
    let (fp_tx, fp_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    // fail::cfg_callback requires the callback to be Sync, while std::mpsc
    // Receiver is not. Wrap it so we can block inside the callback.
    let resume_rx = std::sync::Arc::new(std::sync::Mutex::new(resume_rx));
    let resume_tx_guard = resume_tx.clone();
    defer!({
        // Avoid hanging the raft thread if the test aborts before resuming.
        let _ = resume_tx_guard.send(());
    });
    let fp_hit = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fp_hit_cb = fp_hit.clone();
    let resume_rx_cb = resume_rx.clone();
    fail::cfg_callback("invalidate_locks_before_transfer_leader", move || {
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
    defer!(fail::remove("invalidate_locks_before_transfer_leader"));

    // Trigger leader transfer in the background. We use try_transfer_leader so
    // the test thread can keep running while the failpoint blocks the raft
    // thread.
    cluster
        .get_pd_client()
        .try_transfer_leader(region_id, transferee.clone());
    fp_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("failpoint should be hit");

    let store_id = leader.get_store_id();
    let kv_client = client.get_kv_client(store_id);
    let ctx = client
        .new_rpc_ctx(region_id, &key)
        .expect("failed to create context");

    let mut mutation = kvrpcpb::Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(key.clone());
    let mut req = kvrpcpb::PrewriteRequest::default();
    req.set_context(ctx);
    req.set_mutations(vec![mutation].into());
    req.set_start_version(20);
    req.set_primary_lock(key.clone());

    // Prewrite should not be blocked (the lock table guard is downgraded to a
    // read guard), and it should return a locked error because it encounters
    // the in-memory lock.
    //
    // Use a short RPC timeout to avoid hanging the test if this ever regresses.
    let resp = kv_client
        .kv_prewrite_opt(
            &req,
            grpcio::CallOption::default().timeout(Duration::from_secs(3)),
        )
        .expect("prewrite should not be blocked");
    assert!(
        !resp.get_errors().is_empty(),
        "prewrite should return lock error"
    );
    assert!(
        resp.get_errors()[0].has_locked(),
        "error should indicate key is locked"
    );
    let lock_info = resp.get_errors()[0].get_locked();
    assert_eq!(
        lock_info.get_lock_version(),
        10,
        "lock should belong to the in-memory pessimistic lock"
    );
    assert_eq!(
        lock_info,
        &lock.into_lock().into_lock_info(key.clone()),
        "lock info should match the in-memory pessimistic lock"
    );

    // Unblock proposing locks and allow leader transfer to continue.
    let _ = resume_tx.send(());

    cluster.stop();
}
