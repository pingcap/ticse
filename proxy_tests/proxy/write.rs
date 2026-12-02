// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
use mock_engine_store::interfaces_ffi::ColumnFamilyType;
use raftstore::store::rlog;
use test_raftstore::new_base_request;
use txn_types::{Key, Lock, LockType};

use crate::proxy::*;

#[test]
fn test_one_pc_extra_record_only_forwards_lock_delete() {
    let (mut cluster, _) = new_mock_cluster(0, 1);
    disable_auto_gen_compact_log(&mut cluster);
    cluster.run();

    let key = b"lock_key";
    let encoded_key = Key::from_raw(key).into_encoded();
    let region = cluster.get_region(key);
    let region_id = region.get_id();
    let lock_cf = ColumnFamilyType::Lock as usize;
    let mut request = new_base_request(region_id, region.get_region_epoch().clone(), false);

    let lock = Lock::new(
        LockType::Pessimistic,
        key.to_vec(),
        7.into(),
        3000,
        None,
        7.into(),
        0,
        8.into(),
    );
    let lock_value = lock.to_bytes();
    let mut lock_log = rlog::CustomBuilder::new();
    lock_log.set_type(rlog::TYPE_PESSIMISTIC_LOCK);
    lock_log.append_lock(key, &lock_value);
    request.set_custom_request(lock_log.build());
    let response = cluster
        .call_command_on_leader(request.clone(), Duration::from_secs(3))
        .unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
    iter_ffi_helpers(&cluster, None, &mut |_, _, ffi| {
        let region = &ffi.engine_store_server.kvstore[&region_id];
        assert_eq!(region.data[lock_cf].get(&encoded_key), Some(&lock_value));
    });

    let mut one_pc_log = rlog::CustomBuilder::new();
    one_pc_log.set_type(rlog::TYPE_ONE_PC);
    one_pc_log.append_one_pc(key, b"", true, true, 7, 42);
    request.set_custom_request(one_pc_log.build());
    let response = cluster
        .call_command_on_leader(request, Duration::from_secs(3))
        .unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
    iter_ffi_helpers(&cluster, None, &mut |_, _, ffi| {
        let region = &ffi.engine_store_server.kvstore[&region_id];
        assert!(region.data.iter().all(|cf| cf.is_empty()));
        assert!(region.pending_delete[lock_cf].contains(&encoded_key));
        let deleted_key_count = region.pending_delete.iter().flatten().count();
        assert_eq!(deleted_key_count, 1);
    });
    cluster.shutdown();
}

#[test]
fn test_interaction() {
    // TODO Maybe we should pick this test to TiKV.
    // This test is to check if empty entries can affect pre_exec and post_exec.
    let (mut cluster, _pd_client) = new_mock_cluster(0, 3);

    fail::cfg("try_flush_data", "return(0)").unwrap();
    let _ = cluster.run();

    cluster.must_put(b"k1", b"v1");
    let region = cluster.get_region(b"k1");
    let region_id = region.get_id();

    // Wait until all nodes have (k1, v1).
    check_key(&cluster, b"k1", b"v1", Some(true), None, None);

    let prev_states = collect_all_states(&cluster, region_id);
    let req = test_raftstore::new_request_engine_meta(region_id, region.get_region_epoch().clone());
    let _ = cluster
        .call_command_on_leader(req.clone(), Duration::from_secs(3))
        .unwrap();

    // Empty result can also be handled by post_exec
    let new_states = must_wait_until_cond_states(
        &cluster,
        region_id,
        &prev_states,
        &|old: &States, new: &States| {
            // Must wait advance of apply_index.
            old.in_memory_apply_state != new.in_memory_apply_state
                || old.in_memory_applied_term != new.in_memory_applied_term
        },
    );

    must_altered_memory_apply_state(&prev_states, &new_states);
    must_unaltered_memory_apply_term(&prev_states, &new_states);
    must_unaltered_disk_apply_state(&prev_states, &new_states);

    cluster.must_put(b"k2", b"v2");
    // Wait until all nodes have (k2, v2).
    check_key(&cluster, b"k2", b"v2", Some(true), None, None);

    fail::cfg("on_empty_cmd_normal", "return").unwrap();
    let prev_states = collect_all_states(&cluster, region_id);
    let _ = cluster
        .call_command_on_leader(req, Duration::from_secs(3))
        .unwrap();

    std::thread::sleep(std::time::Duration::from_millis(400));
    let new_states = collect_all_states(&cluster, region_id);
    must_altered_memory_apply_state(&prev_states, &new_states);
    must_unaltered_memory_apply_term(&prev_states, &new_states);

    cluster.shutdown();
    fail::remove("try_flush_data");
    fail::remove("on_empty_cmd_normal");
}

enum TransferLeaderRunMode {
    FilterAll,
    AlsoCheckCompactLog,
    NoCompactLog,
}

#[test]
fn test_leadership_change_filter() {
    leadership_change_impl(TransferLeaderRunMode::FilterAll);
}

#[test]
fn test_leadership_change_no_persist() {
    leadership_change_impl(TransferLeaderRunMode::AlsoCheckCompactLog);
}

#[test]
fn test_leadership_change_normal() {
    leadership_change_impl(TransferLeaderRunMode::NoCompactLog);
}

fn leadership_change_impl(mode: TransferLeaderRunMode) {
    // Test if a empty command can be observed when leadership changes.
    let (mut cluster, _pd_client) = new_mock_cluster(0, 3);

    disable_auto_gen_compact_log(&mut cluster);

    match mode {
        TransferLeaderRunMode::FilterAll => {
            // We don't handle CompactLog at all.
            fail::cfg("try_flush_data", "return(0)").unwrap();
        }
        TransferLeaderRunMode::AlsoCheckCompactLog => {
            // We don't return Persist after handling CompactLog.
            fail::cfg("no_persist_compact_log", "return").unwrap();
        }
        TransferLeaderRunMode::NoCompactLog => {
            // Disable compact log
            cluster.cfg.raft_store.raft_log_gc_count_limit = Some(1000);
            cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(10000);
            cluster.cfg.raft_store.snap_apply_batch_size = ReadableSize(50000);
            cluster.cfg.raft_store.raft_log_gc_threshold = 1000;
        }
    };
    // Do not handle empty cmd.
    fail::cfg("on_empty_cmd_normal", "return").unwrap();
    let _ = cluster.run();

    cluster.must_put(b"k1", b"v1");
    let region = cluster.get_region(b"k1");
    let region_id = region.get_id();

    let eng_ids = cluster
        .engines
        .iter()
        .map(|e| e.0.to_owned())
        .collect::<Vec<_>>();
    let peer_1 = find_peer(&region, eng_ids[0]).cloned().unwrap();
    let peer_2 = find_peer(&region, eng_ids[1]).cloned().unwrap();
    cluster.must_transfer_leader(region.get_id(), peer_1.clone());

    cluster.must_put(b"k2", b"v2");

    // Wait until all nodes have (k2, v2), then transfer leader.
    check_key(&cluster, b"k2", b"v2", Some(true), None, None);

    match mode {
        TransferLeaderRunMode::FilterAll => {
            // We should also filter normal kv, since a empty result can also be invoke
            // pose_exec.
            fail::cfg("on_post_exec_normal", "return(false)").unwrap();
        }
        _ => {}
    };

    let prev_states = collect_all_states(&cluster, region_id);
    cluster.must_transfer_leader(region.get_id(), peer_2.clone());

    // The states remain the same, since we don't observe empty cmd.
    let new_states = collect_all_states(&cluster, region_id);

    match mode {
        TransferLeaderRunMode::FilterAll => {
            must_unaltered_memory_apply_state(&prev_states, &new_states);
            must_unaltered_memory_apply_term(&prev_states, &new_states);
        }
        TransferLeaderRunMode::AlsoCheckCompactLog => {
            // CompactLog is executed here.
            // Meta has been changed in memory.
        }
        _ => {}
    };
    must_unaltered_disk_apply_state(&prev_states, &new_states);

    fail::remove("on_empty_cmd_normal");
    // We need forward empty cmd generated by leadership changing to TiFlash.
    cluster.must_transfer_leader(region.get_id(), peer_1.clone());
    std::thread::sleep(std::time::Duration::from_secs(1));

    let new_states = collect_all_states(&cluster, region_id);
    must_altered_memory_apply_state(&prev_states, &new_states);
    must_altered_memory_apply_term(&prev_states, &new_states);

    cluster.shutdown();
    fail::remove("try_flush_data");
    fail::remove("on_post_exec_normal");
    fail::remove("no_persist_compact_log");
}

#[test]
fn test_kv_write_always_persist() {
    let (mut cluster, _pd_client) = new_mock_cluster(0, 3);

    let _ = cluster.run();

    cluster.must_put(b"k0", b"v0");
    let region_id = cluster.get_region(b"k0").get_id();

    let mut prev_states = collect_all_states(&cluster, region_id);
    // Always persist on every command
    fail::cfg("on_post_exec_normal_end", "return(true)").unwrap();
    for i in 1..15 {
        let k = format!("k{}", i);
        let v = format!("v{}", i);
        cluster.must_put(k.as_bytes(), v.as_bytes());

        // We can't always get kv from disk, even we commit everytime,
        // since they are filtered by engint_tiflash
        check_key(&cluster, k.as_bytes(), v.as_bytes(), Some(true), None, None);

        // This may happen after memory write data and before commit.
        // We must check if we already have in memory.
        check_apply_state(&cluster, region_id, &prev_states, Some(false), None);
        // Wait persist.
        // TODO Change to wait condition timeout.
        std::thread::sleep(std::time::Duration::from_millis(100));
        // However, advanced apply index will always persisted.
        let new_states = collect_all_states(&cluster, region_id);
        must_altered_disk_apply_state(&prev_states, &new_states);
        prev_states = new_states;
    }
    cluster.shutdown();
    fail::remove("on_post_exec_normal_end");
}

#[test]
fn test_kv_write() {
    let (mut cluster, _pd_client) = new_mock_cluster(0, 3);

    fail::cfg("on_post_exec_normal", "return(false)").unwrap();
    fail::cfg("on_post_exec_admin", "return(false)").unwrap();
    // Abandon CompactLog and previous flush.
    fail::cfg("try_flush_data", "return(0)").unwrap();

    let _ = cluster.run();

    for i in 0..10 {
        let k = format!("k{}", i);
        let v = format!("v{}", i);
        cluster.must_put(k.as_bytes(), v.as_bytes());
    }

    // Since we disable all observers, we can get nothing in either memory and disk.
    for i in 0..10 {
        let k = format!("k{}", i);
        let v = format!("v{}", i);
        check_key(
            &cluster,
            k.as_bytes(),
            v.as_bytes(),
            Some(false),
            Some(false),
            None,
        );
    }

    // We can read initial raft state, since we don't persist meta either.
    let r1 = cluster.get_region(b"k1").get_id();
    let prev_states = collect_all_states(&cluster, r1);

    fail::remove("on_post_exec_normal");
    fail::remove("on_post_exec_admin");
    for i in 10..20 {
        let k = format!("k{}", i);
        let v = format!("v{}", i);
        cluster.must_put(k.as_bytes(), v.as_bytes());
    }

    // Since we enable all observers, we can get in memory.
    // However, we get nothing in disk since we don't persist.
    for i in 10..20 {
        let k = format!("k{}", i);
        let v = format!("v{}", i);
        check_key(
            &cluster,
            k.as_bytes(),
            v.as_bytes(),
            Some(true),
            Some(false),
            None,
        );
    }

    let new_states = collect_all_states(&cluster, r1);
    must_altered_memory_apply_state(&prev_states, &new_states);
    must_unaltered_disk_apply_state(&prev_states, &new_states);

    std::thread::sleep(std::time::Duration::from_millis(20));
    fail::remove("try_flush_data");

    let prev_states = collect_all_states(&cluster, r1);
    // Write more after we force persist when CompactLog.
    for i in 20..30 {
        let k = format!("k{}", i);
        let v = format!("v{}", i);
        cluster.must_put(k.as_bytes(), v.as_bytes());
    }

    // We can read from mock-store's memory, we are not sure if we can read from
    // disk, since there may be or may not be a CompactLog.
    for i in 11..30 {
        let k = format!("k{}", i);
        let v = format!("v{}", i);
        check_key(&cluster, k.as_bytes(), v.as_bytes(), Some(true), None, None);
    }

    // Force a compact log to persist.
    let region_r = cluster.get_region("k1".as_bytes());
    let region_id = region_r.get_id();
    let req =
        test_raftstore::new_request_engine_meta(region_id, region_r.get_region_epoch().clone());
    let res = cluster
        .call_command_on_leader(req, Duration::from_secs(3))
        .unwrap();
    info!(
        "Send ENGINE_META commnad to trigger CompactLog, response: {:?}",
        res
    );
    // This CompactLog is trigger by ENGINE_META message.
    // However, it can trigger a persistence.
    for i in 11..30 {
        let k = format!("k{}", i);
        let v = format!("v{}", i);
        check_key(
            &cluster,
            k.as_bytes(),
            v.as_bytes(),
            Some(true),
            Some(true),
            None,
        );
    }

    let new_states = collect_all_states(&cluster, r1);
    must_altered_memory_apply_state(&prev_states, &new_states);
    must_altered_disk_apply_state(&prev_states, &new_states);

    // The CompactLog command is included.
    check_state(&new_states, |states: &States| {
        assert_eq!(
            states.in_disk_apply_state.get_commit_index(),
            states.in_disk_apply_state.get_applied_index()
        );
    });
    // `commit_index` is not set in in_memory_apply_state.
    // check_state(&new_states, |states: &States| {
    //     assert_eq!(states.in_memory_apply_state.get_commit_index(),
    // states.in_memory_apply_state.get_applied_index()); });

    cluster.shutdown();
    fail::remove("no_persist_compact_log");
}

#[test]
fn test_unsupport_admin_cmd() {
    // ComputeHash and VerifyHash shall be filtered.
    let (mut cluster, _pd_client) = new_mock_cluster(0, 3);

    cluster.run();

    cluster.must_put(b"k", b"v");
    let region = cluster.get_region("k".as_bytes());
    let region_id = region.get_id();

    let r = new_compute_hash_request();
    let req = test_raftstore::new_admin_request(region_id, region.get_region_epoch(), r);
    let _ = cluster
        .call_command_on_leader(req, Duration::from_secs(3))
        .unwrap();

    let r = new_verify_hash_request(vec![7, 8, 9, 0], 1000);
    let req = test_raftstore::new_admin_request(region_id, region.get_region_epoch(), r);
    let _ = cluster
        .call_command_on_leader(req, Duration::from_secs(3))
        .unwrap();

    cluster.must_put(b"k2", b"v2");
    check_key(&cluster, b"k2", b"v2", Some(true), None, None);
    cluster.shutdown();
}

#[test]
fn test_compact_log() {
    let (mut cluster, _pd_client) = new_mock_cluster(0, 3);

    disable_auto_gen_compact_log(&mut cluster);

    cluster.run();

    cluster.must_put(b"k", b"v");
    let region = cluster.get_region("k".as_bytes());
    let region_id = region.get_id();

    fail::cfg("on_empty_cmd_normal", "return").unwrap();
    fail::cfg("try_flush_data", "return(0)").unwrap();
    for i in 0..10 {
        let k = format!("k{}", i);
        let v = format!("v{}", i);
        cluster.must_put(k.as_bytes(), v.as_bytes());
    }
    for i in 0..10 {
        let k = format!("k{}", i);
        let v = format!("v{}", i);
        check_key(&cluster, k.as_bytes(), v.as_bytes(), Some(true), None, None);
    }

    std::thread::sleep(std::time::Duration::from_millis(500));
    let prev_state = collect_all_states(&cluster, region_id);

    let req = test_raftstore::new_request_engine_meta(region_id, region.get_region_epoch().clone());
    let res = cluster
        .call_command_on_leader(req, Duration::from_secs(3))
        .unwrap();
    // compact index should less than applied index
    assert!(!res.get_header().has_error(), "{:?}", res);

    // TODO(tiflash) Make sure compact log is filtered successfully.
    // Can be abstract to a retry function.
    std::thread::sleep(std::time::Duration::from_millis(500));

    // CompactLog is filtered, because we can't flush data.
    // However, we can still observe apply index advanced
    let new_state = collect_all_states(&cluster, region_id);
    must_altered_disk_apply_index(&prev_state, &new_state, 0);
    must_altered_memory_apply_index(&prev_state, &new_state, 1);
    must_unaltered_memory_truncated_state(&prev_state, &new_state);
    must_unaltered_disk_truncated_state(&prev_state, &new_state);

    fail::remove("on_empty_cmd_normal");
    fail::remove("try_flush_data");

    let prev_state = new_state;
    let req = test_raftstore::new_request_engine_meta(region_id, region.get_region_epoch().clone());
    let res = cluster
        .call_command_on_leader(req, Duration::from_secs(3))
        .unwrap();
    assert!(!res.get_header().has_error(), "{:?}", res);

    cluster.must_put(b"kz", b"vz");
    check_key(&cluster, b"kz", b"vz", Some(true), None, None);

    // CompactLog is not filtered
    let new_state = collect_all_states(&cluster, region_id);
    // compact log + (kz,vz)
    must_altered_memory_apply_index(&prev_state, &new_state, 2);
    must_altered_memory_truncated_state(&prev_state, &new_state);
    must_altered_disk_truncated_state(&prev_state, &new_state);

    cluster.shutdown();
}
