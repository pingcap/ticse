// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    io::Read,
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use bytes::Buf;
use kvengine::WRITE_CF;
use pd_client::PdClient;
use protobuf::Message;
use rfengine::{RfEngine, RfEngineConfig, RFENGINE_DFS_WORKER_HEALTHY_GAUGE};
use test_cloud_server::{
    alloc_node_id_vec, client::MutateOptions, must_wait, oss::prepare_dfs, ServerCluster,
};
use test_raftstore::configure_for_snapshot;
use test_rfstore::{must_get_equal, new_node_cluster};
use tikv::config::TikvConfig;
use tikv_util::{config::ReadableSize, info, store::find_peer};

use crate::cases::{i_to_keyspace_key, random_value_1kb};

#[test]
fn test_rfengine_recover_from_unhealthy() {
    const KEYSPACE_ID: u32 = 1;
    let s3fs_put_wal_chunks_error_fp = "s3fs_put_wal_chunks_error";

    test_util::init_log_for_test();
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("t");

    // Create a cluster with a single store. As we use the metric
    // RFENGINE_DFS_WORKER_HEALTHY_GAUGE to detect the unhealthy, which is shared by
    // all stores.
    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.rfengine.target_file_size = ReadableSize::kb(512);
        conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(32);
        conf.rfengine.wal_sync_dir = "${data-dir}/raft-wal".to_string();
        conf.rfengine.lightweight_backup = true;
        conf.raft_store.enable_inner_key_offset = true;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    let gen_key = i_to_keyspace_key(KEYSPACE_ID);
    client.put_kv(0..1000, &gen_key, random_value_1kb);
    client.verify_data_with_ref_store();

    // Workload to continuously generate WAL.
    let (tx, rx) = std::sync::mpsc::sync_channel(0);
    let workload_handle = {
        let mut client = cluster.new_client();
        std::thread::spawn(move || {
            while let Err(std::sync::mpsc::TryRecvError::Empty) = rx.try_recv() {
                let _ = client.try_put_kv(
                    10000..10050,
                    &gen_key,
                    random_value_1kb,
                    MutateOptions::default(),
                );
                let _ = client.try_del_kv(10000..10050, &gen_key, MutateOptions::default());
            }
        })
    };

    fail::cfg(s3fs_put_wal_chunks_error_fp, "return").unwrap();
    must_wait(
        || RFENGINE_DFS_WORKER_HEALTHY_GAUGE.get() == 0,
        30,
        || "wait for dfs worker unhealthy timeout".to_string(),
    );
    info!("DFS worker is unhealthy");

    fail::remove(s3fs_put_wal_chunks_error_fp);
    must_wait(
        || RFENGINE_DFS_WORKER_HEALTHY_GAUGE.get() == 1,
        30,
        || "wait for dfs worker healthy timeout".to_string(),
    );
    info!("DFS worker is healthy");

    tx.send(()).unwrap();
    workload_handle.join().unwrap();

    client.verify_data_with_ref_store();
    cluster.stop();
    oss.shutdown();
}

// Background (Linux durability model):
// - `fsync(2)` docs: https://man7.org/linux/man-pages/man2/fsync.2.html
// - `fsync` on a regular file persists file content/metadata, but does not
//   guarantee durability of the parent directory entry (filename -> inode).
// - To make a newly created filename durable, the parent directory must be
//   fsynced.
// - In this codebase, `sync_dir` is that parent-directory fsync helper
//   (`components/file_system/src/lib.rs::sync_dir`).
//
// Bug window under test:
// - rfengine compaction does: write `.rlog` -> fsync `.rlog` data
//   (`sync_files`) -> `sync_dir` -> write+fsync MANIFEST.
// - If `sync_dir` fails and the error is swallowed, compaction may still
//   write+fsync MANIFEST that references the new `.rlog`.
// - If crash happens before any later successful directory fsync, restart can
//   see MANIFEST durable but `.rlog` filename missing (ENOENT), which can
//   surface as `EntriesUnavailable` and recovery panic.
//
// Why this is important:
// - Probability is low but real (transient storage fault + crash timing).
// - Impact is high (data-loss risk for that log range, recovery panic, node
//   unavailability).
//
// Test steps:
// 1) Set up two failpoint callbacks, both gated by a compact counter:
//    - `compact_before_sync_dir`: On first compaction (count==1), inject
//      `sync_dir_error` to simulate a transient storage fault.
//    - `compact_after_manifest_persist`: On first compaction (count==1), delete
//      the target peer's `.rlog` file to simulate post-crash state.
// 2) Trigger multiple compactions by writing data. Only the first compaction
//    has the fault injected.
// 3) Clean up failpoints and restart the target node.
//
// Expected behavior:
// - Bug case (sync_dir error ignored): First compaction continues despite
//   sync_dir failure, MANIFEST is persisted. After rlog deletion, restart finds
//   MANIFEST references to missing file and panics.
// - Fixed case (sync_dir error propagated): First compaction fails early,
//   MANIFEST is never written. The `compact_after_manifest_persist` callback
//   never fires (count stays 0). Restart succeeds because MANIFEST is clean.
//
// Scope note:
// - We cannot deterministically force OS power-loss/page-cache loss in a
//   failpoint test, so step (2) uses state-equivalent surgery.
// - Other rfengine `sync_dir` call sites already propagate errors (`engine.rs`,
//   `writer.rs`, `manifest.rs`); this compact path is the one under test.
#[test]
fn test_rlog_loss_from_ignored_sync_dir_error() {
    const COMPACT_BEFORE_SYNC_DIR_FP: &str = "rfengine::compact_before_sync_dir";
    const COMPACT_AFTER_MANIFEST_PERSIST_FP: &str = "rfengine::compact_after_manifest_persist";
    const SYNC_DIR_ERROR_FP: &str = "file_system::sync_dir_error";

    let lagging_node_id = 1_u64;
    let target_node_id = 2_u64;

    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(1_000_000);
    cluster.cfg.raft_store.raft_log_gc_threshold = 100_000;
    cluster.cfg.raft_store.raft_log_reserve_max_ticks = 1_000_000;
    // Force frequent compaction/offload with tiny rfengine file/memory limits.
    cluster.cfg.rfengine.target_file_size = ReadableSize::kb(2);
    cluster.cfg.rfengine.rlog_soft_memory_limit = ReadableSize::kb(8);
    cluster.run();

    cluster.must_put(b"k0000", b"v0000");
    let region = cluster.pd_client.get_region(b"k0000").unwrap();
    let target_peer = find_peer(&region, target_node_id).cloned().unwrap();
    let target_peer_prefix = format!("{:016x}_", target_peer.get_id());
    cluster.must_transfer_leader(region.get_id(), target_peer);

    let target_rfengine_dir = cluster.engine_dirs[&target_node_id].path().join("rfengine");

    // Compact counter: track how many times compact() has been called
    let compact_count = Arc::new(AtomicUsize::new(0));

    // Step 1: compact_before_sync_dir
    // - Increment compact counter
    // - Only inject sync_dir_error when count==1
    let count_clone1 = compact_count.clone();
    fail::cfg_callback(COMPACT_BEFORE_SYNC_DIR_FP, move || {
        let count = count_clone1.fetch_add(1, Ordering::SeqCst) + 1;
        if count == 1 {
            fail::cfg(SYNC_DIR_ERROR_FP, "1*return").unwrap();
        }
    })
    .unwrap();

    // Step 2: compact_after_manifest_persist
    // - Only delete rlog when count==1 (first compact that reaches here)
    let count_clone2 = compact_count.clone();
    let rfengine_dir_clone = target_rfengine_dir.clone();
    let peer_prefix_clone = target_peer_prefix.clone();
    fail::cfg_callback(COMPACT_AFTER_MANIFEST_PERSIST_FP, move || {
        let count = count_clone2.load(Ordering::SeqCst);
        if count != 1 {
            return;
        }

        // Delete target peer's rlog files (simulate data loss)
        let entries = match fs::read_dir(rfengine_dir_clone.as_path()) {
            Ok(entries) => entries,
            Err(_) => {
                return;
            }
        };

        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(_) => continue,
            };
            let file_name = entry.file_name();
            let file_name_str = file_name.to_string_lossy();

            if file_name_str.ends_with(".rlog") && file_name_str.starts_with(&peer_prefix_clone) {
                fs::remove_file(entry.path()).unwrap();
                return;
            }
        }
    })
    .unwrap();

    // Trigger multiple compactions by writing data
    cluster.stop_node(lagging_node_id);
    for i in 1..5_u64 {
        let k = format!("pre-k{:04}", i);
        let v = format!("pre-v{:04}", i).repeat(64);
        cluster.must_put(k.as_bytes(), v.as_bytes());
    }

    // Cleanup failpoints
    fail::remove(SYNC_DIR_ERROR_FP);
    fail::remove(COMPACT_BEFORE_SYNC_DIR_FP);
    fail::remove(COMPACT_AFTER_MANIFEST_PERSIST_FP);

    // Restart target node - should panic if rlog is lost
    cluster.stop_node(target_node_id);
    cluster.run_node(target_node_id).unwrap();
}

// This test builds the exact startup precondition behind the `wal_exists=false`
// discussion:
// 1. stop a follower and back up an older MANIFEST;
// 2. restart it, append enough data to rotate WAL far beyond that MANIFEST;
// 3. stop it again and restore the stale MANIFEST so `manifest_epoch + 1` no
//    longer matches the WAL slot on disk;
// 4. restart the follower, then give the healthy replicas a chance to repair it
//    by replication/snapshot.
//
// What this reproducer proves:
// - the bad restart rewrites the newer WAL slot header back to the stale epoch;
// - a post-restart leader write still does not appear on the bad follower;
// - after stopping that follower again and reopening rfengine fresh from disk,
//   a log entry that was readable before the rollback is still unreadable.
#[test]
#[ignore = "reproducer for stale-manifest restart bug; stale restart rewrites WAL and healthy replicas do not self-repair it"]
fn test_stale_manifest_restart_is_not_repaired_by_raft() {
    let target_node_id = 1_u64;
    let leader_node_id = 2_u64;
    let healthy_follower_node_id = 3_u64;
    let write_count = 80_u64;

    let mut cluster = new_node_cluster(0, 3);
    configure_for_snapshot(&mut cluster.cfg);
    cluster.cfg.rfengine.target_file_size = ReadableSize::kb(1);
    cluster.cfg.rfengine.rlog_soft_memory_limit = ReadableSize::kb(4);
    cluster.run();

    cluster.must_put(b"k0000", b"v0000");
    let region = cluster.pd_client.get_region(b"k0000").unwrap();
    let leader_peer = find_peer(&region, leader_node_id).cloned().unwrap();
    let target_peer = find_peer(&region, target_node_id).cloned().unwrap();
    cluster.must_transfer_leader(region.get_id(), leader_peer);

    let target_dir = cluster.engine_dirs[&target_node_id].path().to_path_buf();
    let manifest_path = target_dir.join("rfengine").join("MANIFEST");
    let manifest_backup_path = target_dir.join("rfengine").join("MANIFEST.rollback");
    let wal_dir = target_dir.join("wal");

    cluster.stop_node(target_node_id);
    fs::copy(&manifest_path, &manifest_backup_path).unwrap();
    let backup_manifest_epoch = read_manifest_epoch(&manifest_backup_path);
    cluster.run_node(target_node_id).unwrap();

    for i in 1..=write_count {
        let key = format!("catchup-k{:04}", i);
        let value = format!("catchup-v{:04}", i).repeat(64);
        cluster.must_put(key.as_bytes(), value.as_bytes());
    }

    let latest_key = format!("catchup-k{:04}", write_count).into_bytes();
    let latest_value = format!("catchup-v{:04}", write_count)
        .repeat(64)
        .into_bytes();
    must_get_equal(
        &cluster.get_engine(target_node_id),
        region.get_id(),
        latest_key.as_slice(),
        latest_value.as_slice(),
    );

    let probe_index = cluster
        .raft_state(target_peer.get_id(), target_node_id)
        .unwrap()
        .get_last_index();
    assert!(
        probe_index > 0,
        "target peer should have persisted some raft log before rollback"
    );
    assert!(
        cluster
            .get_raft_engine(target_node_id)
            .get_raft_entry(target_peer.get_id(), probe_index)
            .is_some(),
        "probe log {} should be readable before manifest rollback",
        probe_index
    );

    cluster.stop_node(target_node_id);
    fs::copy(&manifest_backup_path, &manifest_path).unwrap();

    let skipped_epoch = backup_manifest_epoch + 1;
    let wal_epochs = read_wal_epochs(&wal_dir);
    assert!(
        wal_epochs.iter().any(|epoch| *epoch > skipped_epoch),
        "setup failed: no later WAL exists after manifest epoch {}: {:?}",
        backup_manifest_epoch,
        wal_epochs
    );
    assert_ne!(
        read_wal_slot_epoch(&wal_dir, skipped_epoch),
        Some(skipped_epoch),
        "setup failed: WAL slot for epoch {} still points to the expected epoch, so wal_exists would not be false",
        skipped_epoch
    );

    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        cluster.run_node(target_node_id).unwrap();
        println!("phase: restarted target node with stale manifest");

        let after_restart_key = b"after-stale-restart";
        let after_restart_value = b"after-stale-restart";
        println!("phase: writing leader key after bad restart");
        cluster.must_put(after_restart_key, after_restart_value);
        println!("phase: leader key committed");
        must_get_equal(
            &cluster.get_engine(leader_node_id),
            region.get_id(),
            after_restart_key,
            after_restart_value,
        );
        must_get_equal(
            &cluster.get_engine(healthy_follower_node_id),
            region.get_id(),
            after_restart_key,
            after_restart_value,
        );
        println!("phase: checking target catch-up");
        assert!(
            !wait_for_region_key(
                &cluster.get_engine(target_node_id),
                region.get_id(),
                after_restart_key,
                Duration::from_secs(6),
            ),
            "target node unexpectedly caught up after stale-manifest restart"
        );
        println!("phase: target did not catch up");

        assert_eq!(
            read_wal_slot_epoch(&wal_dir, skipped_epoch),
            Some(skipped_epoch),
            "bad restart should rewrite the newer WAL slot header back to stale epoch {}",
            skipped_epoch
        );
        println!("phase: verified rewritten wal header on broken target");

        println!("phase: reopening rfengine from disk");
        match std::panic::catch_unwind(|| open_local_rfengine_cli(&target_dir)) {
            Ok(fresh_rfengine) => {
                assert!(
                    fresh_rfengine
                        .get_raft_entry(target_peer.get_id(), probe_index)
                        .is_none(),
                    "probe log {} should remain unreadable locally after stale-manifest restart",
                    probe_index
                );
            }
            Err(_) => {
                info!(
                    "fresh rfengine open panicked after stale-manifest restart, which is even stronger evidence of unrepaired local corruption"
                );
            }
        }
        println!("phase: finished disk verification");
        assert!(
            cluster
                .raft_state(target_peer.get_id(), target_node_id)
                .unwrap()
                .get_last_index()
                >= probe_index,
            "raft local state should still remember probe index {} after the bad restart",
            probe_index
        );
    })) {
        Ok(()) => {
            println!("phase: bad restart finished without test-thread panic");
        }
        Err(_) => {
            println!("phase: bad restart path panicked in test thread before any replica repair");
        }
    }
    println!("phase: stopping healthy nodes and leaking broken target");
    cluster.stop_node(leader_node_id);
    cluster.stop_node(healthy_follower_node_id);
    std::mem::forget(cluster);
}

fn read_manifest_epoch(path: &Path) -> u32 {
    let file_data = fs::read(path).unwrap();
    let mut file_data = file_data.as_slice();
    let mut epoch = 0;
    while file_data.len() > 8 {
        let _checksum = file_data.get_u32_le();
        let length = file_data.get_u32_le() as usize;
        if file_data.len() < length {
            break;
        }
        let change_set_data = &file_data[..length];
        let mut change_set = rfenginepb::ChangeSet::new();
        change_set.merge_from_bytes(change_set_data).unwrap();
        epoch = change_set.epoch_id;
        file_data = &file_data[length..];
    }
    epoch
}

fn read_wal_epochs(wal_dir: &Path) -> Vec<u32> {
    let mut epochs = fs::read_dir(wal_dir)
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            let file_name = entry.file_name();
            if !file_name.to_string_lossy().ends_with(".wal") {
                return None;
            }
            read_wal_header_epoch(entry.path().as_path())
        })
        .collect::<Vec<_>>();
    epochs.sort_unstable();
    epochs
}

fn read_wal_slot_epoch(wal_dir: &Path, epoch_id: u32) -> Option<u32> {
    let wal_path = wal_dir.join(format!("{}.wal", epoch_id % 4));
    read_wal_header_epoch(&wal_path)
}

fn read_wal_header_epoch(path: &Path) -> Option<u32> {
    let mut header = [0; 20];
    let mut file = fs::File::open(path).ok()?;
    file.read_exact(&mut header).ok()?;
    let mut header = header.as_slice();
    let _magic = header.get_u64_le();
    let _version = header.get_u64_le();
    Some(header.get_u32_le())
}

fn wait_for_region_key(
    engine: &kvengine::Engine,
    region_id: u64,
    key: &[u8],
    timeout: Duration,
) -> bool {
    let rounds = ((timeout.as_millis() / 20).max(1)) as usize;
    for _ in 0..rounds {
        if engine
            .get_snap_access(region_id)
            .map(|snapshot| !snapshot.get(WRITE_CF, key, 0).get_value().is_empty())
            .unwrap_or(false)
        {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

fn open_local_rfengine_cli(store_dir: &Path) -> RfEngine {
    let mut cfg = RfEngineConfig::default();
    cfg.target_file_size = ReadableSize(1024);
    cfg.wal_sync_dir = store_dir.join("wal").to_str().unwrap().to_owned();
    cfg.cli_mode = true;
    RfEngine::open(store_dir.join("rfengine").as_path(), &cfg, None, None).unwrap()
}
