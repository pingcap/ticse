// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use pd_client::PdClient;
use rfengine::RFENGINE_DFS_WORKER_HEALTHY_GAUGE;
use test_cloud_server::{
    alloc_node_id_vec, client::MutateOptions, must_wait, oss::prepare_dfs, ServerCluster,
};
use test_rfstore::new_node_cluster;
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

            if file_name_str.ends_with(".rlog") {
                if file_name_str.starts_with(&peer_prefix_clone) {
                    fs::remove_file(entry.path()).unwrap();
                    return;
                }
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
