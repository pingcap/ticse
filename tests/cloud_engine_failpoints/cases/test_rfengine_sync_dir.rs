// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use pd_client::PdClient;
use test_rfstore::new_node_cluster;
use tikv_util::{config::ReadableSize, store::find_peer};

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
        println!("[TEST] compact_before_sync_dir triggered, count={}", count);
        if count == 1 {
            println!("[TEST] Injecting sync_dir_error for first compact");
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
        println!(
            "[TEST] compact_after_manifest_persist triggered, count={}",
            count
        );
        if count != 1 {
            return;
        }

        println!("[TEST] Deleting rlog for count=1");
        println!(
            "[TEST] Looking for rlog files with prefix: {}",
            peer_prefix_clone
        );

        // Delete target peer's rlog files (simulate data loss)
        let entries = match fs::read_dir(rfengine_dir_clone.as_path()) {
            Ok(entries) => entries,
            Err(e) => {
                println!("[TEST] Failed to read rfengine dir: {:?}", e);
                return;
            }
        };

        let mut found = false;
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(_) => continue,
            };
            let file_name = entry.file_name();
            let file_name_str = file_name.to_string_lossy();

            if file_name_str.ends_with(".rlog") {
                println!("[TEST] Found rlog file: {}", file_name_str);
                if file_name_str.starts_with(&peer_prefix_clone) {
                    println!("[TEST] Matched! Deleting: {}", file_name_str);
                    match fs::remove_file(entry.path()) {
                        Ok(_) => {
                            println!("[TEST] Successfully deleted rlog: {}", file_name_str);
                            found = true;
                        }
                        Err(e) => println!("[TEST] Failed to delete rlog: {:?}", e),
                    }
                    return;
                }
            }
        }

        if !found {
            println!("[TEST] No matching rlog file found!");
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
