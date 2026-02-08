// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    path::Path,
    sync::{Arc, Mutex},
};

use pd_client::PdClient;
use test_rfstore::new_node_cluster;
use tikv_util::{config::ReadableSize, store::find_peer};

fn remove_latest_rlog_for_peer(rfengine_dir: &Path, peer_id: u64) -> Option<(u64, u64, u64)> {
    let mut ranges = vec![];
    for entry in fs::read_dir(rfengine_dir).ok()? {
        let entry = entry.ok()?;
        let file_name = entry.file_name();
        let file_name = file_name.to_string_lossy();
        if !file_name.ends_with(".rlog") {
            continue;
        }
        // rfengine rlog file name format:
        // <peer_id_hex>_<first_index_hex>_<last_index_hex>.rlog
        let mut parts = file_name.trim_end_matches(".rlog").split('_');
        let peer = u64::from_str_radix(parts.next()?, 16).ok()?;
        let first = u64::from_str_radix(parts.next()?, 16).ok()?;
        let last = u64::from_str_radix(parts.next()?, 16).ok()?;
        ranges.push((peer, first, last, entry.path()));
    }
    let mut target_ranges: Vec<_> = ranges
        .iter()
        .filter(|(peer, ..)| *peer == peer_id)
        .cloned()
        .collect();
    if target_ranges.is_empty() {
        return None;
    }
    // Remove the newest offloaded segment for this peer.
    target_ranges.sort_by_key(|(_, first, ..)| *first);
    let (peer, first, last, path) = target_ranges.pop()?;
    fs::remove_file(path).ok()?;
    Some((peer, first, last))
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
// Evidence chain in this single test:
// 1) Trigger witness: `file_system::sync_dir_error_injected` must fire on the
//    target store (proves source fault reached real production path).
// 2) Path witness: after `rfengine::compact_after_manifest_persist`, delete one
//    target peer `.rlog` only when (1) is true. This is state-equivalent to
//    "MANIFEST durable, `.rlog` entry missing after crash".
// 3) Effect witness: restart target store and observe recovery panic.
//
// Scope note:
// - We cannot deterministically force OS power-loss/page-cache loss in a
//   failpoint test, so step (2) uses state-equivalent surgery.
// - Other rfengine `sync_dir` call sites already propagate errors (`engine.rs`,
//   `writer.rs`, `manifest.rs`); this compact path is the one under test.
#[test]
fn test_rlog_loss_from_swallowed_sync_dir_error() {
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
    // Keep target store as leader so its rfengine path is hot.
    cluster.must_transfer_leader(region.get_id(), target_peer.clone());

    let target_rfengine_dir = cluster.engine_dirs[&target_node_id].path().join("rfengine");
    let target_rfengine_dir_matcher = {
        let dir_name = target_rfengine_dir
            .file_name()
            .unwrap_or_default()
            .to_string_lossy();
        let parent_name = target_rfengine_dir
            .parent()
            .and_then(|p| p.file_name())
            .unwrap_or_default()
            .to_string_lossy();
        format!("{}/{}", parent_name, dir_name)
    };
    // Inject only on the target rfengine dir, and only a few times to avoid
    // disturbing unrelated later sync_dir calls.
    fail::cfg(
        "file_system::sync_dir_error",
        &format!("3*return({})", target_rfengine_dir_matcher),
    )
    .unwrap();

    let sync_fault_hit = Arc::new(Mutex::new(false));
    let sync_fault_hit_cb = sync_fault_hit.clone();
    // Trigger witness: proves source fault really fired in production path.
    fail::cfg_callback("file_system::sync_dir_error_injected", move || {
        *sync_fault_hit_cb.lock().unwrap() = true;
    })
    .unwrap();

    let removed_rlog = Arc::new(Mutex::new(None::<(u64, u64, u64)>));
    let removed_rlog_cb = removed_rlog.clone();
    let sync_fault_hit_for_remove = sync_fault_hit.clone();
    let target_rfengine_dir_cb = target_rfengine_dir.clone();
    let target_peer_id = target_peer.get_id();
    // Path witness: run only after manifest write+fsync; delete rlog only if
    // source fault witness has fired.
    fail::cfg_callback("rfengine::compact_after_manifest_persist", move || {
        if !*sync_fault_hit_for_remove.lock().unwrap() {
            return;
        }
        // Delete once to keep the failure image deterministic.
        if removed_rlog_cb.lock().unwrap().is_some() {
            return;
        }
        if let Some((peer, first, last)) =
            remove_latest_rlog_for_peer(target_rfengine_dir_cb.as_path(), target_peer_id)
        {
            *removed_rlog_cb.lock().unwrap() = Some((peer, first, last));
        }
    })
    .unwrap();

    // Stop one follower to keep replication pressure and generate enough raft
    // log traffic to trigger compaction/offload quickly.
    cluster.stop_node(lagging_node_id);
    for i in 1..2000 {
        let k = format!("pre-k{:04}", i);
        let v = format!("pre-v{:04}", i).repeat(64);
        cluster.must_put(k.as_bytes(), v.as_bytes());
        // Poll sparsely to reduce lock contention in the hot write loop.
        if i % 5 == 0 && removed_rlog.lock().unwrap().is_some() {
            break;
        }
    }

    // Always clean failpoints to avoid contaminating later tests.
    fail::remove("file_system::sync_dir_error");
    fail::remove("file_system::sync_dir_error_injected");
    fail::remove("rfengine::compact_after_manifest_persist");

    assert!(
        *sync_fault_hit.lock().unwrap(),
        "sync_dir fault did not trigger"
    );
    assert!(
        removed_rlog.lock().unwrap().is_some(),
        "after-manifest callback did not remove rlog after sync_dir fault"
    );

    // Effect witness: in buggy code this restart panics during recovery
    // (`EntriesUnavailable` on missing offloaded rlog).
    cluster.stop_node(target_node_id);
    cluster.run_node(target_node_id).unwrap();
}
