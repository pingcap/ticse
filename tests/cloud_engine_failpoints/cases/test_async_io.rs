// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use kvproto::raft_serverpb::PeerState;
use pd_client::PdClient;
use test_rfstore::*;
use tikv_util::{config::ReadableDuration, store::find_peer};

#[test]
fn test_rfstore_async_io_commit_without_leader_persist() {
    let mut cluster = new_node_cluster(2, 3);
    cluster.cfg.raft_store.max_apply_unpersisted_log_limit = 0;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    let region = pd_client.get_region(b"k1").unwrap();
    let peer_1 = find_peer(&region, 1).cloned().unwrap();

    cluster.must_put(b"k1", b"v1");
    cluster.must_transfer_leader(region.get_id(), peer_1);

    let raft_before_save_on_store_1_fp = "rfstore_before_save_on_store_1";
    fail::cfg(raft_before_save_on_store_1_fp, "pause").unwrap();

    for i in 2..10 {
        let _ = cluster
            .async_put(format!("k{}", i).as_bytes(), b"v1")
            .unwrap();
    }

    // Although leader can not persist entries, these entries can be committed
    must_get_equal(&cluster.get_engine(2), region.id, b"k9", b"v1");
    must_get_equal(&cluster.get_engine(3), region.id, b"k9", b"v1");
    // For now, entries must be applied after persisting
    must_get_none(&cluster.get_engine(1), region.id, b"k9");

    fail::remove(raft_before_save_on_store_1_fp);
    must_get_equal(&cluster.get_engine(3), region.id, b"k9", b"v1");
}

#[test]
fn test_rfstore_async_io_apply_without_leader_persist() {
    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.cmd_batch_concurrent_ready_max_count = 0;
    cluster.cfg.raft_store.store_io_pool_size = 1;
    cluster.cfg.raft_store.max_apply_unpersisted_log_limit = 10000;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    let region = pd_client.get_region(b"k1").unwrap();
    let peer_1 = find_peer(&region, 1).cloned().unwrap();

    cluster.must_transfer_leader(region.get_id(), peer_1);
    cluster.must_put(b"k1", b"v1");

    let raft_before_save_on_store_1_fp = "rfstore_before_save_on_store_1";
    // Skip persisting to simulate raft log persist lag but not block node restart.
    fail::cfg(raft_before_save_on_store_1_fp, "return").unwrap();

    for i in 2..10 {
        let _ = cluster
            .async_put(format!("k{}", i).as_bytes(), b"v1")
            .unwrap();
    }

    // All node can apply these entries.
    for i in 1..=3 {
        must_get_equal(&cluster.get_engine(i), region.id, b"k9", b"v1");
    }

    cluster.stop_node(1);
    fail::remove(raft_before_save_on_store_1_fp);

    // Node 1 can recover successfully.
    cluster.run_node(1).unwrap();

    cluster.must_put(b"k1", b"v2");
    std::thread::sleep(std::time::Duration::from_millis(100));
    for i in 1..=3 {
        must_get_equal(&cluster.get_engine(i), region.id, b"k1", b"v2");
    }
}

#[test]
fn test_recover_skip_replay_huge_gap_peer_rejoin_after_restart() {
    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.cmd_batch_concurrent_ready_max_count = 0;
    cluster.cfg.raft_store.store_io_pool_size = 1;
    cluster.cfg.raft_store.max_apply_unpersisted_log_limit = 10000;
    cluster.cfg.raft_store.raft_log_gc_threshold = 50;
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(100000);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(50);
    // Force huge-gap peers to skip foreground replay during startup.
    cluster.cfg.kvengine.recover_skip_replay_threshold = Some(10);

    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    let region = pd_client.get_region(b"k1").unwrap();
    let peer_1 = find_peer(&region, 1).cloned().unwrap();
    let peer_1_id = peer_1.get_id();

    cluster.must_transfer_leader(region.get_id(), peer_1);
    cluster.must_put(b"k1", b"v1");

    let raft_before_save_on_store_1_fp = "rfstore_before_save_on_store_1";
    // Skip persisting to make preprocessed index move much faster than persisted
    // applied state.
    fail::cfg(raft_before_save_on_store_1_fp, "return").unwrap();

    for i in 2..200 {
        let _ = cluster
            .async_put(format!("k{}", i).as_bytes(), b"v_lag")
            .unwrap();
    }

    // Entries are already visible from apply path on all nodes before restart.
    for i in 1..=3 {
        must_get_equal(&cluster.get_engine(i), region.id, b"k199", b"v_lag");
    }

    cluster.stop_node(1);
    fail::remove(raft_before_save_on_store_1_fp);

    // Advance leader replicas while node 1 is down, so rejoin requires catch-up.
    for i in 200..420 {
        cluster.must_put(format!("k{}", i).as_bytes(), b"v_new");
    }
    std::thread::sleep(std::time::Duration::from_millis(200));

    cluster.run_node(1).unwrap();

    // Ensure local peer is not tombstoned after restart.
    let mut seen_non_tombstone = false;
    for _ in 0..200 {
        if let Some(state) = cluster.region_local_state(peer_1_id, 1) {
            assert_ne!(
                state.get_state(),
                PeerState::Tombstone,
                "peer {} on store 1 should not be tombstoned on huge-gap recovery skip",
                peer_1_id
            );
            seen_non_tombstone = true;
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(
        seen_non_tombstone,
        "peer {} local state not found on restarted store 1",
        peer_1_id
    );

    // Ensure membership still uses the same local peer id (no remove/re-add
    // deadlock path).
    let region_after = pd_client.get_region(b"k1").unwrap();
    let peer_after = find_peer(&region_after, 1).unwrap();
    assert_eq!(peer_after.get_id(), peer_1_id);

    // Verify restarted peer catches up through normal raft flow after restart.
    must_get_equal(&cluster.get_engine(1), region.id, b"k419", b"v_new");
    cluster.must_put(b"k_rejoin", b"v_rejoin");
    for i in 1..=3 {
        must_get_equal(&cluster.get_engine(i), region.id, b"k_rejoin", b"v_rejoin");
    }
}
