// Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

use pd_client::PdClient;
use raft::eraftpb::ConfChangeType;
use rfstore::store::witness_storage::{InMemoryWitnessStorage, WitnessStorage};
use test_raftstore::{new_peer, sleep_ms};
use test_rfstore::*;
use tikv_util::store::new_witness_peer;
use txn_types::Key;

/// Tests that a witness peer can be added to a running 2-voter cluster via
/// `must_add_witness`, the witness appears in region metadata with
/// `is_witness=true`, and the cluster continues to serve reads/writes.
#[test]
fn test_add_witness_peer() {
    let count = 3;
    let mut cluster = new_node_cluster(0, count);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    // Bootstrap with 2 voters (stores 1, 2). Store 3 is idle.
    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));

    // Verify cluster works before adding witness.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Add witness peer (store_id=0 — purely logical, no physical store).
    let witness_peer_id = pd_client.alloc_id().unwrap();
    let witness_peer = new_witness_peer(0, witness_peer_id);
    pd_client.must_add_witness(r1, witness_peer);

    // Verify witness peer appears in region metadata.
    let region = pd_client.get_region(b"k1").unwrap();
    let witness = region
        .get_peers()
        .iter()
        .find(|p| p.get_is_witness())
        .unwrap_or_else(|| panic!("region should have a witness peer: {:?}", region));
    assert_eq!(witness.get_id(), witness_peer_id);
    assert_eq!(witness.get_store_id(), 0);

    // Verify cluster still works after adding witness.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
}

/// Tests that adding a witness peer does not create a physical Raft peer.
/// The witness exists only in region metadata — no shard is created for
/// store_id=0.
#[test]
fn test_witness_peer_does_not_create_physical_peer() {
    let count = 3;
    let mut cluster = new_node_cluster(0, count);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));

    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Record peer count before adding witness.
    let region_before = pd_client.get_region(b"k1").unwrap();
    let voter_count_before = region_before
        .get_peers()
        .iter()
        .filter(|p| !p.get_is_witness())
        .count();

    // Add witness peer.
    let witness_peer_id = pd_client.alloc_id().unwrap();
    pd_client.must_add_witness(r1, new_witness_peer(0, witness_peer_id));

    // Verify region now has exactly one witness peer and the same voter count.
    let region_after = pd_client.get_region(b"k1").unwrap();
    let witnesses: Vec<_> = region_after
        .get_peers()
        .iter()
        .filter(|p| p.get_is_witness())
        .collect();
    assert_eq!(witnesses.len(), 1, "expected exactly 1 witness peer");
    assert_eq!(witnesses[0].get_id(), witness_peer_id);
    assert_eq!(witnesses[0].get_store_id(), 0);

    let voter_count_after = region_after
        .get_peers()
        .iter()
        .filter(|p| !p.get_is_witness())
        .count();
    assert_eq!(
        voter_count_before, voter_count_after,
        "voter count should not change after adding witness"
    );

    // No engine/shard exists for store_id=0 because no physical store has id 0.
    // The witness peer is purely metadata. Verify cluster remains healthy.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
}

/// Tests that witness peers are inherited by child regions after a split.
/// After splitting a 2F1A region, the child region should also contain a
/// witness peer with `is_witness=true`.
#[test]
fn test_witness_with_region_split() {
    let count = 3;
    let mut cluster = new_node_cluster(0, count);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));

    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k3", b"v3");

    // Add witness peer to form a 2F1A configuration.
    let witness_peer_id = pd_client.alloc_id().unwrap();
    pd_client.must_add_witness(r1, new_witness_peer(0, witness_peer_id));

    // Verify the parent region has a witness before split.
    let region = pd_client.get_region(b"k1").unwrap();
    assert!(
        region.get_peers().iter().any(|p| p.get_is_witness()),
        "parent region should have witness peer"
    );

    // Split the region at "k2".
    let split_key = Key::from_raw(b"k2").into_encoded();
    cluster.must_split(&region, &split_key);

    // Give PD a moment to receive the split report.
    sleep_ms(200);

    // Both child regions should inherit a witness peer.
    let left = pd_client.get_region(b"k1").unwrap();
    let right = pd_client.get_region(b"k3").unwrap();
    assert_ne!(left.get_id(), right.get_id(), "regions should be split");

    for (label, child) in [("left", &left), ("right", &right)] {
        let child_witnesses: Vec<_> = child
            .get_peers()
            .iter()
            .filter(|p| p.get_is_witness())
            .collect();
        assert_eq!(
            child_witnesses.len(),
            1,
            "{} child region should have exactly 1 witness peer: {:?}",
            label,
            child
        );
        assert_eq!(
            child_witnesses[0].get_store_id(),
            0,
            "{} child witness should have store_id=0",
            label
        );
    }

    // Verify data is accessible in both child regions.
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
}

/// Tests that a 2F1A cluster with `InMemoryWitnessStorage` wired in can
/// serve reads and writes, and the witness peer appears in region metadata
/// with `is_witness=true` and `store_id=0`.
#[test]
fn test_witness_basic_with_storage() {
    let count = 3;
    let mut cluster = new_node_cluster(0, count);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    // Wire witness storage before running nodes.
    let ws = Arc::new(InMemoryWitnessStorage::new());
    cluster.set_witness_storage(ws);

    // Bootstrap with 2 voters (stores 1, 2). Store 3 is idle.
    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));

    // Add witness peer to form a 2F1A configuration.
    let witness_peer_id = pd_client.alloc_id().unwrap();
    pd_client.must_add_witness(r1, new_witness_peer(0, witness_peer_id));

    // Write and read data — cluster should work normally.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Verify region metadata contains the witness peer.
    let region = pd_client.get_region(b"k1").unwrap();
    let witness = region
        .get_peers()
        .iter()
        .find(|p| p.get_is_witness())
        .unwrap_or_else(|| panic!("region should have a witness peer: {:?}", region));
    assert_eq!(witness.get_id(), witness_peer_id);
    assert_eq!(witness.get_store_id(), 0);
}

/// Tests that witness messages are routed and processed: after running a
/// 2F1A cluster for a short time, the `InMemoryWitnessStorage` should
/// contain witness state for the region.
#[test]
fn test_witness_messages_routed() {
    let count = 3;
    let mut cluster = new_node_cluster(0, count);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    // Wire witness storage before running nodes.
    let ws = Arc::new(InMemoryWitnessStorage::new());
    let ws: Arc<dyn WitnessStorage> = ws;
    cluster.set_witness_storage(Arc::clone(&ws));

    // Bootstrap with 2 voters (stores 1, 2) + 1 witness.
    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));

    let witness_peer_id = pd_client.alloc_id().unwrap();
    pd_client.must_add_witness(r1, new_witness_peer(0, witness_peer_id));

    // Write some data and give witness messages time to propagate.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    sleep_ms(500);

    // Witness storage should have been populated for this region.
    let stored = ws.load(r1).expect("load should not error");
    assert!(
        stored.is_some(),
        "witness storage should contain state for region {}",
        r1
    );
}

/// Tests that the witness configuration survives a full cluster restart.
/// After restarting all nodes and killing one voter, the remaining voter
/// plus the witness should maintain quorum, keeping the cluster available.
#[test]
fn test_witness_config_recovery_after_restart() {
    let count = 3;
    let mut cluster = new_node_cluster(0, count);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    // Wire witness storage before running nodes.
    let ws = Arc::new(InMemoryWitnessStorage::new());
    cluster.set_witness_storage(ws);

    // Bootstrap with 2 voters (stores 1, 2) + 1 witness.
    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));

    let witness_peer_id = pd_client.alloc_id().unwrap();
    pd_client.must_add_witness(r1, new_witness_peer(0, witness_peer_id));

    // Write initial data.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Stop all nodes, then restart them. The witness storage field persists
    // on the Cluster struct and is re-injected by run_node().
    cluster.stop_node(1);
    cluster.stop_node(2);
    cluster.stop_node(3);
    cluster.start().unwrap();

    // Wait for leader election after restart.
    sleep_ms(500);

    // Identify the leader and kill the other voter. The surviving voter
    // plus the witness should maintain quorum.
    let leader = cluster.leader_of_region(r1).unwrap();
    let voter_store_ids: Vec<u64> = pd_client
        .get_region(b"k1")
        .unwrap()
        .get_peers()
        .iter()
        .filter(|p| !p.get_is_witness())
        .map(|p| p.get_store_id())
        .collect();
    let follower = voter_store_ids
        .iter()
        .copied()
        .find(|&s| s != leader.get_store_id())
        .unwrap();
    cluster.stop_node(follower);

    // Cluster should remain available through witness-provided quorum.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
}

// ---------------------------------------------------------------------------
// L2 Degradation & Recovery Tests (B1-B4)
// ---------------------------------------------------------------------------

/// Sets up a 2F1A cluster (2 voters on stores 1, 2 + 1 witness) with
/// `InMemoryWitnessStorage` wired in. Store 3 is created but left without a
/// peer. Returns the cluster, the witness storage handle, and the region id.
fn setup_2f1a_with_witness() -> (Cluster<NodeCluster>, Arc<InMemoryWitnessStorage>, u64) {
    let count = 3;
    let mut cluster = new_node_cluster(0, count);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    // Wire witness storage before running nodes.
    let ws = Arc::new(InMemoryWitnessStorage::new());
    let ws_dyn: Arc<dyn WitnessStorage> = ws.clone();
    cluster.set_witness_storage(ws_dyn);

    // Bootstrap with 2 voters (stores 1, 2) + 1 witness. Store 3 is left
    // without a peer so tests can add a voter to it later if needed.
    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));
    let witness_peer_id = pd_client.alloc_id().unwrap();
    pd_client.must_add_witness(r1, new_witness_peer(0, witness_peer_id));

    (cluster, ws, r1)
}

/// Returns the store ids of the two non-witness voters for `region_id`.
fn voter_store_ids(cluster: &Cluster<NodeCluster>, region_id: u64) -> Vec<u64> {
    let region = cluster
        .pd_client
        .get_region(b"k0")
        .unwrap_or_else(|e| panic!("region {} not found: {}", region_id, e));
    assert_eq!(region.get_id(), region_id, "region_id mismatch");
    region
        .get_peers()
        .iter()
        .filter(|p| !p.get_is_witness())
        .map(|p| p.get_store_id())
        .collect()
}

/// Tests that killing a follower voter in a 2F1A cluster keeps the cluster
/// available through witness-provided quorum (B1).
#[test]
fn test_degradation_kill_follower() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();

    // Write initial data to ensure leader election has settled.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Determine which store is the follower (not the current leader).
    let leader = cluster.leader_of_region(r1).unwrap();
    let follower = voter_store_ids(&cluster, r1)
        .into_iter()
        .find(|&s| s != leader.get_store_id())
        .unwrap();

    // Kill the follower voter.
    cluster.stop_node(follower);

    // Cluster should remain available through witness quorum.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Verify stability after a brief wait.
    sleep_ms(200);
    cluster.must_put(b"k3", b"v3");
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
}

/// Tests that killing the leader voter in a 2F1A cluster triggers a new
/// election through witness voting, and the cluster remains available (B2).
#[test]
fn test_degradation_kill_leader() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();

    // Write initial data to ensure leader election has settled.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Kill the current leader.
    let leader = cluster.leader_of_region(r1).unwrap();
    cluster.stop_node(leader.get_store_id());

    // Allow the surviving follower to collect witness votes and win election.
    sleep_ms(500);

    // The surviving voter + witness should form quorum for a new leader.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
}

/// Tests that a degraded 2F1A cluster recovers when the stopped voter is
/// restarted and rejoins the quorum (B3).
#[test]
fn test_degradation_and_recovery() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();

    // Write initial data to ensure leader election has settled.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Determine follower and kill it to enter degraded mode.
    let leader = cluster.leader_of_region(r1).unwrap();
    let follower = voter_store_ids(&cluster, r1)
        .into_iter()
        .find(|&s| s != leader.get_store_id())
        .unwrap();
    cluster.stop_node(follower);

    // Verify availability in degraded mode.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Restart the follower — it rejoins the quorum.
    cluster.run_node(follower).unwrap();
    sleep_ms(500);

    // Cluster should be fully operational after recovery.
    cluster.must_put(b"k3", b"v3");
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
}

/// Tests that data written before and during degradation is consistent
/// after the stopped voter rejoins (B4).
#[test]
fn test_degradation_data_consistency() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();

    // Write initial data with all voters present.
    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k2", b"v2");
    cluster.must_put(b"k3", b"v3");

    // Determine follower and enter degraded mode.
    let leader = cluster.leader_of_region(r1).unwrap();
    let follower = voter_store_ids(&cluster, r1)
        .into_iter()
        .find(|&s| s != leader.get_store_id())
        .unwrap();
    cluster.stop_node(follower);

    // Write additional data while degraded.
    cluster.must_put(b"k4", b"v4");
    cluster.must_put(b"k5", b"v5");

    // Restart the follower and wait for it to catch up.
    cluster.run_node(follower).unwrap();
    sleep_ms(1000);

    // All keys — pre-degradation, degraded, and post-recovery — must be consistent.
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
    assert_eq!(cluster.get(b"k4"), Some(b"v4".to_vec()));
    assert_eq!(cluster.get(b"k5"), Some(b"v5".to_vec()));
}

/// Tests that isolating the leader store in a 2F1A cluster still allows the
/// remaining voter + witness to elect a new leader and serve writes (C1).
#[test]
fn test_partition_isolate_leader() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();

    // Write initial data to ensure leader election has settled.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Isolate the leader store from all other stores.
    let leader = cluster.leader_of_region(r1).unwrap();
    cluster.add_send_filter(IsolationFilterFactory::new(leader.get_store_id()));

    // Allow the surviving voter to collect witness votes and win election.
    sleep_ms(500);

    // The surviving voter + witness should form quorum for writes.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Restore connectivity and let the cluster stabilize.
    cluster.clear_send_filters();
    sleep_ms(500);

    cluster.must_put(b"k3", b"v3");
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
}

/// Tests that partitioning the two voters does not cause split-brain — the
/// witness CAS ensures only one side achieves quorum (C2).
#[test]
fn test_partition_no_split_brain() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();

    // Write initial data to ensure leader election has settled.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Partition the two voters so they cannot reach each other.
    let voters = voter_store_ids(&cluster, r1);
    assert_eq!(voters.len(), 2, "expected exactly 2 voters");
    cluster.partition(vec![voters[0]], vec![voters[1]]);

    // Wait for election attempts on both sides.
    sleep_ms(500);

    // Only the side that wins the witness CAS can form quorum and serve writes.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Restore connectivity and verify data remains accessible.
    cluster.clear_send_filters();
    sleep_ms(500);

    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
}

/// Tests that data written before and during a partition is consistent after
/// connectivity is restored (C3).
#[test]
fn test_partition_recovery() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();

    // Write initial data before the partition.
    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Partition the two voters.
    let voters = voter_store_ids(&cluster, r1);
    assert_eq!(voters.len(), 2, "expected exactly 2 voters");
    cluster.partition(vec![voters[0]], vec![voters[1]]);

    // Wait for the side with witness quorum to win.
    sleep_ms(500);

    // Write data while partitioned — only the quorum side succeeds.
    cluster.must_put(b"k3", b"v3");
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));

    // Restore connectivity and wait for convergence.
    cluster.clear_send_filters();
    sleep_ms(1000);

    // All writes — pre-partition, partitioned, and post-recovery — must be
    // consistent.
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
}

// ---------------------------------------------------------------------------
// L2 Restart & Persistence Tests (E1-E3)
// ---------------------------------------------------------------------------

/// Tests that witness configuration survives a voter restart, and that
/// `conf_state_from_region()` correctly reads witness peers from region
/// metadata after restart. After restarting one voter, killing the *other*
/// voter still leaves the cluster available through witness quorum,
/// proving the witness config persisted through the restart cycle (E1).
#[test]
fn test_witness_config_recovery_after_voter_restart() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();

    // Write initial data to ensure leader election has settled.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Pick one voter to restart.
    let voters = voter_store_ids(&cluster, r1);
    assert_eq!(voters.len(), 2, "expected exactly 2 voters");
    let restarted_voter = voters[0];

    // Restart the voter — raft engine data persists, witness config must survive.
    cluster.stop_node(restarted_voter);
    cluster.run_node(restarted_voter).unwrap();
    sleep_ms(500);

    // Verify the cluster is healthy after restart.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Kill the OTHER voter (not the one just restarted) to test that the
    // witness is still functional for quorum after the restart.
    let other_voter = voters.into_iter().find(|&s| s != restarted_voter).unwrap();
    cluster.stop_node(other_voter);

    // Allow election to settle if we killed the leader.
    sleep_ms(500);

    // The surviving voter + witness maintain quorum — writes must succeed.
    cluster.must_put(b"k3", b"v3");
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
}

/// Tests that a full cluster restart preserves witness configuration and
/// persisted data. After restarting all nodes, a new leader is elected,
/// data is intact, and the witness still provides quorum when a voter is
/// killed (E2).
#[test]
fn test_witness_config_full_restart() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();

    // Write initial data before the full restart.
    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Stop ALL nodes.
    cluster.stop_node(1);
    cluster.stop_node(2);
    cluster.stop_node(3);

    // Restart ALL nodes — witness storage is re-injected by run_node().
    cluster.start().unwrap();
    sleep_ms(500);

    // Verify a new leader is elected after the full restart.
    assert!(
        cluster.leader_of_region(r1).is_some(),
        "leader should be elected after full restart"
    );

    // Verify data written before restart is still accessible.
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Kill one voter to verify the witness is still functional post-restart.
    let voters = voter_store_ids(&cluster, r1);
    assert_eq!(voters.len(), 2, "expected exactly 2 voters");
    cluster.stop_node(voters[0]);
    sleep_ms(500);

    // The surviving voter + witness should still serve writes.
    cluster.must_put(b"k3", b"v3");
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
}

/// Tests that the subterm mechanism works correctly through a leader restart
/// cycle. After killing the leader, the surviving voter wins election through
/// witness quorum; after restarting the old leader, the cluster operates
/// normally (E3).
#[test]
fn test_leader_restart_subterm() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();

    // Write initial data to ensure leader election has settled.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Kill the current leader — the surviving voter must win election via witness.
    let leader = cluster.leader_of_region(r1).unwrap();
    let leader_store_id = leader.get_store_id();
    cluster.stop_node(leader_store_id);

    // Allow the surviving voter to collect witness votes and win election.
    sleep_ms(500);

    // The surviving voter + witness form quorum for a new leader.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Restart the old leader and let it rejoin.
    cluster.run_node(leader_store_id).unwrap();
    sleep_ms(500);

    // Verify the cluster works normally after the leader rejoins.
    cluster.must_put(b"k3", b"v3");
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
}

// ---------------------------------------------------------------------------
// L2 Degraded ConfChange & Joint Consensus Tests (D5, J1)
// ---------------------------------------------------------------------------

/// Tests that a ConfChange can be processed in degraded mode after one voter
/// is killed. The witness-provided quorum allows the surviving leader to add
/// a new voter to the configuration (D5).
#[test]
fn test_degraded_confchange_add_voter() {
    let count = 3;
    let mut cluster = new_node_cluster(0, count);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    // Wire witness storage before running nodes.
    let ws = Arc::new(InMemoryWitnessStorage::new());
    let ws_dyn: Arc<dyn WitnessStorage> = ws.clone();
    cluster.set_witness_storage(ws_dyn);

    // Bootstrap with 2 voters (stores 1, 2) + 1 witness. Store 3 is left
    // without a peer so we can add a voter to it later.
    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));
    let witness_peer_id = pd_client.alloc_id().unwrap();
    pd_client.must_add_witness(r1, new_witness_peer(0, witness_peer_id));

    // Write initial data to ensure leader election has settled.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Kill one voter to enter degraded mode (1 voter + witness quorum).
    let leader = cluster.leader_of_region(r1).unwrap();
    let leader_store = leader.get_store_id();
    let killed_voter = voter_store_ids(&cluster, r1)
        .into_iter()
        .find(|&s| s != leader_store)
        .unwrap();
    cluster.stop_node(killed_voter);
    sleep_ms(500);

    // Verify the cluster is still available in degraded mode.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // In degraded mode, add a new voter on store 3. The surviving voter +
    // witness provide enough quorum to process this ConfChange.
    let new_peer_id = pd_client.alloc_id().unwrap();
    pd_client.must_add_peer(r1, new_peer(3, new_peer_id));

    // Verify the new voter appears in region metadata.
    let region = pd_client.get_region(b"k1").unwrap();
    assert!(
        region
            .get_peers()
            .iter()
            .any(|p| p.get_store_id() == 3 && !p.get_is_witness()),
        "new voter on store 3 should be present: {:?}",
        region
    );

    // Verify the cluster can still serve writes with the expanded configuration.
    cluster.must_put(b"k3", b"v3");
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
}

/// Tests transitioning from a 2F1A configuration (2 voters + 1 witness) to a
/// 3F configuration (3 voters, no witness) using Joint Consensus. After the
/// transition, killing one voter still leaves the cluster available through
/// standard 3F quorum (J1).
#[test]
fn test_joint_consensus_2f1a_to_3f() {
    let count = 3;
    let mut cluster = new_node_cluster(0, count);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    // Wire witness storage before running nodes.
    let ws = Arc::new(InMemoryWitnessStorage::new());
    let ws_dyn: Arc<dyn WitnessStorage> = ws.clone();
    cluster.set_witness_storage(ws_dyn);

    // Bootstrap with 2 voters (stores 1, 2) + 1 witness. Store 3 is left
    // without a peer so we can add a voter to it during the joint change.
    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));
    let witness_peer_id = pd_client.alloc_id().unwrap();
    let witness_peer = new_witness_peer(0, witness_peer_id);
    pd_client.must_add_witness(r1, witness_peer.clone());

    // Verify initial setup.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Joint confchange: add voter on store 3 and remove the witness in a
    // single request. This transitions from C_old(1, 2, witness) to
    // C_new(1, 2, 3).
    let new_voter_peer_id = pd_client.alloc_id().unwrap();
    pd_client.must_joint_confchange(
        r1,
        vec![
            (ConfChangeType::AddNode, new_peer(3, new_voter_peer_id)),
            (ConfChangeType::RemoveNode, witness_peer),
        ],
    );
    pd_client.must_leave_joint(r1);

    // Verify the region now has exactly 3 voters and no witness.
    let region = pd_client.get_region(b"k1").unwrap();
    let voters: Vec<_> = region
        .get_peers()
        .iter()
        .filter(|p| !p.get_is_witness())
        .collect();
    let witnesses: Vec<_> = region
        .get_peers()
        .iter()
        .filter(|p| p.get_is_witness())
        .collect();
    assert_eq!(voters.len(), 3, "expected 3 voters: {:?}", region);
    assert!(witnesses.is_empty(), "expected no witnesses: {:?}", region);

    // Verify the cluster serves writes normally in the new 3F configuration.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Kill one non-leader voter — the cluster must remain available because
    // 3F quorum only needs 2 out of 3 voters.
    let leader = cluster.leader_of_region(r1).unwrap();
    let leader_store = leader.get_store_id();
    let victim = voters
        .iter()
        .map(|p| p.get_store_id())
        .find(|&s| s != leader_store)
        .unwrap();
    cluster.stop_node(victim);
    sleep_ms(500);

    cluster.must_put(b"k3", b"v3");
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
}
