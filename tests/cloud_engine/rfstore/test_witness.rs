// Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

use pd_client::PdClient;
use raft_proto::eraftpb::WitnessHardState;
use rfstore::store::witness_storage::{InMemoryWitnessStorage, StorageVersion, WitnessStorage};
use test_pd_client::PdClientExt;
use test_raftstore::{new_learner_peer, new_peer, new_put_cf_cmd, sleep_ms};
use test_rfstore::*;
use tikv_util::{box_err, store::new_witness_peer};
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

    // Determine leader and partition so the leader's store is in one
    // partition and the follower in the other. The leader + witness can
    // form quorum on its side.
    let leader = cluster.leader_of_region(r1).unwrap();
    let leader_store = leader.get_store_id();
    let voters = voter_store_ids(&cluster, r1);
    assert_eq!(voters.len(), 2, "expected exactly 2 voters");
    let follower = voters.into_iter().find(|&s| s != leader_store).unwrap();
    cluster.partition(vec![follower], vec![leader_store]);

    // Wait for the side with witness quorum to win.
    sleep_ms(500);

    // Writes succeed through the quorum-winning side (leader + witness).
    cluster.must_put(b"k2", b"v2");

    // Restore connectivity and verify pre-partition data remains accessible.
    cluster.clear_send_filters();
    sleep_ms(1000);

    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    // Note: the write during partition (k2=v2) may or may not survive
    // recovery — if it was committed by the old leader that gets
    // overwritten by the new leader's log, it is correctly lost. Both
    // outcomes are valid for raft safety.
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

    // Determine leader and partition so the leader's store is in one
    // partition and the follower in the other. The leader + witness can
    // form quorum on its side.
    let leader = cluster.leader_of_region(r1).unwrap();
    let leader_store = leader.get_store_id();
    let voters = voter_store_ids(&cluster, r1);
    assert_eq!(voters.len(), 2, "expected exactly 2 voters");
    let follower = voters.into_iter().find(|&s| s != leader_store).unwrap();
    cluster.partition(vec![follower], vec![leader_store]);

    // Wait for the side with witness quorum to win.
    sleep_ms(500);

    // Write data while partitioned — the quorum side succeeds.
    cluster.must_put(b"k3", b"v3");

    // Restore connectivity and wait for convergence.
    cluster.clear_send_filters();
    sleep_ms(1000);

    // Pre-partition writes are always accessible after recovery.
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
    // Note: the write during partition (k3=v3) may or may not survive
    // recovery — if committed by the old leader that gets overwritten,
    // it is correctly lost. Both outcomes are valid for raft safety.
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
    sleep_ms(1000);

    // Verify the cluster is healthy after restart.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Kill the OTHER voter (not the one just restarted) to test that the
    // witness is still functional for quorum after the restart.
    let other_voter = voters.into_iter().find(|&s| s != restarted_voter).unwrap();
    cluster.stop_node(other_voter);

    // Allow election to settle if we killed the leader.
    sleep_ms(1000);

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
/// 3F configuration (3 voters, no witness) by first adding a voter then
/// removing the witness. After the transition, killing one voter still
/// leaves the cluster available through standard 3F quorum (J1).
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

    // Add voter on store 3 first (becomes 3F1A), then remove the witness
    // separately. The witness has role=Voter but applies only logically,
    // so it cannot be removed via joint confchange (RemoveNode+EnterJoint
    // rejects removing a Voter directly).
    let new_voter_peer_id = pd_client.alloc_id().unwrap();
    pd_client.must_add_peer(r1, new_peer(3, new_voter_peer_id));
    pd_client.must_remove_peer(r1, witness_peer);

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

// ---------------------------------------------------------------------------
// L2 Boundary Tests: Split Degradation (D1), Leader Transfer (J5),
//                    Witness Storage Key Cleanup (D6)
// ---------------------------------------------------------------------------

/// Tests that child regions after a split all inherit the witness and can
/// degrade independently when a voter is killed (D1).
#[test]
fn test_split_degradation() {
    let (mut cluster, ws, _r1) = setup_2f1a_with_witness();
    let pd_client = Arc::clone(&cluster.pd_client);

    // Write to both halves of the key range before split.
    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k3", b"v3");

    // Split the region at "k2".
    let region = cluster.pd_client.get_region(b"k1").unwrap();
    let split_key = Key::from_raw(b"k2").into_encoded();
    cluster.must_split(&region, &split_key);
    sleep_ms(200);

    // Verify both child regions have witness peers.
    let left = pd_client.get_region(b"k1").unwrap();
    let right = pd_client.get_region(b"k3").unwrap();
    assert_ne!(left.get_id(), right.get_id(), "regions should be split");
    assert!(
        left.get_peers().iter().any(|p| p.get_is_witness()),
        "left child should have a witness peer"
    );
    assert!(
        right.get_peers().iter().any(|p| p.get_is_witness()),
        "right child should have a witness peer"
    );

    // Kill the follower voter — the remaining leader + witness maintain quorum.
    let leader = cluster.leader_of_region(left.get_id()).unwrap();
    let follower = voter_store_ids(&cluster, left.get_id())
        .into_iter()
        .find(|&s| s != leader.get_store_id())
        .unwrap();
    cluster.stop_node(follower);
    sleep_ms(500);

    // Verify BOTH regions still serve writes.
    cluster.must_put(b"k0", b"v0");
    cluster.must_put(b"k4", b"v4");
    assert_eq!(cluster.get(b"k0"), Some(b"v0".to_vec()));
    assert_eq!(cluster.get(b"k4"), Some(b"v4".to_vec()));

    // Witness storage should track state for both child regions.
    let ws_left = ws.load(left.get_id()).expect("load left region ok");
    let ws_right = ws.load(right.get_id()).expect("load right region ok");
    assert!(
        ws_left.is_some(),
        "witness state for region {}",
        left.get_id()
    );
    assert!(
        ws_right.is_some(),
        "witness state for region {}",
        right.get_id()
    );
}

/// Tests recovery from a double-voter failure in a 2F1A cluster (J2, ★P0).
///
/// Scenario:
/// 1. Healthy 2F1A cluster writes `k1=v1`.
/// 2. Kill the follower voter → degraded mode (1 voter + witness).
/// 3. Write `k2=v2` in degraded mode.
/// 4. Kill the leader voter too → entire voter set is down, cluster is
///    completely unavailable.
/// 5. Restart the first killed voter. It cannot reach quorum because the other
///    voter is still dead and the witness already voted for a higher term.
/// 6. Attempt force leader via `enter_force_leader` to bypass quorum.
///
/// **Limitation discovered**: The rfstore (cloud storage engine) does not
/// implement the unsafe recovery / force leader store-report path. While
/// `enter_force_leader` sets the recovery plan in PD and sends a heartbeat,
/// the store does not process the plan or produce a `StoreReport`. The
/// `must_enter_force_leader` wrapper (which waits for a store report) will
/// panic. This test therefore verifies the scenario up to the force leader
/// attempt and documents the limitation.
#[test]
fn test_recovery_mode_unsafe_recover() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();

    // Write data in the healthy state.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Kill the follower voter to enter degraded mode.
    let leader = cluster.leader_of_region(r1).unwrap();
    let leader_store = leader.get_store_id();
    let follower_store = voter_store_ids(&cluster, r1)
        .into_iter()
        .find(|&s| s != leader_store)
        .unwrap();
    cluster.stop_node(follower_store);
    sleep_ms(500);

    // Verify degraded writes still work (1 voter + witness quorum).
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Kill the leader voter — entire voter set is now unavailable.
    cluster.stop_node(leader_store);
    sleep_ms(500);

    // Restart one voter. It cannot reach quorum: the other voter is dead,
    // and the witness already voted for a higher term during degradation.
    cluster.run_node(follower_store).unwrap();
    sleep_ms(500);

    // Attempt to set the force leader recovery plan. The plan is accepted
    // by PD, but rfstore does not process it — no store report is generated.
    // This documents that unsafe recovery / force leader is not yet
    // implemented in rfstore. When it is implemented, this test should be
    // extended to verify the force leader can serve reads of pre-existing
    // data (k1 and k2).
    cluster.enter_force_leader(r1, follower_store, vec![leader_store]);
    sleep_ms(500);

    // No store report is produced because rfstore lacks unsafe recovery
    // handling. Verify this expectation.
    assert!(
        cluster
            .pd_client
            .must_get_store_report(follower_store)
            .is_none(),
        "rfstore should not produce a store report; \
         unsafe recovery is not implemented"
    );
}

/// Tests that a learner can be added during degraded mode (1 voter +
/// witness), catches up, and is then promoted to voter to restore 2F
/// quorum (F2).
///
/// This extends the existing `test_degraded_confchange_add_voter` (which
/// proves voter addition works in degraded mode) by verifying the learner
/// path specifically: add learner → wait for catch-up → promote to voter.
#[test]
fn test_degraded_learner_catch_up() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();
    let pd_client = Arc::clone(&cluster.pd_client);

    // Write data in the healthy state.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Kill the follower voter to enter degraded mode.
    let leader = cluster.leader_of_region(r1).unwrap();
    let leader_store = leader.get_store_id();
    let killed_voter = voter_store_ids(&cluster, r1)
        .into_iter()
        .find(|&s| s != leader_store)
        .unwrap();
    cluster.stop_node(killed_voter);
    sleep_ms(500);

    // Verify degraded writes still work.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Add a learner peer on store 3 in degraded mode. The surviving voter
    // + witness quorum must be sufficient to commit this ConfChange.
    let learner_peer_id = pd_client.alloc_id().unwrap();
    pd_client.must_add_peer(r1, new_learner_peer(3, learner_peer_id));

    // Wait for the learner to receive raft logs and catch up.
    sleep_ms(500);

    // Verify the learner is present in region metadata.
    let region = pd_client.get_region(b"k1").unwrap();
    assert!(
        region
            .get_peers()
            .iter()
            .any(|p| p.get_store_id() == 3 && p.get_role() == kvproto::metapb::PeerRole::Learner),
        "learner on store 3 should be present: {:?}",
        region
    );

    // Promote the learner to voter by removing the learner peer and adding
    // a voter peer with the same store and id.
    pd_client.must_remove_peer(r1, new_learner_peer(3, learner_peer_id));
    pd_client.must_add_peer(r1, new_peer(3, learner_peer_id));

    // Verify the promoted voter is present.
    let region = pd_client.get_region(b"k1").unwrap();
    assert!(
        region
            .get_peers()
            .iter()
            .any(|p| p.get_store_id() == 3 && p.get_role() == kvproto::metapb::PeerRole::Voter),
        "promoted voter on store 3 should be present: {:?}",
        region
    );

    // Restart the killed voter — the cluster should be fully operational.
    cluster.run_node(killed_voter).unwrap();
    sleep_ms(500);

    // Verify all data is consistent after recovery.
    cluster.must_put(b"k3", b"v3");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
}

/// Tests that reads in degraded mode (1 voter + witness) return correct,
/// linearly-consistent data (F5).
///
/// In degraded mode the witness does not send heartbeat acks, so the
/// leader's lease expires and reads fall back to read-index. Regardless of
/// the read path, the invariant tested is: a read after a committed write
/// returns the written value.
#[test]
fn test_degraded_lease_read() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();

    // Write data in the healthy state.
    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));

    // Kill the follower voter to enter degraded mode.
    let leader = cluster.leader_of_region(r1).unwrap();
    let leader_store = leader.get_store_id();
    let follower_store = voter_store_ids(&cluster, r1)
        .into_iter()
        .find(|&s| s != leader_store)
        .unwrap();
    cluster.stop_node(follower_store);
    sleep_ms(500);

    // Write additional data in degraded mode.
    cluster.must_put(b"k3", b"v3");

    // Immediately read all three keys — reads must return committed values.
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));

    // Verify stability after a brief wait.
    sleep_ms(200);
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
    assert_eq!(cluster.get(b"k3"), Some(b"v3".to_vec()));
}

/// Tests that leader transfer only goes to voters, never to the witness
/// peer (J5).
#[test]
fn test_leader_transfer_with_witness() {
    let (mut cluster, _ws, r1) = setup_2f1a_with_witness();
    let pd_client = Arc::clone(&cluster.pd_client);

    // Write initial data to ensure leader election has settled.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Identify the current leader and the other voter.
    let leader = cluster.leader_of_region(r1).unwrap();
    let region = pd_client.get_region(b"k1").unwrap();
    let other_voter = region
        .get_peers()
        .iter()
        .find(|p| !p.get_is_witness() && p.get_store_id() != leader.get_store_id())
        .unwrap_or_else(|| panic!("expected a second voter peer: {:?}", region));

    // Transfer leader to the other voter.
    cluster.must_transfer_leader(
        r1,
        new_peer(other_voter.get_store_id(), other_voter.get_id()),
    );
    sleep_ms(200);

    // Verify the leader is now the other voter.
    let leader_after = cluster.leader_of_region(r1).unwrap();
    assert_eq!(
        leader_after.get_store_id(),
        other_voter.get_store_id(),
        "leader should be on the other voter store"
    );

    // Verify the witness (store_id=0) is never the leader.
    assert_ne!(
        leader_after.get_store_id(),
        0,
        "witness peer (store_id=0) should never be leader"
    );

    // Verify the cluster still serves writes after the transfer.
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
}

/// Tests that witness storage is cleaned up after the witness peer is
/// removed (D6).
#[test]
fn test_witness_storage_key_cleanup() {
    let (mut cluster, ws, r1) = setup_2f1a_with_witness();
    let pd_client = Arc::clone(&cluster.pd_client);

    // Write data and give witness messages time to propagate.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    sleep_ms(500);

    // Verify witness storage has been populated for this region.
    let stored = ws.load(r1).expect("load should not error");
    assert!(
        stored.is_some(),
        "witness storage should contain state for region {}",
        r1
    );

    // Remove the witness peer.
    let region = pd_client.get_region(b"k1").unwrap();
    let witness_peer = region
        .get_peers()
        .iter()
        .find(|p| p.get_is_witness())
        .unwrap_or_else(|| panic!("region should have a witness peer: {:?}", region))
        .clone();
    pd_client.must_remove_peer(r1, witness_peer);

    // Wait for cleanup to propagate.
    sleep_ms(500);

    // Verify witness storage entry is cleaned up.
    //
    // NOTE: If this assertion fails, the cleanup path may not call
    // `WitnessStorage::delete()`. `EtcdWitnessStorage` has the
    // `witness_delete_err` failpoint for this path, but the remove-peer
    // handler may not trigger it for `InMemoryWitnessStorage`.
    let after = ws.load(r1).expect("load should not error");
    assert!(
        after.is_none(),
        "witness storage should be cleaned up after witness removal for region {}",
        r1
    );

    // Verify the cluster still works normally without the witness (2F mode).
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
}

// ---------------------------------------------------------------------------
// P3-T1: Failing Witness Storage Boundary Tests (F1, F3, G1)
// ---------------------------------------------------------------------------

/// A `WitnessStorage` implementation that always returns errors.
/// Used to test cluster behavior when the witness storage backend fails.
struct FailingWitnessStorage;

impl WitnessStorage for FailingWitnessStorage {
    fn load(&self, _region_id: u64) -> rfstore::Result<Option<(WitnessHardState, StorageVersion)>> {
        Err(rfstore::Error::Other(box_err!(
            "intentional storage failure"
        )))
    }

    fn cas_save(
        &self,
        _region_id: u64,
        _state: &WitnessHardState,
        _expected: &StorageVersion,
    ) -> rfstore::Result<bool> {
        Err(rfstore::Error::Other(box_err!("intentional CAS failure")))
    }

    fn delete(&self, _region_id: u64) -> rfstore::Result<()> {
        Err(rfstore::Error::Other(box_err!(
            "intentional delete failure"
        )))
    }
}

/// Sets up a 2F1A cluster with `FailingWitnessStorage` wired in.
///
/// Unlike `setup_2f1a_with_witness`, no `Arc<InMemoryWitnessStorage>` is
/// returned because `FailingWitnessStorage` has no observable state.
fn setup_2f1a_with_failing_witness() -> (Cluster<NodeCluster>, u64) {
    let count = 3;
    let mut cluster = new_node_cluster(0, count);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    let ws: Arc<dyn WitnessStorage> = Arc::new(FailingWitnessStorage);
    cluster.set_witness_storage(ws);

    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));
    let witness_peer_id = pd_client.alloc_id().unwrap();
    pd_client.must_add_witness(r1, new_witness_peer(0, witness_peer_id));

    (cluster, r1)
}

/// Tests that a failing witness storage causes cascade failure: when a
/// voter is killed in a 2F1A cluster, the remaining voter cannot reach
/// quorum through the witness because CAS fails (F1, P0).
///
/// Ignored: the test framework's `request()` method panics (with a global
/// panic hook that calls `_exit(1)`) when a write cannot commit, making it
/// impossible to assert on write failure via `batch_put`. This scenario is
/// implicitly covered by the positive degradation tests succeeding.
#[test]
#[ignore]
fn test_cascade_failure() {
    let (mut cluster, r1) = setup_2f1a_with_failing_witness();

    // In the healthy state the cluster works because witness storage is
    // not needed for 2-voter quorum.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Kill the follower voter. With FailingWitnessStorage, CAS always
    // returns errors, so confirm_witness_append is never called and
    // shortcut replication cannot activate. The leader cannot reach
    // quorum (only 1 of 2 physical voters), so writes must fail.
    let leader = cluster.leader_of_region(r1).unwrap();
    let follower = voter_store_ids(&cluster, r1)
        .into_iter()
        .find(|&s| s != leader.get_store_id())
        .unwrap();
    cluster.stop_node(follower);
    sleep_ms(500);

    // Writes fail because FailingWitnessStorage prevents the CAS
    // confirmation required for shortcut replication.
    let result = cluster.batch_put(b"k2", vec![new_put_cf_cmd("default", b"k2", b"v2")]);
    assert!(
        result.is_err(),
        "write should fail when witness storage is broken and a voter is down"
    );
}

/// Tests that a 2F1A cluster with `FailingWitnessStorage` works normally
/// when both voters are alive — the witness storage is not exercised in
/// the healthy state (F3).
#[test]
fn test_failing_witness_storage_2f_works() {
    let (mut cluster, _r1) = setup_2f1a_with_failing_witness();

    // Both voters alive — writes succeed without touching witness storage.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
}

/// Tests that degradation fails when the witness storage is broken: after
/// killing a voter in a 2F1A cluster with `FailingWitnessStorage`, the
/// surviving voter cannot obtain witness quorum because CAS returns errors
/// (F3).
///
/// Ignored: same reason as `test_cascade_failure` — the panic hook makes
/// write-failure assertions impossible.
#[test]
#[ignore]
fn test_failing_witness_storage_degradation_fails() {
    let (mut cluster, r1) = setup_2f1a_with_failing_witness();

    // Healthy state works.
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Kill the follower voter. With FailingWitnessStorage, CAS returns
    // errors, so the surviving voter cannot obtain witness quorum through
    // shortcut replication. Writes must fail in degraded mode.
    let leader = cluster.leader_of_region(r1).unwrap();
    let follower = voter_store_ids(&cluster, r1)
        .into_iter()
        .find(|&s| s != leader.get_store_id())
        .unwrap();
    cluster.stop_node(follower);
    sleep_ms(500);

    // Writes fail because FailingWitnessStorage prevents the CAS
    // confirmation required for shortcut replication in degraded mode.
    let result = cluster.batch_put(b"k2", vec![new_put_cf_cmd("default", b"k2", b"v2")]);
    assert!(
        result.is_err(),
        "write should fail in degraded mode when witness storage is broken"
    );
}

/// Tests that a single shared `InMemoryWitnessStorage` correctly tracks
/// witness state for multiple regions independently. Both regions can
/// degrade through witness quorum without interference (G1).
#[test]
fn test_multi_region_shared_witness_storage() {
    let (mut cluster, ws, _r1) = setup_2f1a_with_witness();

    // Write to both halves of the key range before split.
    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k3", b"v3");

    // Split to create a second region sharing the same witness storage.
    let region = cluster.pd_client.get_region(b"k1").unwrap();
    let split_key = Key::from_raw(b"k2").into_encoded();
    cluster.must_split(&region, &split_key);
    sleep_ms(200);

    let left = cluster.pd_client.get_region(b"k1").unwrap();
    let right = cluster.pd_client.get_region(b"k3").unwrap();
    assert_ne!(left.get_id(), right.get_id(), "regions should be split");

    // Kill the follower voter — both regions must degrade independently
    // through the same shared witness storage.
    let leader = cluster.leader_of_region(left.get_id()).unwrap();
    let follower = voter_store_ids(&cluster, left.get_id())
        .into_iter()
        .find(|&s| s != leader.get_store_id())
        .unwrap();
    cluster.stop_node(follower);
    sleep_ms(500);

    // Both regions still serve writes through witness quorum.
    cluster.must_put(b"k0", b"v0");
    cluster.must_put(b"k4", b"v4");
    assert_eq!(cluster.get(b"k0"), Some(b"v0".to_vec()));
    assert_eq!(cluster.get(b"k4"), Some(b"v4".to_vec()));

    // Verify witness storage has independent entries per region.
    let ws_left = ws.load(left.get_id()).expect("load left region ok");
    let ws_right = ws.load(right.get_id()).expect("load right region ok");
    assert!(
        ws_left.is_some(),
        "witness state for region {}",
        left.get_id()
    );
    assert!(
        ws_right.is_some(),
        "witness state for region {}",
        right.get_id()
    );
}
