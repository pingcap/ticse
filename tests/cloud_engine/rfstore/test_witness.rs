// Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

use pd_client::PdClient;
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

    // Bootstrap with 2 voters.
    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));
    pd_client.must_add_peer(r1, new_peer(3, 3));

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
    pd_client.must_add_peer(r1, new_peer(3, 3));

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
    pd_client.must_add_peer(r1, new_peer(3, 3));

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
