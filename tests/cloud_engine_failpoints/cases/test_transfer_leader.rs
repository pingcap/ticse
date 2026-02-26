use futures::executor::block_on;
use kvproto::metapb::PeerRole;
use pd_client::PdClient;
use raft::eraftpb::ConfChangeType;
use test_pd_client::sleep_ms;
use test_rfstore::*;
use tikv_util::store::{new_learner_peer, new_peer};

// This test simulates a scenario where a configuration change has been applied
// on the transferee, allowing a leader transfer to that peer even if the
// change hasn't been applied on the current leader.
//
// The setup involves a 4-node cluster where peer-1 starts as the leader. A
// configuration change is initiated to remove peer-2. This change commits
// successfully but only applies on peer-2 and peer-4.
//
// The expected result for leader transfer is:
//   - It will fail to peer-2 because it has been removed.
//   - It will fail to peer-3 because it has unapplied configuration change.
//   - It will succeed to peer-4 because it has already applied the
//     configuration change.
#[test]
fn test_when_applied_conf_change_on_transferee() {
    let mut cluster = new_node_cluster(0, 4);
    let pd_client = cluster.pd_client.clone();
    pd_client.disable_default_operator();
    let region_id = cluster.run_conf_change();
    pd_client.must_add_peer(region_id, new_peer(2, 2));
    pd_client.must_add_peer(region_id, new_peer(3, 3));
    pd_client.must_add_peer(region_id, new_peer(4, 4));

    cluster.must_put(b"k1", b"v1");
    must_get_equal(&cluster.get_engine(4), region_id, b"k1", b"v1");

    fail::cfg("apply_on_conf_change_1_1", "pause").unwrap();
    fail::cfg("apply_on_conf_change_3_1", "pause").unwrap();

    pd_client.remove_peer(region_id, new_peer(2, 2));
    sleep_ms(300);
    // Peer 2 still exists since the leader hasn't applied the ConfChange
    // yet.
    pd_client.must_have_peer(region_id, new_peer(2, 2));

    // Use async_put for insertion here to avoid timeout errors, as synchronize put
    // would hang due to the leader's apply process being paused.
    let _ = cluster.async_put(b"k2", b"v2").unwrap();

    cluster.try_transfer_leader(region_id, new_peer(2, 2));
    sleep_ms(300);
    assert!(cluster.leader_of_region(region_id).unwrap() != new_peer(2, 2));

    cluster.try_transfer_leader(region_id, new_peer(3, 3));
    sleep_ms(300);
    assert!(cluster.leader_of_region(region_id).unwrap() != new_peer(3, 3));

    cluster.must_transfer_leader(region_id, new_peer(4, 4));
    pd_client.region_leader_must_be(region_id, new_peer(4, 4));

    // Verify the data completeness on the new leader.
    must_get_equal(&cluster.get_engine(4), region_id, b"k2", b"v2");

    pd_client.must_none_peer(region_id, new_peer(2, 2));
}

// This test verifies that a leader transfer is rejected when the transferee
// has been demoted to a learner but the leader has not yet applied this
// configuration change.
#[test]
fn test_when_applied_conf_change_on_learner_transferee() {
    let mut cluster = new_node_cluster(0, 3);
    let pd_client = cluster.pd_client.clone();
    pd_client.disable_default_operator();
    let region_id = cluster.run_conf_change();
    pd_client.must_add_peer(region_id, new_peer(2, 2));
    pd_client.must_add_peer(region_id, new_peer(3, 3));
    pd_client.region_leader_must_be(region_id, new_peer(1, 1));

    fail::cfg("apply_on_conf_change_1_1", "pause").unwrap();

    // Demote peer-2 to be a learner.
    pd_client.joint_confchange(
        region_id,
        vec![(ConfChangeType::AddLearnerNode, new_learner_peer(2, 2))],
    );
    sleep_ms(300);

    cluster.try_transfer_leader(region_id, new_peer(2, 2));
    sleep_ms(300);
    assert!(cluster.leader_of_region(region_id).unwrap() != new_peer(2, 2));

    cluster.must_transfer_leader(region_id, new_peer(3, 3));
    pd_client.region_leader_must_be(region_id, new_peer(3, 3));
    let region = block_on(pd_client.get_region_by_id(region_id))
        .unwrap()
        .unwrap();
    assert_eq!(region.get_peers()[1].get_role(), PeerRole::Learner);
}
