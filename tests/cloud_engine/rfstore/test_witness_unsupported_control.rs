// Copyright 2026 PingCAP, Inc.

//! End-to-end check that a control command this binary cannot interpret is
//! rejected at the real proposal entry point instead of entering Raft.
//!
//! The committed-entry blocking path (a newer writer's log being replayed) is
//! covered by `rfstore` unit tests that drive real engines and the Ready/apply
//! pipeline; this test covers the cluster-level RPC wiring.

use std::sync::Arc;

use kvproto::{
    metapb,
    raft_cmdpb::{AdminCmdType, AdminRequest, RaftCmdRequest},
};
use test_raftstore::{new_peer, sleep_ms};
use test_rfstore::*;
use tikv_util::store::new_witness_peer;

fn uninterpretable_admin_request(epoch: &metapb::RegionEpoch, region_id: u64) -> RaftCmdRequest {
    let mut admin = AdminRequest::default();
    admin.set_cmd_type(AdminCmdType::UpdateGcPeer);
    let mut request = RaftCmdRequest::default();
    request.mut_header().set_region_id(region_id);
    request.mut_header().set_region_epoch(epoch.clone());
    request.set_admin_request(admin);
    request
}

#[test]
fn test_uninterpretable_admin_is_rejected_before_raft_and_cluster_keeps_serving() {
    let mut cluster = new_node_cluster(0, 3);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();
    let region_id = cluster.run_conf_change();
    pd_client.must_add_peer(region_id, new_peer(3, 3));
    pd_client.must_add_peer(region_id, new_witness_peer(2, 2));
    cluster.must_put(b"before", b"v1");
    let region = cluster.get_region(b"before");
    let leader = cluster.leader_of_region(region_id).expect("region leader");
    let applied_before = cluster
        .get_engine(leader.get_store_id())
        .get_shard(region_id);
    let applied_before = applied_before.map(|shard| shard.get_meta_sequence());

    // The real proposal path (pre-propose checks included) must reject it with
    // a typed error and never return NotLeader or another masked failure.
    let mut request = uninterpretable_admin_request(region.get_region_epoch(), region_id);
    request.mut_header().set_peer(leader.clone());
    let response = cluster
        .call_command(request, std::time::Duration::from_secs(3))
        .expect("local region leader must answer");
    let error = response.get_header().get_error();
    assert!(
        error.get_message().contains("unsupported admin command"),
        "expected a typed unsupported-command rejection, got {:?}",
        error
    );
    assert!(
        !error.has_not_leader() && !error.has_epoch_not_match() && !error.has_server_is_busy(),
        "an unrelated guard masked the unsupported command: {:?}",
        error
    );
    sleep_ms(200);
    let applied_after = cluster
        .get_engine(leader.get_store_id())
        .get_shard(region_id)
        .map(|shard| shard.get_meta_sequence());
    assert_eq!(
        applied_after, applied_before,
        "a rejected command must not change applied data"
    );

    // The cluster keeps serving normally afterwards.
    cluster.must_put(b"after", b"v2");
    assert_eq!(cluster.get(b"after"), Some(b"v2".to_vec()));
    assert!(cluster.get_engine(2).get_shard(region_id).is_none());
}
