// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use futures::executor::block_on;
use kvproto::{
    pdpb,
    raft_cmdpb::{AdminCmdType, AdminRequest, SplitRequest},
};
use pd_client::{PdClient, RegionInfo};
use raft::eraftpb::ConfChangeType;
use raftstore::store::util::find_peer;
use test_cloud_server::{must_wait, try_wait, ServerCluster};
use test_raftstore::{new_admin_request, new_change_peer_request};
use txn_types::Key;

use super::{i_to_key, i_to_val};

#[test]
fn test_remove_peer_after_split() {
    test_util::init_log_for_test();
    let mut cluster = ServerCluster::new(vec![1, 2, 3], |_, _| {});
    let mut client = cluster.new_client();
    client.put_kv(0..100, i_to_key, i_to_val);
    let pd_client = cluster.get_pd_client();

    let flush_fp = "kvengine_flush_initial";
    fail::cfg(flush_fp, "pause").unwrap();
    let region = pd_client.get_region(&[]).unwrap();
    client.split(&i_to_key(50));
    let store_id = cluster.get_store_id(3);
    let peer = find_peer(&region, store_id).unwrap();
    pd_client.remove_peer(region.get_id(), peer.clone());
    // Can't remove peer when there are dependents.
    assert!(!try_wait(
        || find_peer(
            &block_on(pd_client.get_region_by_id(region.get_id()))
                .unwrap()
                .unwrap(),
            store_id
        )
        .is_none(),
        3
    ));

    fail::remove(flush_fp);
    must_wait(
        || {
            find_peer(
                &block_on(pd_client.get_region_by_id(region.get_id()))
                    .unwrap()
                    .unwrap(),
                store_id,
            )
            .is_none()
        },
        3,
        "failed to remove peer",
    );

    cluster.stop();
}

#[test]
fn test_split_and_remove_peer() {
    test_util::init_log_for_test();
    let mut cluster = ServerCluster::new(vec![1, 2, 3], |_, _| {});
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    client.put_kv(0..100, i_to_key, i_to_val);
    let pd_client = cluster.get_pd_client();

    let RegionInfo { region, leader } = pd_client.get_region_info(&[]).unwrap();
    let region_id = region.get_id();

    let new_region_id = pd_client.alloc_id().unwrap();
    let new_peer_ids = (0..3)
        .map(|_| pd_client.alloc_id().unwrap())
        .collect::<Vec<_>>();
    let split = new_batch_split_region_request(
        vec![Key::from_raw(&i_to_key(50)).into_encoded()],
        vec![pdpb::SplitId {
            new_region_id,
            new_peer_ids,
            ..Default::default()
        }],
    );
    let mut split_req = new_admin_request(region_id, region.get_region_epoch(), split);
    split_req.mut_header().set_peer(leader.clone().unwrap());

    let store_id = cluster.get_store_id(3);
    let peer = find_peer(&region, store_id).unwrap().clone();
    let admin_req = new_change_peer_request(ConfChangeType::RemoveNode, peer);
    let mut remove_node_req = new_admin_request(region_id, region.get_region_epoch(), admin_req);
    remove_node_req.mut_header().set_peer(leader.unwrap());

    // Propose split and remove peer in a batch.
    let fp = "raft_worker_run";
    fail::cfg(fp, "pause").unwrap();
    cluster.send_raft_command(split_req);
    cluster.send_raft_command(remove_node_req);
    fail::remove(fp);

    // Can't remove peer when there are dependents.
    assert!(!try_wait(
        || {
            block_on(cluster.get_pd_client().get_region_by_id(region_id))
                .unwrap()
                .unwrap()
                .get_peers()
                .len()
                != 3
        },
        3,
    ));

    cluster.stop();
}

fn new_batch_split_region_request(
    split_keys: Vec<Vec<u8>>,
    ids: Vec<pdpb::SplitId>,
) -> AdminRequest {
    let mut req = AdminRequest::default();
    req.set_cmd_type(AdminCmdType::BatchSplit);
    req.mut_splits().set_right_derive(true);
    let mut requests = Vec::with_capacity(ids.len());
    for (mut id, key) in ids.into_iter().zip(split_keys) {
        let mut split = SplitRequest::default();
        split.set_split_key(key);
        split.set_new_region_id(id.get_new_region_id());
        split.set_new_peer_ids(id.take_new_peer_ids());
        requests.push(split);
    }
    req.mut_splits().set_requests(requests.into());
    req
}
