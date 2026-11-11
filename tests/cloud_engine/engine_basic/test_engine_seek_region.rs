// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{sync::mpsc::channel, time::Duration};

use kvproto::pdpb::CheckPolicy;
use pd_client::PdClient;
use raft::StateRole;
use raftstore::coprocessor::RegionInfoProvider;
use test_cloud_server::{ServerCluster, alloc_node_id_vec};
use test_pd_client::PdClientExt;
use tikv_util::{codec::bytes::encode_bytes, store::find_peer};

#[test]
fn test_raft_engine_seek_region() {
    let node_ids = alloc_node_id_vec(3);

    let cluster = ServerCluster::new(node_ids.clone(), |_, _| {});
    cluster.wait_region_replicated(&[], 3);

    let store_ids = node_ids
        .iter()
        .map(|&node_id| cluster.get_store_id(node_id))
        .collect::<Vec<_>>();

    let pd_client = cluster.get_pd_client();
    pd_client.disable_default_operator();

    let keys: Vec<Vec<u8>> = vec![b"a", b"b", b"c", b"d"]
        .into_iter()
        .map(|bs| encode_bytes(bs))
        .collect();
    for key in keys.iter() {
        let region = pd_client.get_region(key).unwrap();
        pd_client.must_split_region(region.clone(), CheckPolicy::Usekey, vec![key.clone()]);
    }

    let r0 = pd_client.get_region_info(b"").unwrap();
    let r1 = pd_client.get_region_info(&keys[0]).unwrap();
    let r2 = pd_client.get_region_info(&keys[1]).unwrap();
    let r3 = pd_client.get_region_info(&keys[2]).unwrap();
    let r4 = pd_client.get_region_info(&keys[3]).unwrap();

    for (i, r) in [&r0, &r1, &r2, &r3, &r4].iter().enumerate() {
        // distribution:
        // "" -> r0, keys[0] -> r1, keys[1] -> r2, keys[2] -> r3, keys[3] -> r4
        // store[0]: r0-leader, r1-follower, r2-follower, r3-leader, r4-follower
        // store[1]: r0-follower, r1-leader, r2-follower, r3-follower, r4-leader
        // store[2]: r0-follower, r1-follower, r2-leader, r3-follower, r4-follower
        let leader_store = store_ids[i % store_ids.len()];
        if r.leader.is_none() || r.leader.as_ref().unwrap().store_id != leader_store {
            let leader_peer = find_peer(r, leader_store).unwrap().clone();
            pd_client.transfer_leader(r.get_id(), leader_peer.clone(), vec![]);
            pd_client.region_leader_must_be(r.get_id(), leader_peer);
        }
    }

    let region_info_accessor = cluster.get_region_info_accessor(node_ids[0]);
    let (tx, rx) = channel();
    region_info_accessor
        .seek_region(
            &keys[1],
            Box::new(move |iter| {
                let mut regions = vec![];
                for info in iter {
                    regions.push(info.clone());
                }
                tx.send(regions).unwrap();
            }),
        )
        .unwrap();

    // seek_region should be available for raft engine
    let scanned_regions = rx
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .iter()
        .map(|info| (info.region.clone(), info.role))
        .collect::<Vec<_>>();

    assert_eq!(
        scanned_regions,
        vec![
            (r2.region.clone(), StateRole::Follower),
            (r3.region.clone(), StateRole::Leader),
            (r4.region.clone(), StateRole::Follower),
        ]
    );
}
