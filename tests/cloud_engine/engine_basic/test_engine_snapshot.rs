// Copyright 2026 PingCAP, Inc.

use std::assert_matches::assert_matches;

use kvproto::{kvrpcpb, kvrpcpb::KeyRange, metapb, pdpb::CheckPolicy};
use pd_client::{BucketMeta, PdClient};
use rfstore::store::RegionSnapshot;
use test_cloud_server::{ServerCluster, alloc_node_id_vec};
use test_pd_client::PdClientExt;
use test_raftstore::get_tso;
use tikv_kv::{Engine, Error, ErrorInner, ExtraRegionOverride, SnapContext, Snapshot, SnapshotExt};
use tikv_util::{codec::bytes::encode_bytes, store::find_peer};

#[test]
fn test_extra_snapshot_override() {
    let node_ids = alloc_node_id_vec(3);

    let cluster = ServerCluster::new(node_ids.clone(), |_, _| {});
    cluster.wait_region_replicated(&[], 3);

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

    // make sure leaders of r0 and r2 are in the same store
    let r0 = pd_client.get_region_info(&keys[0]).unwrap();
    let r0_leader = r0.leader.as_ref().unwrap();
    let r2_initial = pd_client.get_region_info(&keys[2]).unwrap();
    let r2_target_leader = find_peer(&r2_initial, r0_leader.get_store_id())
        .unwrap()
        .clone();
    pd_client.transfer_leader(r2_initial.get_id(), r2_target_leader.clone(), vec![]);
    pd_client.region_leader_must_be(r2_initial.get_id(), r2_target_leader);
    // Refresh region info after leader transfer — epoch may have changed.
    let mut r2 = pd_client.get_region_info(&keys[2]).unwrap();
    let r2_leader = r2.leader.as_ref().unwrap();
    let leader_node_id = *node_ids
        .iter()
        .find(|&&node_id| cluster.get_store_id(node_id) == r0_leader.get_store_id())
        .unwrap();

    // constructs a snap_ctx with the base info region 0.
    let pb_ctx = {
        let mut ctx = kvrpcpb::Context::default();
        ctx.set_region_id(r0.get_id());
        ctx.set_region_epoch(r0.get_region_epoch().clone());
        ctx.set_peer(r0_leader.clone());
        ctx.set_term(10000);
        ctx
    };

    let mut snap_ctx = SnapContext {
        pb_ctx: &pb_ctx,
        start_ts: Some(get_tso(pd_client.as_ref()).into()),
        key_ranges: vec![KeyRange {
            start_key: encode_bytes(b"c1"),
            end_key: encode_bytes(b"c2"),
            ..Default::default()
        }],
        ..Default::default()
    };

    fn check_snap(snap: RegionSnapshot, region: metapb::Region) {
        let BucketMeta {
            region_id,
            region_epoch,
            ..
        } = snap.bucket_meta.unwrap().as_ref().clone();
        assert_eq!(region_id, region.get_id());
        assert_eq!(region_epoch, region.get_region_epoch().clone());
    }

    // when `extra_snap_override`, should use the override region info
    snap_ctx.extra_region_override = Some(ExtraRegionOverride {
        region_id: r2.get_id(),
        region_epoch: r2.get_region_epoch().clone(),
        peer: r2_leader.clone(),
        // test None term will not check the term in snapshot
        check_term: None,
    });
    let snap = cluster
        .get_raft_kv(leader_node_id)
        .unwrap()
        .snapshot(snap_ctx.clone())
        .unwrap();
    let r2_term = snap.ext().get_term().unwrap().get();
    check_snap(snap, r2.region.clone());

    // If`extra_snap_override`.`term` is set with an invalid value, should return an
    // error.
    snap_ctx.extra_region_override.as_mut().unwrap().check_term = Some(r2_term - 2);
    let err = cluster
        .get_raft_kv(leader_node_id)
        .unwrap()
        .snapshot(snap_ctx.clone())
        .err()
        .unwrap();
    assert_matches!(err, Error(box ErrorInner::Request(header)) if header.stale_command.is_some());
    snap_ctx.extra_region_override.as_mut().unwrap().check_term = None;

    // If `extra_snap_override`.`term` is set with a valid value, should return
    // a snapshot.
    snap_ctx.extra_region_override.as_mut().unwrap().check_term = Some(r2_term);
    let snap = cluster
        .get_raft_kv(leader_node_id)
        .unwrap()
        .snapshot(snap_ctx.clone())
        .unwrap();
    check_snap(snap, r2.region.clone());
    snap_ctx.extra_region_override.as_mut().unwrap().check_term = None;

    // test invalid req_epoch will return an error
    let mut req_epoch = r2.get_region_epoch().clone();
    req_epoch.version -= 1;
    snap_ctx
        .extra_region_override
        .as_mut()
        .unwrap()
        .region_epoch = req_epoch;
    let err = cluster
        .get_raft_kv(leader_node_id)
        .unwrap()
        .snapshot(snap_ctx.clone())
        .err()
        .unwrap();
    assert_matches!(err, Error(box ErrorInner::Request(header)) if header.epoch_not_match.is_some());
    snap_ctx
        .extra_region_override
        .as_mut()
        .unwrap()
        .region_epoch = r2.get_region_epoch().clone();

    // test no-leader request will return an error
    let r2_old_leader = r2_leader.clone();
    let r2_leader = r2
        .peers
        .iter()
        .find(|p| p.get_id() != r2_old_leader.get_id())
        .unwrap()
        .clone();
    pd_client.transfer_leader(r2.get_id(), r2_leader.clone(), vec![]);
    pd_client.region_leader_must_be(r2.get_id(), r2_leader.clone());
    r2.leader = Some(r2_leader.clone());
    snap_ctx.extra_region_override.as_mut().unwrap().peer = r2_old_leader.clone();
    assert!(!snap_ctx.pb_ctx.replica_read);
    let err = cluster
        .get_raft_kv(leader_node_id)
        .unwrap()
        .snapshot(snap_ctx.clone())
        .err()
        .unwrap();
    assert_matches!(err, Error(box ErrorInner::Request(header)) if header.not_leader.is_some());
}
