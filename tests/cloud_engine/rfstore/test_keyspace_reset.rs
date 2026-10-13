// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use api_version::{ApiV2, api_v2::KEYSPACE_PREFIX_LEN};
use kvenginepb::ChangeSet;
use kvproto::{metapb::Region, raft_cmdpb::RaftCmdResponse};
use rfstore::store::{Callback, CasualMessage, CasualRouter};
use test_pd_client::PdClientExt;
use test_rfstore::{
    Cluster, NodeCluster, Simulator, configure_for_merge, must_get_equal, new_node_cluster,
};
use tikv_util::{HandyRwLock, codec::bytes::encode_bytes};

const KEYSPACE: u32 = 42;

fn key(suffix: &[u8]) -> Vec<u8> {
    let (mut key, _) = ApiV2::get_txn_keyspace_range(KEYSPACE);
    key.extend_from_slice(suffix);
    key
}

fn wait_until(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "condition did not converge");
        thread::sleep(Duration::from_millis(20));
    }
}

fn cluster_with_keyspace() -> Cluster<NodeCluster> {
    let mut cluster = new_node_cluster(0, 3);
    configure_for_merge(&mut cluster);
    cluster.run();
    let (start, end) = ApiV2::get_txn_keyspace_range(KEYSPACE);
    let region = cluster.get_region(&encode_bytes(&start));
    cluster.must_split(&region, &encode_bytes(&start));
    let region = cluster.get_region(&encode_bytes(&start));
    cluster.must_split(&region, &encode_bytes(&end));
    let region = cluster.get_region(&encode_bytes(&start));
    assert_eq!(region.get_start_key(), encode_bytes(&start));
    assert_eq!(region.get_end_key(), encode_bytes(&end));
    for store in 1..=3 {
        wait_until(|| {
            cluster
                .get_engine(store)
                .get_shard(region.id)
                .is_some_and(|s| s.get_initial_flushed())
        });
    }
    cluster.must_put(b"a", b"neighbor");
    cluster
}

// Capture the same local fences as the PD worker before asynchronous
// preparation.
fn prepare_reset(cluster: &mut Cluster<NodeCluster>, region: &Region, version: u64) -> ChangeSet {
    let leader = cluster.leader_of_region(region.id).unwrap();
    let engine = cluster.get_engine(leader.store_id);
    let shard = engine.get_shard(region.id).unwrap();
    let mut cs = kvengine::new_change_set(region.id, region.get_region_epoch().version);
    let snap = cs.mut_restore_shard();
    snap.set_keyspace_reset(true);
    snap.set_expected_write_sequence(shard.get_write_sequence());
    snap.set_outer_start(shard.outer_start.to_vec());
    snap.set_outer_end(shard.outer_end.to_vec());
    snap.set_inner_key_off(KEYSPACE_PREFIX_LEN as u32);
    snap.mut_properties().set_shard_id(region.id);
    snap.mut_schema_meta().set_keyspace_id(KEYSPACE);
    snap.mut_schema_meta().set_restore_version(version);
    cs
}

fn send_reset(
    cluster: &Cluster<NodeCluster>,
    store: u64,
    region: &Region,
    cs: ChangeSet,
) -> RaftCmdResponse {
    let (tx, rx) = mpsc::channel();
    let router = cluster.sim.rl().get_router(store).unwrap();
    CasualRouter::send(
        &router,
        region.id,
        CasualMessage::RestoreShard {
            cs,
            expected_conf_ver: Some(region.get_region_epoch().conf_ver),
            callback: Callback::write(Box::new(move |response| {
                tx.send(response.response).unwrap();
            })),
        },
    );
    rx.recv_timeout(Duration::from_secs(10)).unwrap()
}

#[test]
fn test_keyspace_reset_rejects_request_prepared_before_split() {
    let mut cluster = cluster_with_keyspace();
    let region = cluster.get_region(&key(b"z"));
    let stale = prepare_reset(&mut cluster, &region, 100);
    cluster.must_split(&region, &encode_bytes(&key(b"m")));
    // Both children contain data which an old whole-keyspace reset must not erase.
    cluster.must_put(&key(b"a"), b"left");
    cluster.must_put(&key(b"z"), b"right");
    let leader = cluster.leader_of_region(region.id).unwrap();
    let response = send_reset(&cluster, leader.store_id, &region, stale);
    assert!(
        response
            .get_header()
            .get_error()
            .message
            .contains("invalid snapshot range"),
        "{:?}",
        response
    );
    assert_eq!(cluster.get(&key(b"a")).unwrap(), b"left");
    assert_eq!(cluster.get(&key(b"z")).unwrap(), b"right");
}

#[test]
fn test_keyspace_reset_rejects_request_prepared_before_merge() {
    let mut cluster = cluster_with_keyspace();
    let target = cluster.get_region(&key(b"row"));
    let stale = prepare_reset(&mut cluster, &target, 100);
    let (_, end) = ApiV2::get_txn_keyspace_range(KEYSPACE);
    let neighbor = cluster.get_region(&encode_bytes(&end));
    // Merge the empty neighbor into the target, keeping the target Region ID.
    cluster.pd_client.must_merge(neighbor.id, target.id);
    wait_until(|| cluster.get_region(&key(b"row")).get_end_key() != target.get_end_key());
    cluster.must_put(&key(b"row"), b"after-merge");
    let leader = cluster.leader_of_region(target.id).unwrap();
    let response = send_reset(&cluster, leader.store_id, &target, stale);
    assert!(
        response
            .get_header()
            .get_error()
            .message
            .contains("invalid snapshot range"),
        "{:?}",
        response
    );
    assert_eq!(cluster.get(&key(b"row")).unwrap(), b"after-merge");
    assert_eq!(cluster.get(b"a").unwrap(), b"neighbor");
}

#[test]
fn test_keyspace_reset_survives_leader_transfer_and_restart() {
    let mut cluster = cluster_with_keyspace();
    let region = cluster.get_region(&key(b"row"));
    let stale = prepare_reset(&mut cluster, &region, 100);
    let old_leader = cluster.leader_of_region(region.id).unwrap();
    let new_leader = region
        .peers
        .iter()
        .find(|p| p.store_id != old_leader.store_id)
        .unwrap()
        .clone();
    cluster.must_transfer_leader(region.id, new_leader.clone());
    let response = send_reset(&cluster, old_leader.store_id, &region, stale.clone());
    assert!(
        response.get_header().get_error().has_not_leader(),
        "{:?}",
        response
    );

    // Retrying on the new leader is allowed, but only one reset may apply.
    wait_until(|| {
        let response = send_reset(&cluster, new_leader.store_id, &region, stale.clone());
        !response.get_header().has_error()
    });
    for store in 1..=3 {
        wait_until(|| {
            cluster
                .get_engine(store)
                .get_shard(region.id)
                .is_some_and(|s| s.restore_version() == 100)
        });
    }
    cluster.must_put(&key(b"row"), b"new-tenant");
    for store in 1..=3 {
        must_get_equal(
            &cluster.get_engine(store),
            region.id,
            &key(b"row"),
            b"new-tenant",
        );
    }
    for store in 1..=3 {
        cluster.stop_node(store);
    }
    for store in 1..=3 {
        cluster.run_node(store).unwrap();
    }
    cluster.reset_leader_of_region(region.id);
    let leader = cluster.leader_of_region(region.id).unwrap();
    let response = send_reset(&cluster, leader.store_id, &region, stale);
    assert!(response.get_header().has_error(), "{:?}", response);
    assert_eq!(cluster.get(&key(b"row")).unwrap(), b"new-tenant");
    for store in 1..=3 {
        must_get_equal(
            &cluster.get_engine(store),
            region.id,
            &key(b"row"),
            b"new-tenant",
        );
        assert_eq!(
            cluster
                .get_engine(store)
                .get_shard(region.id)
                .unwrap()
                .restore_version(),
            100
        );
    }
}

#[test]
fn test_keyspace_reset_rejects_writes_after_preparation() {
    let mut cluster = cluster_with_keyspace();
    let region = cluster.get_region(&key(b"row"));
    let stale = prepare_reset(&mut cluster, &region, 100);
    cluster.must_put(&key(b"row"), b"late-write");
    let leader = cluster.leader_of_region(region.id).unwrap();
    let response = send_reset(&cluster, leader.store_id, &region, stale);
    assert!(
        response
            .get_header()
            .get_error()
            .message
            .contains("applied progress changed"),
        "{:?}",
        response
    );
    assert_eq!(cluster.get(&key(b"row")).unwrap(), b"late-write");
    assert_eq!(
        cluster
            .get_engine(leader.store_id)
            .get_shard(region.id)
            .unwrap()
            .restore_version(),
        0
    );
}

#[test]
fn test_keyspace_reset_rejects_membership_change() {
    let mut cluster = cluster_with_keyspace();
    let region = cluster.get_region(&key(b"row"));
    let stale = prepare_reset(&mut cluster, &region, 100);
    let leader = cluster.leader_of_region(region.id).unwrap();
    let follower = region
        .peers
        .iter()
        .find(|p| p.store_id != leader.store_id)
        .unwrap()
        .clone();
    cluster.pd_client.must_remove_peer(region.id, follower);
    wait_until(|| {
        cluster.get_region(&key(b"row")).get_region_epoch().conf_ver
            > region.get_region_epoch().conf_ver
    });
    let response = send_reset(&cluster, leader.store_id, &region, stale);
    assert!(
        response.get_header().get_error().has_epoch_not_match(),
        "{:?}",
        response
    );
    assert_eq!(
        cluster
            .get_engine(leader.store_id)
            .get_shard(region.id)
            .unwrap()
            .restore_version(),
        0
    );
    cluster.must_put(&key(b"row"), b"after-conf-change");
    assert_eq!(cluster.get(&key(b"row")).unwrap(), b"after-conf-change");
}
