// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::time::{Duration, Instant};

use kvproto::{metapb::Region, raft_serverpb::PeerState};
use pd_client::PdClient;
use rfstore::{
    RaftStoreRouter,
    store::{
        Callback, CasualMessage, StoreCapability, load_engine_meta, load_last_peer_state,
        load_witness_apply_state, rlog::CustomBuilder,
    },
};
use test_raftstore::{find_peer, new_admin_request, new_prepare_merge, new_request, sleep_ms};
use test_rfstore::{
    Cluster, NodeCluster, Simulator, configure_for_merge, must_get_equal, must_get_none,
    new_node_cluster, shard_must_not_exist,
};
use tikv_util::{
    HandyRwLock,
    config::ReadableDuration,
    store::{new_peer, new_witness_peer},
};
use txn_types::Key;

use super::FailpointGuard;

fn new_topology_cluster() -> Cluster<NodeCluster> {
    let mut cluster = new_node_cluster(0, 3);
    configure_for_merge(&mut cluster);
    cluster.cfg.raft_store.split_region_check_tick_interval = ReadableDuration::secs(600);
    cluster.pd_client.disable_default_operator();
    let engines = cluster.create_engines();
    let region_id = cluster.bootstrap_conf_change(engines);
    for node in 1..=3 {
        cluster.cfg.raft_store.store_capability = if node == 2 {
            StoreCapability::LogOnly
        } else {
            StoreCapability::Full
        };
        cluster.run_node(node).unwrap();
    }
    cluster.cfg.raft_store.store_capability = StoreCapability::Full;
    let pd = cluster.pd_client.clone();
    pd.must_add_peer(region_id, new_peer(3, 3));
    pd.must_add_peer(region_id, new_witness_peer(2, 2));
    cluster.must_put(b"a", b"left");
    cluster.must_put(b"z", b"right");
    cluster
}

fn wait_witness_region(cluster: &Cluster<NodeCluster>, region: &Region) {
    let witness = find_peer(region, 2).unwrap();
    assert!(witness.get_is_witness());
    let started = Instant::now();
    loop {
        let state = load_last_peer_state(&cluster.get_raft_engine(2), witness.get_id());
        if state.as_ref().is_some_and(|state| {
            state.get_state() == PeerState::Normal && state.get_region() == region
        }) && load_witness_apply_state(&cluster.get_raft_engine(2), witness.get_id())
            .unwrap()
            .is_some()
        {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "W did not publish {:?}",
            region
        );
        sleep_ms(10);
    }
    shard_must_not_exist(&cluster.get_engine(2), region.get_id());
}

fn restart_witness(cluster: &mut Cluster<NodeCluster>) {
    cluster.stop_node(2);
    cluster.cfg.raft_store.store_capability = StoreCapability::LogOnly;
    cluster.run_node(2).unwrap();
    cluster.cfg.raft_store.store_capability = StoreCapability::Full;
}

fn flush_region(cluster: &mut Cluster<NodeCluster>, region: &Region) {
    let leader = cluster.leader_of_region(region.get_id()).unwrap();
    let before = cluster
        .raft_state(leader.get_id(), leader.get_store_id())
        .unwrap()
        .get_commit();
    let mut request = new_request(
        region.get_id(),
        region.get_region_epoch().clone(),
        vec![],
        false,
    );
    request.mut_header().set_peer(leader.clone());
    let mut builder = CustomBuilder::new();
    builder.set_switch_mem_table(1);
    request.set_custom_request(builder.build());
    let response = cluster
        .call_command(request, Duration::from_secs(5))
        .unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
    let started = Instant::now();
    while load_engine_meta(
        &cluster.get_raft_engine(leader.get_store_id()),
        leader.get_store_id(),
        leader.get_id(),
    )
    .unwrap()
    .data_sequence
        < before
    {
        assert!(started.elapsed() < Duration::from_secs(15));
        sleep_ms(10);
    }
}

#[test]
fn test_log_store_split_merge_preserves_metadata_and_restarts_without_shards() {
    let mut cluster = new_topology_cluster();
    let pd = cluster.pd_client.clone();
    let original = pd.get_region(b"a").unwrap();
    cluster.must_split(&original, Key::from_raw(b"m").as_encoded());
    let left = pd.get_region(b"a").unwrap();
    let right = pd.get_region(b"z").unwrap();
    assert_ne!(left.get_id(), right.get_id());
    wait_witness_region(&cluster, &left);
    wait_witness_region(&cluster, &right);

    // Both derived peers retain their witness identity through engine reopen.
    restart_witness(&mut cluster);
    wait_witness_region(&cluster, &left);
    wait_witness_region(&cluster, &right);
    cluster.must_put(b"b", b"after-split");
    cluster.must_put(b"y", b"after-split");
    must_get_equal(&cluster.get_engine(3), left.get_id(), b"b", b"after-split");
    must_get_equal(&cluster.get_engine(3), right.get_id(), b"y", b"after-split");

    // The same Store/type mapping is retained when the source is retired.
    let source_witness = find_peer(&left, 2).unwrap().get_id();
    pd.must_merge(left.get_id(), right.get_id());
    let merged = pd.get_region(b"a").unwrap();
    wait_witness_region(&cluster, &merged);
    let started = Instant::now();
    while !load_last_peer_state(&cluster.get_raft_engine(2), source_witness)
        .is_some_and(|state| state.get_state() == PeerState::Tombstone)
    {
        assert!(started.elapsed() < Duration::from_secs(15));
        sleep_ms(10);
    }
    shard_must_not_exist(&cluster.get_engine(2), left.get_id());
    restart_witness(&mut cluster);
    wait_witness_region(&cluster, &merged);
    cluster.must_put(b"c", b"after-merge");
    must_get_equal(&cluster.get_engine(3), merged.get_id(), b"a", b"left");
    must_get_equal(&cluster.get_engine(3), merged.get_id(), b"z", b"right");
    must_get_equal(
        &cluster.get_engine(3),
        merged.get_id(),
        b"c",
        b"after-merge",
    );
}

#[test]
fn test_log_store_merge_rollback_keeps_control_epoch_and_data() {
    let mut cluster = new_topology_cluster();
    let pd = cluster.pd_client.clone();
    let original = pd.get_region(b"a").unwrap();
    cluster.must_split(&original, Key::from_raw(b"m").as_encoded());
    let left = pd.get_region(b"a").unwrap();
    let right = pd.get_region(b"z").unwrap();
    wait_witness_region(&cluster, &left);
    wait_witness_region(&cluster, &right);

    // All source voters request the existing merge protocol to roll back.
    let guard = FailpointGuard::new().cfg("on_schedule_merge_error", "return");
    let request = new_admin_request(
        left.get_id(),
        left.get_region_epoch(),
        new_prepare_merge(right.clone()),
    );
    let response = cluster
        .call_command_on_leader(request, Duration::from_secs(5))
        .unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
    let witness = find_peer(&left, 2).unwrap();
    let started = Instant::now();
    while !load_last_peer_state(&cluster.get_raft_engine(2), witness.get_id()).is_some_and(
        |state| {
            state.get_state() == PeerState::Normal
                && state.get_region().get_region_epoch().get_version()
                    >= left.get_region_epoch().get_version() + 2
        },
    ) {
        assert!(started.elapsed() < Duration::from_secs(15));
        sleep_ms(10);
    }
    drop(guard);
    restart_witness(&mut cluster);
    let rolled_back = pd.get_region(b"a").unwrap();
    wait_witness_region(&cluster, &rolled_back);
    cluster.must_put(b"b", b"after-rollback");
    must_get_equal(
        &cluster.get_engine(3),
        left.get_id(),
        b"b",
        b"after-rollback",
    );
    must_get_equal(&cluster.get_engine(3), right.get_id(), b"z", b"right");
}

#[test]
fn test_log_store_restore_shard_advances_control_without_materializing_data() {
    let mut cluster = new_topology_cluster();
    let pd = cluster.pd_client.clone();
    let original = pd.get_region(b"a").unwrap();
    cluster.must_split(&original, Key::from_raw(b"m").as_encoded());
    let region = pd.get_region(b"a").unwrap();
    cluster.must_put(b"b", b"in-checkpoint");
    flush_region(&mut cluster, &region);
    let leader = cluster.leader_of_region(region.get_id()).unwrap();
    let baseline = load_engine_meta(
        &cluster.get_raft_engine(leader.get_store_id()),
        leader.get_store_id(),
        leader.get_id(),
    )
    .unwrap()
    .to_change_set();
    assert!(!baseline.get_snapshot().get_l0_creates().is_empty());
    cluster.must_put(b"c", b"after-checkpoint");

    // Restore a real DFS baseline through the ordinary fenced restore path.
    let mut restore = baseline;
    let snapshot = restore.take_snapshot();
    restore.set_restore_shard(snapshot);
    restore.mut_restore_shard().mut_schema_meta().set_restore_version(1);
    let (sender, receiver) = std::sync::mpsc::channel();
    let callback = Callback::write(Box::new(move |response| {
        sender.send(response.response).unwrap();
    }));
    cluster
        .sim
        .rl()
        .get_router(leader.get_store_id())
        .unwrap()
        .send_casual_msg(
            region.get_id(),
            CasualMessage::RestoreShard {
                cs: restore,
                expected_conf_ver: Some(region.get_region_epoch().get_conf_ver()),
                callback,
            },
        );
    let response = receiver.recv_timeout(Duration::from_secs(15)).unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
    let started = Instant::now();
    let witness = find_peer(&region, 2).unwrap();
    while !load_last_peer_state(&cluster.get_raft_engine(2), witness.get_id()).is_some_and(
        |state| {
            state.get_region().get_region_epoch().get_version()
                == region.get_region_epoch().get_version() + 1
        },
    ) {
        assert!(started.elapsed() < Duration::from_secs(15));
        sleep_ms(10);
    }
    restart_witness(&mut cluster);
    let restored = pd.get_region(b"a").unwrap();
    wait_witness_region(&cluster, &restored);
    must_get_equal(
        &cluster.get_engine(3),
        restored.get_id(),
        b"b",
        b"in-checkpoint",
    );
    must_get_none(&cluster.get_engine(3), restored.get_id(), b"c");
    cluster.must_put(b"d", b"after-restore");
    must_get_equal(
        &cluster.get_engine(3),
        restored.get_id(),
        b"d",
        b"after-restore",
    );
}
