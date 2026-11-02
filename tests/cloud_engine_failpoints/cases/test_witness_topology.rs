// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    sync::{Arc, atomic::AtomicBool, mpsc},
    time::{Duration, Instant},
};

use kvproto::{metapb::Region, raft_serverpb::PeerState};
use pd_client::PdClient;
use raft::eraftpb::MessageType;
use rfstore::{
    RaftStoreRouter,
    store::{
        Callback, CasualMessage, StoreCapability, load_engine_meta, load_last_peer_state,
        load_witness_apply_state, rlog::CustomBuilder,
    },
};
use test_raftstore::{find_peer, new_admin_request, new_prepare_merge, new_request, sleep_ms};
use test_rfstore::{
    Cluster, Direction, NodeCluster, RegionPacketFilter, Simulator, configure_for_merge,
    must_get_equal, must_get_none, new_node_cluster, shard_must_not_exist,
};
use tikv_util::{
    HandyRwLock,
    config::ReadableDuration,
    store::{new_peer, new_witness_peer},
};
use txn_types::Key;

use super::FailpointGuard;

fn create_witness_cluster(full_follower: bool) -> Cluster<NodeCluster> {
    let mut cluster = new_node_cluster(0, 3);
    configure_for_merge(&mut cluster);
    cluster.cfg.raft_store.split_region_check_tick_interval = ReadableDuration::secs(600);
    cluster.cfg.raft_store.witness_pressure_sample_interval = ReadableDuration::millis(100);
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
    if full_follower {
        pd.must_add_peer(region_id, new_peer(3, 3));
    }
    pd.must_add_peer(region_id, new_witness_peer(2, 2));
    cluster
}

fn new_topology_cluster() -> Cluster<NodeCluster> {
    let mut cluster = create_witness_cluster(true);
    put_after_pressure_ready(&mut cluster, b"a", b"left");
    put_after_pressure_ready(&mut cluster, b"z", b"right");
    cluster
}

fn is_witness_pressure(error: &kvproto::errorpb::Error) -> bool {
    error.has_server_is_busy()
        && error.get_server_is_busy().get_reason() == "witness retained-log pressure"
}

/// A changed epoch/restarted W needs a fresh resource session. Retry only this
/// explicit transient admission error; all other failures remain immediate.
fn put_after_pressure_ready(cluster: &mut Cluster<NodeCluster>, key: &[u8], value: &[u8]) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match cluster.put(key, value) {
            Ok(()) => return,
            Err(error) if is_witness_pressure(&error) => {
                if Instant::now() >= deadline {
                    let region = cluster.get_region(key);
                    let evidence: Vec<_> = region
                        .get_peers()
                        .iter()
                        .map(|peer| {
                            let raft = cluster.get_raft_engine(peer.get_store_id());
                            (
                                peer.clone(),
                                load_last_peer_state(&raft, peer.get_id()),
                                cluster.raft_state(peer.get_id(), peer.get_store_id()),
                                load_witness_apply_state(&raft, peer.get_id()),
                            )
                        })
                        .collect();
                    panic!(
                        "witness pressure did not clear: {:?}, region {:?}, local evidence {:?}",
                        error, region, evidence
                    );
                }
                sleep_ms(10);
            }
            Err(error) => panic!("unexpected write admission error: {:?}", error),
        }
    }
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
    put_after_pressure_ready(&mut cluster, b"b", b"after-split");
    put_after_pressure_ready(&mut cluster, b"y", b"after-split");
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
    put_after_pressure_ready(&mut cluster, b"c", b"after-merge");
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

    // W publishing the split's control state does not prove that Full has
    // applied the children's initial flush. Establish that merge prerequisite
    // before injecting a failure in the later merge protocol.
    let deadline = Instant::now() + Duration::from_secs(15);
    for region in [&left, &right] {
        for peer in region
            .get_peers()
            .iter()
            .filter(|peer| !peer.get_is_witness())
        {
            while !cluster
                .get_engine(peer.get_store_id())
                .get_shard(region.get_id())
                .is_some_and(|shard| shard.get_initial_flushed())
            {
                assert!(
                    Instant::now() < deadline,
                    "Full split initial flush did not complete"
                );
                sleep_ms(10);
            }
        }
    }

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
    put_after_pressure_ready(&mut cluster, b"b", b"after-rollback");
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
    put_after_pressure_ready(&mut cluster, b"b", b"in-checkpoint");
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
    put_after_pressure_ready(&mut cluster, b"c", b"after-checkpoint");

    // Restore a real DFS baseline through the ordinary fenced restore path.
    let mut restore = baseline;
    let snapshot = restore.take_snapshot();
    restore.set_restore_shard(snapshot);
    restore
        .mut_restore_shard()
        .mut_schema_meta()
        .set_restore_version(1);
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
    put_after_pressure_ready(&mut cluster, b"d", b"after-restore");
    must_get_equal(
        &cluster.get_engine(3),
        restored.get_id(),
        b"d",
        b"after-restore",
    );
}

#[test]
fn test_witness_pressure_unknown_recovers_with_idle_heartbeat_without_new_ready() {
    // No second Full quorum can bypass the W pressure gate. Sampling fails
    // while the new membership/session starts, so the first write must wait.
    let unknown = FailpointGuard::new().cfg("witness_resource_sample_unknown", "return");
    let mut cluster = create_witness_cluster(false);
    let error = cluster.put(b"a", b"blocked").unwrap_err();
    assert!(is_witness_pressure(&error), "{:?}", error);
    drop(unknown);
    put_after_pressure_ready(&mut cluster, b"a", b"normal");
    must_get_equal(&cluster.get_engine(1), 1, b"a", b"normal");
    shard_must_not_exist(&cluster.get_engine(2), 1);

    // Flush triggered by the initial unknown state can finish first. The next
    // idle window exceeds the sample TTL without any log/Ready progress: only
    // validated leader probes can renew the known normal resource observation.
    sleep_ms(500);
    let leader = cluster.leader_of_region(1).unwrap();
    let before = cluster
        .raft_state(leader.get_id(), leader.get_store_id())
        .unwrap()
        .get_commit();
    sleep_ms(750);
    let after = cluster
        .raft_state(leader.get_id(), leader.get_store_id())
        .unwrap()
        .get_commit();
    assert_eq!(
        before, after,
        "idle W liveness unexpectedly required another control entry"
    );
    let result = cluster.put(b"b", b"after-idle");
    assert!(
        result.is_ok(),
        "fresh idle W space was not usable: {:?}",
        result
    );
    shard_must_not_exist(&cluster.get_engine(2), 1);
}

#[test]
fn test_witness_pressure_two_full_voters_keep_writing_when_witness_is_unreachable() {
    let mut cluster = new_topology_cluster();
    // Advance commit while F3 is stopped, then require another business write.
    // F3's stale matched index cannot fund this second write: it proves that
    // the W session has delivered a current known-normal resource report.
    cluster.stop_node(3);
    put_after_pressure_ready(&mut cluster, b"b", b"full-witness-quorum");
    put_after_pressure_ready(&mut cluster, b"c", b"normal-witness-confirmed");
    cluster.run_node(3).unwrap();
    must_get_equal(&cluster.get_engine(3), 1, b"c", b"normal-witness-confirmed");
    cluster.stop_node(2);
    for key in [b"d", b"e", b"f"] {
        put_after_pressure_ready(&mut cluster, key, b"two-full-quorum");
        must_get_equal(&cluster.get_engine(3), 1, key, b"two-full-quorum");
    }
}

#[test]
fn test_full_checkpoint_recovers_witness_old_term_backlog_without_log_truncation() {
    let mut cluster = new_topology_cluster();
    let region = cluster.get_region(b"a");
    let witness = find_peer(&region, 2).unwrap();
    // Heartbeats keep the W reachable, while business replication is blocked.
    // The two Full voters can commit a backlog larger than one Append window.
    cluster.add_recv_filter_on_node(
        2,
        Box::new(
            RegionPacketFilter::new(region.get_id(), 2)
                .direction(Direction::Recv)
                .msg_type(MessageType::MsgAppend),
        ),
    );
    let before = cluster
        .raft_state(witness.get_id(), 2)
        .unwrap()
        .get_last_index();
    let value = vec![b'x'; 16 * 1024];
    for index in 0..96 {
        put_after_pressure_ready(
            &mut cluster,
            format!("backlog-{index:03}").as_bytes(),
            &value,
        );
    }
    flush_region(&mut cluster, &region);
    let leader = cluster.leader_of_region(region.get_id()).unwrap();
    let checkpoint = load_engine_meta(
        &cluster.get_raft_engine(leader.get_store_id()),
        leader.get_store_id(),
        leader.get_id(),
    )
    .unwrap()
    .data_sequence;
    assert!(checkpoint > before + 96);
    assert!(
        cluster
            .get_raft_engine(leader.get_store_id())
            .get_raft_entry(leader.get_id(), before + 1)
            .is_some(),
        "checkpoint recovery must also work while the old logs are still available"
    );
    // Drain any Append that was already in transit when the filter was added.
    // All later business appends are still blocked throughout this interval.
    let blocked = cluster
        .raft_state(witness.get_id(), 2)
        .unwrap()
        .get_last_index();
    assert!(blocked < checkpoint);
    let old_term = cluster
        .get_raft_engine(2)
        .get_term(witness.get_id(), blocked)
        .unwrap();
    // A newer Full leader has a current-term no-op, but W's retained last entry
    // is still from the old term: RawNode::request_snapshot would reject it.
    let target = if leader.get_store_id() == 1 { 3 } else { 1 };
    cluster.must_transfer_leader(region.get_id(), find_peer(&region, target).unwrap().clone());
    assert!(
        cluster
            .raft_state(find_peer(&region, target).unwrap().get_id(), target)
            .unwrap()
            .get_term()
            > old_term
    );
    assert_eq!(
        cluster
            .raft_state(witness.get_id(), 2)
            .unwrap()
            .get_last_index(),
        blocked
    );
    let (sender, receiver) = mpsc::sync_channel(1);
    cluster.add_recv_filter_on_node(
        2,
        Box::new(
            RegionPacketFilter::new(region.get_id(), 2)
                .direction(Direction::Recv)
                .msg_type(MessageType::MsgSnapshot)
                .when(Arc::new(AtomicBool::new(false)))
                .set_msg_callback(Arc::new(move |message| {
                    let _ = sender.try_send(
                        message
                            .get_message()
                            .get_snapshot()
                            .get_metadata()
                            .get_index(),
                    );
                })),
        ),
    );
    // Only a fresh critical W report asks Full to replace that old committed
    // prefix. No follower-side request_snapshot or fabricated reject is used.
    let unknown = FailpointGuard::new().cfg("witness_resource_sample_unknown", "return");
    let received = receiver.recv_timeout(Duration::from_secs(15)).unwrap();
    assert!(received >= checkpoint);
    let deadline = Instant::now() + Duration::from_secs(15);
    while load_witness_apply_state(&cluster.get_raft_engine(2), witness.get_id())
        .unwrap()
        .is_none_or(|cursor| cursor.applied_index < received)
    {
        assert!(
            Instant::now() < deadline,
            "W did not durably install checkpoint {}",
            received
        );
        sleep_ms(10);
    }
    drop(unknown);
    cluster.clear_recv_filter_on_node(2);
    put_after_pressure_ready(&mut cluster, b"after-checkpoint-snapshot", b"ok");
    must_get_equal(
        &cluster.get_engine(1),
        region.get_id(),
        b"backlog-095",
        &value,
    );
    must_get_equal(
        &cluster.get_engine(3),
        region.get_id(),
        b"after-checkpoint-snapshot",
        b"ok",
    );
    shard_must_not_exist(&cluster.get_engine(2), region.get_id());
}
