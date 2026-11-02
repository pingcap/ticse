// Copyright 2026 PingCAP, Inc.

use std::{convert::TryInto, sync::Arc, thread, time::Duration};

use kvproto::raft_cmdpb::RaftCmdRequest;
use pd_client::PdClient;
use test_pd_client::PdClientExt;
use test_raftstore::{
    new_admin_request, new_get_cmd, new_peer, new_region_leader_cmd, new_request,
    new_status_request, new_transfer_leader_cmd, sleep_ms,
};
use test_rfstore::*;
use tikv_util::debug;

#[test]
fn test_server_basic_transfer_leader() {
    let mut cluster = new_node_cluster(0, 3);
    // heartbeat ticks can't be higher than election timeout ticks.
    cluster.cfg.raft_store.raft_heartbeat_ticks = 9;
    let reserved_time = Duration::from_millis(
        cluster.cfg.raft_store.raft_base_tick_interval.as_millis()
            * cluster.cfg.raft_store.raft_heartbeat_ticks as u64
            + cluster
                .cfg
                .raft_store
                .max_entry_cache_warmup_duration
                .as_millis(),
    );
    cluster.run();

    // transfer leader to (2, 2) first to make address resolve happen early.
    cluster.must_transfer_leader(1, new_peer(2, 2));
    cluster.must_transfer_leader(1, new_peer(1, 1));

    let mut region = cluster.get_region(b"k3");

    // ensure follower has latest entries before transfer leader.
    cluster.must_put(b"k1", b"v1");
    must_get_equal(&cluster.get_engine(2), region.id, b"k1", b"v1");

    // check if transfer leader is fast enough.
    let leader = cluster.leader_of_region(1).unwrap();
    let admin_req = new_transfer_leader_cmd(new_peer(2, 2));
    let mut req = new_admin_request(1, region.get_region_epoch(), admin_req);
    req.mut_header().set_peer(leader);
    cluster.call_command(req, Duration::from_secs(3)).unwrap();
    thread::sleep(reserved_time);
    assert_eq!(
        cluster.query_leader(2, 1, Duration::from_secs(5)),
        Some(new_peer(2, 2))
    );

    let mut req = new_write_request(
        region.get_id(),
        region.take_region_epoch(),
        new_put_cmd(b"k3", b"v3"),
    );
    req.mut_header().set_peer(new_peer(2, 2));
    // transfer leader to (1, 1)
    cluster.must_transfer_leader(1, new_peer(1, 1));
    // send request to old leader (2, 2) directly and verify it fails
    let resp = cluster.call_command(req, Duration::from_secs(5)).unwrap();
    assert!(resp.get_header().get_error().has_not_leader());
}

#[test]
fn test_server_pd_transfer_leader() {
    let mut cluster = new_node_cluster(0, 3);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    cluster.must_put(b"k", b"v");

    // call command on this leader directly, must successfully.
    let mut region = cluster.get_region(b"");
    let mut req = new_request(
        region.get_id(),
        region.take_region_epoch(),
        vec![new_get_cmd(b"k")],
        false,
    );

    for id in 1..4 {
        // select a new leader to transfer
        pd_client.transfer_leader(region.get_id(), new_peer(id, id), vec![]);

        for _ in 0..100 {
            // reset leader and wait transfer successfully.
            cluster.reset_leader_of_region(1);

            sleep_ms(20);

            if let Some(leader) = cluster.leader_of_region(1) {
                if leader.get_id() == id {
                    // make sure new leader apply an entry on its term
                    // so we can use its local reader safely
                    cluster.must_put(b"k1", b"v1");
                    break;
                }
            }
        }

        assert_eq!(cluster.leader_of_region(1), Some(new_peer(id, id)));
        req.mut_header().set_peer(new_peer(id, id));
        debug!("requesting {:?}", req);
        let resp = cluster
            .call_command(req.clone(), Duration::from_secs(5))
            .unwrap();
        assert!(!resp.get_header().has_error(), "{:?}", resp);
        assert_eq!(resp.get_responses()[0].get_get().get_value(), b"v");
    }
}

#[test]
#[ignore = "need to cherry pick https://github.com/tikv/tikv/pull/11063"]
fn test_server_pd_transfer_leader_multi_target() {
    let mut cluster = new_node_cluster(0, 3);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    let mut region = pd_client.get_region(b"k").unwrap();

    cluster.must_put(b"k1", b"v1");
    must_get_equal(&cluster.get_engine(3), region.id, b"k1", b"v1");
    cluster.add_send_filter(IsolationFilterFactory::new(3));
    cluster.must_put(b"k2", b"v2");
    // append index of the cluster will finally be 2, 2, 1
    must_get_equal(&cluster.get_engine(1), region.id, b"k2", b"v2");
    must_get_equal(&cluster.get_engine(2), region.id, b"k2", b"v2");
    must_get_none(&cluster.get_engine(3), region.id, b"k2");

    // select multi target leaders to transfer
    // set `peer` to 3, make sure the new leader comes from `peers`
    pd_client.transfer_leader(
        region.get_id(),
        new_peer(3, 3),
        vec![new_peer(2, 2), new_peer(3, 3)],
    );

    for _ in 0..100 {
        // reset leader and wait transfer successfully.
        cluster.reset_leader_of_region(1);

        sleep_ms(20);

        if let Some(leader) = cluster.leader_of_region(1) {
            if leader.get_id() == 2 {
                break;
            }
        }
    }

    // Give some time for leader to commit the first entry
    // todo: It shouldn't need this, but for now and for v2, without it, the test is
    // not stable.
    thread::sleep(Duration::from_millis(100));

    // call command on this leader directly, must successfully.
    let mut req = new_request(
        region.get_id(),
        region.take_region_epoch(),
        vec![new_get_cmd(b"k1")],
        false,
    );
    let leader = cluster.leader_of_region(1).unwrap();
    assert_eq!(leader, new_peer(2, 2), "leader {:?}", leader);
    req.mut_header()
        .set_peer(new_peer(leader.store_id, leader.id));
    let resp = cluster.call_command(req, Duration::from_secs(5)).unwrap();
    assert!(!resp.get_header().has_error(), "{:?}", resp);
    assert_eq!(resp.get_responses()[0].get_get().get_value(), b"v1");
}

/// All requests after the outage use cached Region metadata and direct TiKV
/// routing. In particular, no leader lookup or operator can fall back to PD.
#[test]
fn test_witness_recovers_lagging_full_voter_without_pd() {
    recover_lagging_full_voter_without_pd(false, WitnessRecoveryAdmission::LeaderPlan);
}

#[test]
fn test_log_store_recovers_lagging_full_voter_without_pd() {
    recover_lagging_full_voter_without_pd(true, WitnessRecoveryAdmission::LeaderPlan);
}

#[test]
fn test_log_store_selects_local_recovery_after_full_and_pd_fail() {
    recover_lagging_full_voter_without_pd(true, WitnessRecoveryAdmission::Local);
}

#[test]
fn test_log_store_recovers_multiple_regions_after_full_and_pd_fail() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use futures::executor::block_on;
    use kvproto::{
        metapb::{Peer, Region},
        raft_cmdpb::{AdminCmdType, AdminRequest, SplitRequest},
    };
    use raft::eraftpb::MessageType;
    use rfstore::store::{Callback, ColdRegionPolicy, load_engine_meta, load_witness_apply_state};
    use test_raftstore::new_snap_cmd;
    use tikv_util::{HandyRwLock, config::ReadableDuration, store::new_witness_peer};
    use txn_types::Key;

    struct RecoveryRegion {
        region: Region,
        key: Vec<u8>,
        leader: Peer,
        witness: Peer,
        follower: Peer,
        committed: u64,
        transfers: Arc<AtomicUsize>,
    }

    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(20);
    cluster.cfg.raft_store.raft_heartbeat_ticks = 2;
    cluster.cfg.raft_store.raft_election_timeout_ticks = 10;
    cluster.cfg.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(100);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
    // Keep the production sampling interval: short single-Region test values
    // would expire while this Store serializes physical seals for eight peers.
    assert_eq!(
        cluster.cfg.raft_store.witness_pressure_sample_interval,
        ReadableDuration::secs(1),
    );
    cluster.cfg.raft_store.cold_region.policy = ColdRegionPolicy::Enabled;
    let healthy = cluster.cfg.raft_store.witness_disk_stats_for_test;
    let pd = cluster.pd_client.clone();
    pd.disable_default_operator();
    let parent_id = start_recovery_cluster(&mut cluster, true);
    pd.must_add_peer(parent_id, new_peer(3, 3));
    pd.must_add_peer(parent_id, new_witness_peer(2, 2));

    // Populate independent Regions before the fault, and drain their split
    // dependencies so this exercises Store owner fairness rather than replay
    // of an unfinished parent/child topology.
    let keys: Vec<_> = (0..8)
        .map(|index| format!("region-{index:02}").into_bytes())
        .collect();
    for key in &keys {
        cluster.must_put(key, b"baseline");
    }
    let parent = pd.get_region(&keys[0]).unwrap();
    let mut admin = AdminRequest::default();
    admin.set_cmd_type(AdminCmdType::BatchSplit);
    for (index, key) in keys.iter().enumerate().skip(1) {
        let child_id = index as u64 * 100;
        let mut split = SplitRequest::default();
        split.set_split_key(Key::from_raw(key).into_encoded());
        split.set_new_region_id(child_id);
        split.set_new_peer_ids(
            parent
                .get_peers()
                .iter()
                .map(|peer| child_id + peer.store_id)
                .collect(),
        );
        split.set_right_derive(true);
        admin.mut_splits().mut_requests().push(split);
    }
    let mut request = new_admin_request(parent_id, parent.get_region_epoch(), admin);
    request.mut_header().set_peer(new_peer(1, 1));
    let response = cluster
        .call_command(request, Duration::from_secs(5))
        .unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
    let mut regions = response
        .get_admin_response()
        .get_splits()
        .get_regions()
        .to_vec();
    regions.sort_by(|a, b| a.get_start_key().cmp(b.get_start_key()));
    assert_eq!(regions.len(), keys.len());
    let mut recovery = Vec::new();
    for (region, key) in regions.into_iter().zip(keys) {
        let peer = |store| {
            region
                .get_peers()
                .iter()
                .find(|peer| peer.store_id == store)
                .unwrap()
                .clone()
        };
        let leader = peer(1);
        let witness = peer(2);
        let follower = peer(3);
        assert!(witness.get_is_witness());
        cluster.must_transfer_leader(region.id, leader.clone());
        must_get_equal(&cluster.get_engine(3), region.id, &key, b"baseline");
        recovery.push(RecoveryRegion {
            region,
            key,
            leader,
            witness,
            follower,
            committed: 0,
            transfers: Arc::new(AtomicUsize::new(0)),
        });
    }
    // Each selected Region's physical rollover includes serial WAL barriers;
    // eight Regions can legitimately take longer than one Region's timeout.
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while recovery
        .iter()
        .any(|item| cluster.get_raft_engine(2).has_dependents(item.region.id))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "split dependencies did not drain: {:?}",
            recovery
                .iter()
                .map(|item| {
                    let engine = cluster.get_raft_engine(2);
                    let mut dependents = Vec::new();
                    engine.with_dependents(item.region.id, |values| {
                        dependents.extend(values.iter().copied());
                    });
                    dependents.sort_unstable();
                    let meta = load_engine_meta(&engine, 2, item.witness.id);
                    (
                        item.region.id,
                        dependents,
                        meta.map(|meta| {
                            (
                                meta.seq,
                                meta.data_sequence,
                                meta.parent.as_ref().map(|p| p.id),
                            )
                        }),
                        load_witness_apply_state(&engine, item.witness.id).unwrap(),
                        cluster.raft_state(item.witness.id, 2),
                    )
                })
                .collect::<Vec<_>>()
        );
        sleep_ms(10);
    }

    // Every F misses acknowledged entries, while heartbeats and election
    // traffic remain connected. Observe each real W-origin TimeoutNow without
    // dropping it or issuing any recovery campaign/transfer ourselves.
    let block_logs = Arc::new(AtomicBool::new(true));
    let hold_votes = Arc::new(AtomicBool::new(true));
    for item in &recovery {
        cluster.sim.wl().add_recv_filter(
            3,
            Box::new(
                RegionPacketFilter::new(item.region.id, 3)
                    .direction(Direction::Recv)
                    .msg_type(MessageType::MsgAppend)
                    .msg_type(MessageType::MsgSnapshot)
                    .when(block_logs.clone()),
            ),
        );
        cluster.sim.wl().add_recv_filter(
            2,
            Box::new(
                RegionPacketFilter::new(item.region.id, 2)
                    .direction(Direction::Recv)
                    .msg_type(MessageType::MsgRequestVoteResponse)
                    .msg_type(MessageType::MsgRequestPreVoteResponse)
                    .when(hold_votes.clone()),
            ),
        );
        let transfers = item.transfers.clone();
        let transfer_target = item.follower.id;
        cluster.sim.wl().add_send_filter(
            2,
            Box::new(
                RegionPacketFilter::new(item.region.id, 2)
                    .direction(Direction::Send)
                    .msg_type(MessageType::MsgTimeoutNow)
                    .when(Arc::new(AtomicBool::new(false)))
                    .set_msg_callback(Arc::new(move |message| {
                        if message.get_to_peer().get_id() == transfer_target {
                            transfers.fetch_add(1, Ordering::SeqCst);
                        }
                    })),
            ),
        )
    }
    for item in &mut recovery {
        // The fixture stores raw keys, while PD's Region lookup expects
        // encoded keys. Route by the cached split response so long common
        // prefixes cannot put another Region's key into the first child.
        let mut write = new_write_request(
            item.region.id,
            item.region.get_region_epoch().clone(),
            new_put_cmd(&item.key, b"acknowledged"),
        );
        write.mut_header().set_peer(item.leader.clone());
        must_call_after_witness_pressure_ready(&cluster, write);
        must_get_equal(
            &cluster.get_engine(1),
            item.region.id,
            &item.key,
            b"acknowledged",
        );
        // The persisted RaftState may still describe the previous Ready when
        // the write callback returns. Use the data that actually applied on
        // Full, so an old commit index cannot masquerade as the acknowledged
        // entry or let an already-caught-up follower pass this setup.
        item.committed = cluster.apply_state(item.region.id, 1).get_applied_index();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while load_witness_apply_state(&cluster.get_raft_engine(2), item.witness.id)
            .unwrap()
            .is_none_or(|state| state.get_applied_index() < item.committed)
        {
            assert!(std::time::Instant::now() < deadline);
            sleep_ms(10);
        }
        assert!(
            cluster
                .raft_state(item.follower.id, 3)
                .unwrap()
                .get_last_index()
                < item.committed,
            "Region {} did not create a real lag: F last {:?}, acknowledged index {}",
            item.region.id,
            cluster.raft_state(item.follower.id, 3),
            item.committed,
        );
    }

    // Pressure appears only after Full and PD fail, so no surviving Full can
    // supply the recovery owner. One Store window must serve all Regions.
    pd.set_available(false);
    block_on(pd.get_tso()).unwrap_err();
    cluster.stop_node(1);
    let capacity = healthy.unwrap().0;
    cluster
        .mut_rfstore_config_manager(2)
        .unwrap()
        .set_witness_disk_stats_for_test(Some((capacity, capacity / 10)))
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(marker) = cluster
            .get_raft_engine(2)
            .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
        {
            assert_eq!(u64::from_le_bytes(marker[..8].try_into().unwrap()), 6);
            let owner_region = u64::from_le_bytes(marker[24..32].try_into().unwrap());
            assert!(recovery.iter().any(|item| item.region.id == owner_region));
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no local recovery owner selected"
        );
        sleep_ms(10);
    }
    hold_votes.store(false, Ordering::SeqCst);
    block_logs.store(false, Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(45);
    for item in &recovery {
        while local_region_leader(&cluster, item.region.id, 3) != Some(item.follower.id)
            || item.transfers.load(Ordering::SeqCst) == 0
            || cluster.apply_state(item.region.id, 3).get_applied_index() < item.committed
        {
            assert!(
                std::time::Instant::now() < deadline,
                "Region {} did not recover through W",
                item.region.id
            );
            sleep_ms(10);
        }
        let engine = cluster.get_engine(3);
        let snapshot = engine.get_snap_access(item.region.id).unwrap();
        let value = snapshot.get(kvengine::WRITE_CF, &item.key, 0);
        assert_eq!(
            value.get_value(),
            b"acknowledged",
            "Region {}, key {:?}, acknowledged index {}, F data apply {:?}, F raft {:?}, metadata {:?}",
            item.region.id,
            item.key,
            item.committed,
            cluster.apply_state(item.region.id, 3),
            cluster.raft_state(item.follower.id, 3),
            load_engine_meta(&cluster.get_raft_engine(3), 3, item.follower.id),
        );
    }

    // Return physical space to healthy only after every protected repair and
    // transfer. Cached direct reads/writes must work while PD remains down.
    cluster
        .mut_rfstore_config_manager(2)
        .unwrap()
        .set_witness_disk_stats_for_test(healthy)
        .unwrap();
    for item in &recovery {
        let mut write = new_write_request(
            item.region.id,
            item.region.get_region_epoch().clone(),
            new_put_cmd(&item.key, b"after-recovery"),
        );
        write.mut_header().set_peer(item.follower.clone());
        must_call_after_witness_pressure_ready(&cluster, write);
        let mut read = new_request(
            item.region.id,
            item.region.get_region_epoch().clone(),
            vec![new_snap_cmd()],
            false,
        );
        read.mut_header().set_peer(item.follower.clone());
        // Use the ordinary CSE snapshot-read path with the cached routing.
        // Legacy Get's range check expects encoded keys, whereas this fixture
        // writes raw keys through CustomRequest, as the storage engine does.
        let (tx, rx) = std::sync::mpsc::channel();
        cluster.sim.wl().async_read(
            item.follower.store_id,
            None,
            read,
            Callback::read(Box::new(move |response| drop(tx.send(response)))),
        );
        let response = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(
            !response.response.get_header().has_error(),
            "{:?}",
            response.response,
        );
        let snapshot = response.snapshot.unwrap();
        assert_eq!(
            snapshot
                .snap
                .get(kvengine::WRITE_CF, &item.key, 0)
                .get_value(),
            b"after-recovery"
        );
        shard_must_not_exist(&cluster.get_engine(2), item.region.id);
        block_on(pd.get_region_by_id(item.region.id)).unwrap_err();
    }
    block_on(pd.get_tso()).unwrap_err();
    pd.set_available(true);
}

#[derive(Clone, Copy)]
enum WitnessRecoveryAdmission {
    LeaderPlan,
    Local,
}

#[test]
fn test_log_store_recovers_parent_when_child_campaigns_first_without_pd() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use futures::executor::block_on;
    use kvproto::raft_cmdpb::{AdminCmdType, AdminRequest, SplitRequest};
    use raft::eraftpb::MessageType;
    use rfstore::store::{ColdRegionPolicy, load_engine_meta, load_last_peer_state};
    use tikv_util::{HandyRwLock, config::ReadableDuration, store::new_witness_peer};
    use txn_types::Key;

    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(10);
    cluster.cfg.raft_store.raft_election_timeout_ticks = 2000;
    cluster.cfg.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(100);
    cluster.cfg.raft_store.witness_pressure_sample_interval = ReadableDuration::millis(20);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
    cluster.cfg.raft_store.cold_region.policy = ColdRegionPolicy::Enabled;
    let pd = cluster.pd_client.clone();
    pd.disable_default_operator();
    let parent_id = start_recovery_cluster(&mut cluster, true);
    pd.must_add_peer(parent_id, new_peer(3, 3));
    pd.must_add_peer(parent_id, new_witness_peer(2, 2));
    cluster.must_put(b"a-base", b"baseline");
    cluster.must_put(b"z-base", b"baseline");
    must_get_equal(&cluster.get_engine(3), parent_id, b"z-base", b"baseline");
    let parent = pd.get_region(b"z-base").unwrap();

    // F3 stays before the split. Child initial-flush entries cannot reach W,
    // so its metadata still needs the parent's retained log prefix.
    let block_parent_logs = Arc::new(AtomicBool::new(true));
    cluster.sim.wl().add_recv_filter(
        3,
        Box::new(
            RegionPacketFilter::new(parent_id, 3)
                .direction(Direction::Recv)
                .msg_type(MessageType::MsgAppend)
                .msg_type(MessageType::MsgSnapshot)
                .when(block_parent_logs.clone()),
        ),
    );
    let child_id = 100;
    let block_child_logs = Arc::new(AtomicBool::new(true));
    cluster.sim.wl().add_recv_filter(
        2,
        Box::new(
            RegionPacketFilter::new(child_id, 2)
                .direction(Direction::Recv)
                .msg_type(MessageType::MsgAppend)
                .when(block_child_logs.clone()),
        ),
    );
    cluster.must_put(b"a-lag", b"acknowledged");
    cluster.must_put(b"z-lag", b"acknowledged");
    let mut split = SplitRequest::default();
    split.set_split_key(Key::from_raw(b"m").into_encoded());
    split.set_new_region_id(child_id);
    split.set_new_peer_ids(
        parent
            .get_peers()
            .iter()
            .map(|peer| 100 + peer.get_store_id())
            .collect(),
    );
    split.set_right_derive(true);
    let mut admin = AdminRequest::default();
    admin.set_cmd_type(AdminCmdType::BatchSplit);
    admin.mut_splits().mut_requests().push(split);
    let mut request = new_admin_request(parent_id, parent.get_region_epoch(), admin);
    request.mut_header().set_peer(new_peer(1, 1));
    let response = cluster
        .call_command(request, Duration::from_secs(5))
        .unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
    let started = std::time::Instant::now();
    let child = loop {
        if let Some(state) = load_last_peer_state(&cluster.get_raft_engine(2), 102) {
            let region = state.get_region();
            if load_engine_meta(
                &cluster.get_raft_engine(2),
                102,
                region.get_region_epoch().get_version(),
            )
            .is_some_and(|meta| {
                meta.parent
                    .as_ref()
                    .is_some_and(|parent| parent.id == parent_id)
            }) && local_region_leader(&cluster, child_id, 2).is_some()
            {
                break region.clone();
            }
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "split child was not installed with its parent dependency"
        );
        sleep_ms(10);
    };
    assert!(cluster.get_raft_engine(2).has_dependents(parent_id));
    // The split response precedes PD's asynchronous parent heartbeat. Use
    // W's installed epoch so this fault targets recovery, not stale routing.
    let parent = load_last_peer_state(&cluster.get_raft_engine(2), 2)
        .unwrap()
        .take_region();
    assert_eq!(
        parent.get_region_epoch().get_version(),
        child.get_region_epoch().get_version()
    );

    // No Full or PD can construct a new drain plan. Let the healthy sample
    // expire, then explicitly campaign the dependent child before its parent.
    pd.set_available(false);
    block_on(pd.get_tso()).unwrap_err();
    cluster.stop_node(1);
    sleep_ms(200);
    let started = std::time::Instant::now();
    loop {
        request_recovery_election(&mut cluster, &child, 2, 1);
        if let Some(marker) = cluster
            .get_raft_engine(2)
            .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
        {
            assert_eq!(u64::from_le_bytes(marker[..8].try_into().unwrap()), 6);
            assert_eq!(
                u64::from_le_bytes(marker[24..32].try_into().unwrap()),
                child_id
            );
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "child did not select local recovery first"
        );
        sleep_ms(10);
    }

    // Parent progress must bypass the dependent candidate's otherwise idle
    // window, without converting W to Full or waiting for PD assistance.
    block_parent_logs.store(false, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while local_region_leader(&cluster, parent_id, 3) != Some(3) {
        request_recovery_election(&mut cluster, &parent, 2, 1);
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "dependent child owner blocked parent recovery: owner {:?}, parent W raft {:?}, child W raft {:?}, parent F raft {:?}, parent F apply {:?}",
            cluster
                .get_raft_engine(2)
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .map(|marker| marker[..marker.len().min(40)].to_vec()),
            cluster.raft_state(2, 2),
            cluster.raft_state(102, 2),
            cluster.raft_state(3, 3),
            cluster.apply_state(parent_id, 3),
        );
        sleep_ms(20);
    }
    must_get_equal(&cluster.get_engine(3), parent_id, b"z-lag", b"acknowledged");
    must_get_equal(&cluster.get_engine(3), child_id, b"a-lag", b"acknowledged");

    // Once parent replay installs F3's child Shard, the data voter can win
    // that Region too; all acknowledged keys and new writes remain available.
    block_child_logs.store(false, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while cluster
        .get_raft_engine(2)
        .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
        .is_some()
    {
        assert!(started.elapsed() < Duration::from_secs(15));
        sleep_ms(10);
    }
    let started = std::time::Instant::now();
    while local_region_leader(&cluster, child_id, 3) != Some(103) {
        request_recovery_election(&mut cluster, &child, 3, 2);
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "child Full voter did not become ready"
        );
        sleep_ms(20);
    }
    let mut write = new_write_request(
        child_id,
        child.get_region_epoch().clone(),
        new_put_cmd(b"a-after", b"available"),
    );
    write.mut_header().set_peer(new_peer(3, 103));
    must_call_after_witness_pressure_ready(&cluster, write);
    must_get_equal(&cluster.get_engine(3), child_id, b"a-after", b"available");
    shard_must_not_exist(&cluster.get_engine(2), parent_id);
    shard_must_not_exist(&cluster.get_engine(2), child_id);
    block_on(pd.get_region_by_id(parent_id)).unwrap_err();
    block_on(pd.get_tso()).unwrap_err();
    pd.set_available(true);
}

fn request_recovery_election(
    cluster: &mut Cluster<NodeCluster>,
    region: &kvproto::metapb::Region,
    target_store: u64,
    source_store: u64,
) {
    let target = region
        .get_peers()
        .iter()
        .find(|peer| peer.get_store_id() == target_store)
        .unwrap();
    let source = region
        .get_peers()
        .iter()
        .find(|peer| peer.get_store_id() == source_store)
        .unwrap();
    // Raft envelopes carry the sender's term. A lagging Full may still be
    // below W's term; using the recipient's term can create a tied election.
    let term = cluster
        .raft_state(source.get_id(), source_store)
        .unwrap()
        .get_term();
    let mut message = kvproto::raft_serverpb::RaftMessage::default();
    message.set_region_id(region.get_id());
    message.set_region_epoch(region.get_region_epoch().clone());
    message.set_from_peer(source.clone());
    message.set_to_peer(target.clone());
    let raft = message.mut_message();
    raft.set_msg_type(raft::eraftpb::MessageType::MsgTimeoutNow);
    raft.set_from(source.get_id());
    raft.set_to(target.get_id());
    raft.set_term(term);
    cluster.send_raft_msg(message).unwrap();
}

/// Boots each dedicated Store with its actual immutable capability. The shared
/// cluster configuration is restored after startup so later Full restarts keep
/// their mode; a W restart explicitly restores LogOnly below.
fn start_recovery_cluster(cluster: &mut Cluster<NodeCluster>, fixed_stores: bool) -> u64 {
    use rfstore::store::StoreCapability;

    if !fixed_stores {
        return cluster.run_conf_change();
    }
    let capabilities: Vec<_> = (1..=cluster.count)
        .map(|node_id| {
            if node_id == 2 {
                StoreCapability::LogOnly
            } else {
                StoreCapability::Full
            }
        })
        .collect();
    let engines = cluster.create_engines_with_store_capabilities(&capabilities);
    let region_id = cluster.bootstrap_conf_change(engines);
    for (index, capability) in capabilities.into_iter().enumerate() {
        cluster.cfg.raft_store.store_capability = capability;
        cluster.run_node((index + 1) as u64).unwrap();
    }
    cluster.cfg.raft_store.store_capability = StoreCapability::Full;
    region_id
}

fn restart_recovery_witness(cluster: &mut Cluster<NodeCluster>, fixed_stores: bool) {
    let configured = cluster.cfg.raft_store.store_capability;
    if fixed_stores {
        cluster.cfg.raft_store.store_capability = rfstore::store::StoreCapability::LogOnly;
    }
    cluster.stop_node(2);
    cluster.run_node(2).unwrap();
    cluster.cfg.raft_store.store_capability = configured;
}

fn must_call_after_witness_pressure_ready<T: Simulator>(
    cluster: &Cluster<T>,
    request: RaftCmdRequest,
) {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let response = cluster
            .call_command(request.clone(), Duration::from_secs(5))
            .unwrap();
        if !response.get_header().has_error() {
            return;
        }
        let error = response.get_header().get_error();
        assert!(
            error.has_server_is_busy()
                && error.get_server_is_busy().get_reason() == "witness retained-log pressure"
                && std::time::Instant::now() < deadline,
            "{:?}",
            response
        );
        sleep_ms(10);
    }
}

fn local_region_leader<T: Simulator>(
    cluster: &Cluster<T>,
    region_id: u64,
    store_id: u64,
) -> Option<u64> {
    let req = new_status_request(region_id, new_peer(store_id, 0), new_region_leader_cmd());
    cluster
        .call_command(req, Duration::from_secs(1))
        .ok()
        .map(|resp| {
            resp.get_status_response()
                .get_region_leader()
                .get_leader()
                .get_id()
        })
}

#[test]
fn test_log_store_bootstraps_new_witness_after_recovery_owner_retirement() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use raft::eraftpb::MessageType;
    use rfstore::store::load_witness_apply_state;
    use tikv_util::{HandyRwLock, config::ReadableDuration, store::new_witness_peer};

    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(20);
    cluster.cfg.raft_store.raft_heartbeat_ticks = 2;
    cluster.cfg.raft_store.raft_election_timeout_ticks = 10;
    cluster.cfg.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(100);
    cluster.cfg.raft_store.witness_pressure_sample_interval = ReadableDuration::millis(10);
    let healthy = cluster.cfg.raft_store.witness_disk_stats_for_test;
    let pd = cluster.pd_client.clone();
    pd.disable_default_operator();
    let region_id = start_recovery_cluster(&mut cluster, true);
    pd.must_add_peer(region_id, new_peer(3, 3));
    pd.must_add_peer(region_id, new_witness_peer(2, 2));
    cluster.must_put(b"baseline", b"before-new-witness");
    let committed = cluster.raft_state(1, 1).unwrap().get_commit();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while load_witness_apply_state(&cluster.get_raft_engine(2), 2)
        .unwrap()
        .is_none_or(|state| state.get_applied_index() < committed)
    {
        assert!(std::time::Instant::now() < deadline);
        sleep_ms(10);
    }

    // Select and physically retire a real recovery owner. Its next-window
    // reservation remains in the Store when the current W is later removed.
    let hold_leader = Arc::new(AtomicBool::new(true));
    for sender in [1, 3] {
        cluster.sim.wl().add_send_filter(
            sender,
            Box::new(
                RegionPacketFilter::new(region_id, 2)
                    .direction(Direction::Recv)
                    .msg_type(MessageType::MsgAppend)
                    .msg_type(MessageType::MsgHeartbeat)
                    .when(hold_leader.clone()),
            ),
        );
    }
    let capacity = healthy.unwrap().0;
    cluster
        .mut_rfstore_config_manager(2)
        .unwrap()
        .set_witness_disk_stats_for_test(Some((capacity, capacity / 10)))
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while cluster
        .get_raft_engine(2)
        .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
        .is_none()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "W did not select a recovery owner"
        );
        sleep_ms(10);
    }
    hold_leader.store(false, Ordering::SeqCst);
    cluster
        .mut_rfstore_config_manager(2)
        .unwrap()
        .set_witness_disk_stats_for_test(healthy)
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while cluster
        .get_raft_engine(2)
        .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
        .is_some()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "W did not physically retire its owner"
        );
        sleep_ms(10);
    }
    cluster.must_transfer_leader(region_id, new_peer(1, 1));

    // A new peer incarnation has no local checkpoint or RFEngine row. It must
    // sample real healthy space and accept its first snapshot without trying
    // to construct a recovery-only owner from a nonexistent checkpoint.
    pd.must_remove_peer(region_id, new_witness_peer(2, 2));
    assert!(cluster.get_raft_engine(2).get_truncated_index(22).is_none());
    pd.must_add_peer(region_id, new_witness_peer(2, 22));
    cluster.must_put(b"after-new-witness", b"available");
    let committed = cluster.raft_state(1, 1).unwrap().get_commit();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while load_witness_apply_state(&cluster.get_raft_engine(2), 22)
        .unwrap()
        .is_none_or(|state| state.get_applied_index() < committed)
    {
        assert!(
            std::time::Instant::now() < deadline,
            "fresh W did not bootstrap after owner retirement"
        );
        sleep_ms(10);
    }
    must_get_equal(
        &cluster.get_engine(3),
        region_id,
        b"baseline",
        b"before-new-witness",
    );
    must_get_equal(
        &cluster.get_engine(3),
        region_id,
        b"after-new-witness",
        b"available",
    );
    shard_must_not_exist(&cluster.get_engine(2), region_id);
}

#[test]
fn test_log_store_hands_off_to_new_full_leader_with_stale_configuration_without_pd() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use futures::executor::block_on;
    use raft::eraftpb::MessageType;
    use rfstore::store::{ColdRegionPolicy, load_last_peer_state, load_witness_apply_state};
    use tikv_util::{HandyRwLock, config::ReadableDuration, store::new_witness_peer};

    let mut cluster = new_node_cluster(0, 4);
    let healthy_disk_stats = cluster.cfg.raft_store.witness_disk_stats_for_test;
    cluster.cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(20);
    cluster.cfg.raft_store.raft_heartbeat_ticks = 2;
    cluster.cfg.raft_store.raft_election_timeout_ticks = 10;
    cluster.cfg.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(100);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
    cluster.cfg.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.pd_store_heartbeat_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.cold_region.policy = ColdRegionPolicy::Enabled;
    let pd = cluster.pd_client.clone();
    pd.disable_default_operator();
    let region_id = start_recovery_cluster(&mut cluster, true);
    pd.must_add_peer(region_id, new_peer(3, 3));
    pd.must_add_peer(region_id, new_witness_peer(2, 2));
    cluster.must_put(b"baseline", b"before-replacement");
    must_get_equal(
        &cluster.get_engine(3),
        region_id,
        b"baseline",
        b"before-replacement",
    );
    let before = cluster.raft_state(1, 1).unwrap().get_commit();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while load_witness_apply_state(&cluster.get_raft_engine(2), 2)
        .unwrap()
        .is_none_or(|state| state.get_applied_index() < before)
    {
        assert!(std::time::Instant::now() < deadline);
        sleep_ms(10);
    }

    // Replace a Full while W misses the configuration entries. Heartbeats
    // still reveal the new leader, whose ID is absent from W's local members.
    let block_logs = Arc::new(AtomicBool::new(true));
    let block_heartbeats = Arc::new(AtomicBool::new(false));
    // Filter on the Full senders so restarting W cannot reset the blockade.
    for sender in [1, 3, 4] {
        cluster.sim.wl().add_send_filter(
            sender,
            Box::new(
                RegionPacketFilter::new(region_id, 2)
                    .direction(Direction::Recv)
                    .msg_type(MessageType::MsgAppend)
                    .msg_type(MessageType::MsgSnapshot)
                    .when(block_logs.clone()),
            ),
        );
        cluster.sim.wl().add_send_filter(
            sender,
            Box::new(
                RegionPacketFilter::new(region_id, 2)
                    .direction(Direction::Recv)
                    .msg_type(MessageType::MsgHeartbeat)
                    .when(block_heartbeats.clone()),
            ),
        );
    }
    pd.must_add_peer(region_id, new_peer(4, 4));
    cluster.must_transfer_leader(region_id, new_peer(4, 4));
    pd.must_remove_peer(region_id, new_peer(1, 1));
    let region = pd.get_region(b"baseline").unwrap();
    cluster.stop_node(1);
    let old = load_last_peer_state(&cluster.get_raft_engine(2), 2).unwrap();
    assert!(
        !old.get_region()
            .get_peers()
            .iter()
            .any(|peer| peer.get_id() == 4)
    );
    assert!(
        old.get_region().get_region_epoch().get_conf_ver()
            < region.get_region_epoch().get_conf_ver()
    );

    // Restart under pressure to select a recovery-only owner from the old
    // durable configuration. No external role conversion or recovery request
    // can make this follower recognize Full through committed apply yet.
    let capacity = healthy_disk_stats.unwrap().0;
    cluster.cfg.raft_store.witness_disk_stats_for_test = Some((capacity, capacity / 10));
    // An initial heartbeat delay makes the local election Tick select its
    // finite recovery window before the replacement leader is discovered.
    block_heartbeats.store(true, Ordering::SeqCst);
    restart_recovery_witness(&mut cluster, true);
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while cluster
        .get_raft_engine(2)
        .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
        .is_none()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "W did not follow replacement Full under its owner"
        );
        sleep_ms(10);
    }
    block_heartbeats.store(false, Ordering::SeqCst);
    while local_region_leader(&cluster, region_id, 2) != Some(4) {
        assert!(
            std::time::Instant::now() < deadline,
            "W did not discover replacement Full"
        );
        sleep_ms(10);
    }
    assert!(
        !load_last_peer_state(&cluster.get_raft_engine(2), 2)
            .unwrap()
            .get_region()
            .get_peers()
            .iter()
            .any(|peer| peer.get_id() == 4)
    );

    // Leave only replacement Full and W, with PD unavailable throughout
    // physical seal. Newer-conf heartbeats must keep this Full's quorum alive
    // while their commit remains capped at W's frozen local boundary.
    let term = cluster.raft_state(4, 4).unwrap().get_term();
    pd.set_available(false);
    block_on(pd.get_tso()).unwrap_err();
    cluster.stop_node(3);
    cluster
        .mut_rfstore_config_manager(2)
        .unwrap()
        .set_witness_disk_stats_for_test(healthy_disk_stats)
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while cluster
        .get_raft_engine(2)
        .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
        .is_some()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "stale configuration kept the recovery owner forever"
        );
        sleep_ms(10);
    }
    assert_eq!(local_region_leader(&cluster, region_id, 4), Some(4));
    assert_eq!(cluster.raft_state(4, 4).unwrap().get_term(), term);

    // Normal replication applies the missing membership after handoff, then
    // the surviving Full provides reads and writes without PD assistance.
    block_logs.store(false, Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while load_last_peer_state(&cluster.get_raft_engine(2), 2)
        .unwrap()
        .get_region()
        .get_region_epoch()
        != region.get_region_epoch()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "W did not catch up its configuration"
        );
        sleep_ms(10);
    }
    let mut write = new_write_request(
        region_id,
        region.get_region_epoch().clone(),
        new_put_cmd(b"after-replacement", b"available"),
    );
    write.mut_header().set_peer(new_peer(4, 4));
    must_call_after_witness_pressure_ready(&cluster, write);
    must_get_equal(
        &cluster.get_engine(4),
        region_id,
        b"baseline",
        b"before-replacement",
    );
    must_get_equal(
        &cluster.get_engine(4),
        region_id,
        b"after-replacement",
        b"available",
    );
    shard_must_not_exist(&cluster.get_engine(2), region_id);
    block_on(pd.get_region_by_id(region_id)).unwrap_err();
    pd.set_available(true);
}

fn recover_lagging_full_voter_without_pd(fixed_stores: bool, admission: WitnessRecoveryAdmission) {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use futures::executor::block_on;
    use raft::eraftpb::MessageType;
    use rfstore::store::{ColdRegionPolicy, load_witness_apply_state};
    use tikv_util::{HandyRwLock, config::ReadableDuration, store::new_witness_peer};

    let mut cluster = new_node_cluster(0, 3);
    let healthy_disk_stats = cluster.cfg.raft_store.witness_disk_stats_for_test;
    cluster.cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(20);
    cluster.cfg.raft_store.raft_heartbeat_ticks = 2;
    cluster.cfg.raft_store.raft_election_timeout_ticks = 10;
    cluster.cfg.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(100);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
    cluster.cfg.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.pd_store_heartbeat_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.cold_region.policy = ColdRegionPolicy::Enabled;
    let pd = cluster.pd_client.clone();
    pd.disable_default_operator();
    let region_id = start_recovery_cluster(&mut cluster, fixed_stores);
    pd.must_add_peer(region_id, new_peer(3, 3));
    pd.must_add_peer(region_id, new_witness_peer(2, 2));
    cluster.must_put(b"baseline", b"before-failure");
    must_get_equal(
        &cluster.get_engine(3),
        region_id,
        b"baseline",
        b"before-failure",
    );
    let region = pd.get_region(b"baseline").unwrap();

    // Keep the full follower alive but prevent log delivery. The leader and W
    // alone acknowledge writes which the lagging F cannot elect itself with.
    let block_logs = Arc::new(AtomicBool::new(true));
    cluster.sim.wl().add_recv_filter(
        3,
        Box::new(
            RegionPacketFilter::new(region_id, 3)
                .direction(Direction::Recv)
                .msg_type(MessageType::MsgAppend)
                .msg_type(MessageType::MsgSnapshot)
                .when(block_logs.clone()),
        ),
    );
    for i in 0..16 {
        cluster.must_put(format!("before-crash-{i}").as_bytes(), b"acknowledged");
    }
    let committed = cluster.raft_state(1, 1).unwrap().get_commit();
    let started = std::time::Instant::now();
    while load_witness_apply_state(&cluster.get_raft_engine(2), 2)
        .unwrap()
        .is_none_or(|state| state.get_applied_index() < committed)
    {
        assert!(started.elapsed() < Duration::from_secs(10));
        sleep_ms(10);
    }
    assert!(cluster.raft_state(3, 3).unwrap().get_last_index() < committed);
    // A local-only case loses both PD and the Full leader before disk pressure
    // is injected. Hold election responses until W durably selects its own
    // recovery budget; no live Full can supply a drain plan during this step.
    let hold_votes = Arc::new(AtomicBool::new(matches!(
        admission,
        WitnessRecoveryAdmission::Local
    )));
    if matches!(admission, WitnessRecoveryAdmission::Local) {
        cluster.sim.wl().add_recv_filter(
            2,
            Box::new(
                RegionPacketFilter::new(region_id, 2)
                    .direction(Direction::Recv)
                    .msg_type(MessageType::MsgRequestVoteResponse)
                    .msg_type(MessageType::MsgRequestPreVoteResponse)
                    .when(hold_votes.clone()),
            ),
        );
        pd.set_available(false);
        cluster.stop_node(1);
        assert!(
            cluster
                .get_raft_engine(2)
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .is_none()
        );
    }
    let capacity = healthy_disk_stats.unwrap().0;
    match admission {
        WitnessRecoveryAdmission::LeaderPlan => {
            cluster.cfg.raft_store.witness_disk_stats_for_test = Some((capacity, capacity / 10));
            restart_recovery_witness(&mut cluster, fixed_stores);
        }
        WitnessRecoveryAdmission::Local => {
            cluster
                .mut_rfstore_config_manager(2)
                .unwrap()
                .set_witness_disk_stats_for_test(Some((capacity, capacity / 10)))
                .unwrap();
        }
    }
    if fixed_stores {
        let started = std::time::Instant::now();
        let marker = loop {
            if let Some(marker) = cluster
                .get_raft_engine(2)
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
            {
                break marker;
            }
            assert!(
                started.elapsed() < Duration::from_secs(15),
                "critical W did not durably publish its Store owner"
            );
            sleep_ms(10);
        };
        if matches!(admission, WitnessRecoveryAdmission::Local) {
            assert_eq!(
                u64::from_le_bytes(marker[..8].try_into().unwrap()),
                6,
                "W must publish a recovery-only owner without a Full plan"
            );
            assert_ne!(local_region_leader(&cluster, region_id, 2), Some(2));
        }
    }
    shard_must_not_exist(&cluster.get_engine(2), region_id);

    // Drop the first TimeoutNow to exercise autonomous retry after raft-rs'
    // transfer timeout, while observing that W really performs the handoff.
    let drop_timeout = Arc::new(AtomicBool::new(true));
    let transfer_attempts = Arc::new(AtomicUsize::new(0));
    let dropped = drop_timeout.clone();
    let attempts = transfer_attempts.clone();
    cluster.sim.wl().add_send_filter(
        2,
        Box::new(
            RegionPacketFilter::new(region_id, 2)
                .direction(Direction::Send)
                .msg_type(MessageType::MsgTimeoutNow)
                .when(drop_timeout)
                .set_msg_callback(Arc::new(move |_| {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    dropped.store(false, Ordering::SeqCst);
                })),
        ),
    );
    pd.set_available(false);
    block_on(pd.get_region_by_id(region_id)).unwrap_err();
    block_on(pd.get_tso()).unwrap_err();
    block_on(pd.get_store_async(2)).unwrap_err();
    if matches!(admission, WitnessRecoveryAdmission::LeaderPlan) {
        cluster.stop_node(1);
    }
    hold_votes.store(false, Ordering::SeqCst);

    let started = std::time::Instant::now();
    while local_region_leader(&cluster, region_id, 2) != Some(2) {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "W did not win the election"
        );
        sleep_ms(10);
    }
    shard_must_not_exist(&cluster.get_engine(2), region_id);
    assert_eq!(transfer_attempts.load(Ordering::SeqCst), 0);
    let mut witness_write = new_write_request(
        region_id,
        region.get_region_epoch().clone(),
        new_put_cmd(b"on-witness", b"rejected"),
    );
    witness_write.mut_header().set_peer(new_witness_peer(2, 2));
    let resp = cluster
        .call_command(witness_write, Duration::from_secs(1))
        .unwrap();
    assert!(resp.get_header().get_error().has_not_leader(), "{:?}", resp);

    // Once log delivery resumes, W repairs F and hands leadership to it without
    // PD or an external TransferLeader request. PD remains unavailable throughout.
    block_logs.store(false, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while local_region_leader(&cluster, region_id, 3) != Some(3)
        || local_region_leader(&cluster, region_id, 2) != Some(3)
    {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "automatic recovery did not finish"
        );
        sleep_ms(10);
    }
    assert!(transfer_attempts.load(Ordering::SeqCst) >= 2);
    for i in 0..16 {
        must_get_equal(
            &cluster.get_engine(3),
            region_id,
            format!("before-crash-{i}").as_bytes(),
            b"acknowledged",
        );
    }

    // The fixed 90%-used sample above drives owner selection but cannot
    // observe space reclaimed by the test RFEngine. Switch W to the healthy
    // sample after the protected recovery has handed leadership to F. PD is
    // still unavailable, and neither node restarts nor PD assistance may be
    // used to publish the fresh normal report that reopens business admission.
    cluster
        .mut_rfstore_config_manager(2)
        .unwrap()
        .set_witness_disk_stats_for_test(healthy_disk_stats)
        .unwrap();
    let mut write = new_write_request(
        region_id,
        region.get_region_epoch().clone(),
        new_put_cmd(b"after-recovery", b"available"),
    );
    write.mut_header().set_peer(new_peer(3, 3));
    must_call_after_witness_pressure_ready(&cluster, write);
    let mut read = new_request(
        region_id,
        region.get_region_epoch().clone(),
        vec![new_get_cmd(b"after-recovery")],
        false,
    );
    read.mut_header().set_peer(new_peer(3, 3));
    let resp = cluster.call_command(read, Duration::from_secs(5)).unwrap();
    assert!(!resp.get_header().has_error(), "{:?}", resp);
    assert_eq!(resp.get_responses()[0].get_get().get_value(), b"available");
    block_on(pd.get_region_by_id(region_id)).unwrap_err();
    block_on(pd.get_tso()).unwrap_err();
    shard_must_not_exist(&cluster.get_engine(2), region_id);
    pd.set_available(true);
}

/// W independently GCs the prefix required by a lagging F, then recovers F
/// from shared DFS and the retained suffix without PD.
#[test]
fn test_witness_recovers_full_voter_from_snapshot_without_pd() {
    recover_full_voter_from_snapshot_without_pd(false);
}

#[test]
fn test_log_store_recovers_full_voter_from_snapshot_without_pd() {
    recover_full_voter_from_snapshot_without_pd(true);
}

fn recover_full_voter_from_snapshot_without_pd(fixed_stores: bool) {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use futures::executor::block_on;
    use raft::eraftpb::MessageType;
    use rfstore::store::{
        ColdRegionPolicy, decode_snap_data, load_engine_meta, load_witness_apply_state,
        rlog::CustomBuilder,
    };
    use tikv_util::{HandyRwLock, config::ReadableDuration, store::new_witness_peer};

    let (_dfs_dir, _oss, mut dfs_config) =
        test_cloud_server::oss::prepare_dfs("witness-snapshot-gc");
    dfs_config.immutable_gc = true;
    let dfs = kvengine::dfs::new_dfs_from_config(dfs_config);
    let mut cluster = new_node_cluster(0, 3);
    cluster.set_dfs(dfs.clone());
    let healthy_disk_stats = cluster.cfg.raft_store.witness_disk_stats_for_test;
    cluster.cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(20);
    cluster.cfg.raft_store.raft_heartbeat_ticks = 2;
    cluster.cfg.raft_store.raft_election_timeout_ticks = 10;
    cluster.cfg.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(100);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.pd_store_heartbeat_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.cold_region.policy = ColdRegionPolicy::Enabled;
    let pd = cluster.pd_client.clone();
    pd.disable_default_operator();
    let region_id = start_recovery_cluster(&mut cluster, fixed_stores);
    pd.must_add_peer(region_id, new_peer(3, 3));
    pd.must_add_peer(region_id, new_witness_peer(2, 2));
    cluster.must_put(b"baseline", b"before-failure");
    must_get_equal(
        &cluster.get_engine(3),
        region_id,
        b"baseline",
        b"before-failure",
    );
    let follower_last_index = cluster.raft_state(3, 3).unwrap().get_last_index();
    let block_logs = Arc::new(AtomicBool::new(true));
    cluster.sim.wl().add_recv_filter(
        3,
        Box::new(
            RegionPacketFilter::new(region_id, 3)
                .direction(Direction::Recv)
                .msg_type(MessageType::MsgAppend)
                .msg_type(MessageType::MsgSnapshot)
                .when(block_logs.clone()),
        ),
    );

    // Flush acknowledged writes while F cannot receive logs. Only the shared
    // DFS files will contain these keys after W drops the prefix.
    for i in 0..16 {
        cluster.must_put(format!("snapshot-key-{i}").as_bytes(), b"from-dfs");
    }
    let before_flush = cluster.raft_state(1, 1).unwrap().get_commit();
    let mut region = pd.get_region(b"baseline").unwrap();
    let mut flush = new_request(region_id, region.get_region_epoch().clone(), vec![], false);
    flush.mut_header().set_peer(new_peer(1, 1));
    let mut builder = CustomBuilder::new();
    builder.set_switch_mem_table(1);
    flush.set_custom_request(builder.build());
    let resp = cluster.call_command(flush, Duration::from_secs(5)).unwrap();
    assert!(!resp.get_header().has_error(), "{:?}", resp);
    let started = std::time::Instant::now();
    let snapshot_index = loop {
        let meta = load_engine_meta(&cluster.get_raft_engine(1), 1, 1).unwrap();
        if meta.data_sequence >= before_flush {
            assert!(meta.seq > meta.data_sequence);
            assert!(
                !meta
                    .to_change_set()
                    .get_snapshot()
                    .get_l0_creates()
                    .is_empty()
            );
            break meta.data_sequence;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "flush did not finish"
        );
        sleep_ms(10);
    };
    assert!(snapshot_index > follower_last_index);

    // W independently truncates to the persisted file boundary even though
    // F is behind. Restart it with a 90%-used Raft device to drive the
    // production pressure-triggered GC path deterministically.
    let capacity = healthy_disk_stats.unwrap().0;
    cluster.cfg.raft_store.witness_disk_stats_for_test = Some((capacity, capacity / 10));
    restart_recovery_witness(&mut cluster, fixed_stores);
    cluster.wait_log_truncated(2, 2, snapshot_index);
    assert_eq!(
        cluster.truncated_state(2, 2).unwrap().get_index(),
        snapshot_index
    );
    // Expire the canonical baseline keys. W must reconstruct protection from
    // ShardMeta and discover recovery copies before sending F a snapshot.
    let references =
        rfstore::store::file_refs::collect_raft_file_references(&cluster.get_raft_engine(2), 2)
            .unwrap();
    for (_, files) in references {
        for id in files {
            let key = dfs.file_key(id, kvengine::dfs::FileType::Sst);
            dfs.get_runtime()
                .block_on(dfs.mark_gc_object(&key, 0))
                .unwrap();
            dfs.get_runtime()
                .block_on(dfs.permanently_remove_gc_object(&key))
                .unwrap();
        }
    }
    // Physical reclamation lowers device pressure after logical truncation.
    // Reopen W with the healthy sample and verify the durable GC boundary.
    cluster.cfg.raft_store.witness_disk_stats_for_test = healthy_disk_stats;
    restart_recovery_witness(&mut cluster, fixed_stores);
    assert_eq!(
        cluster.truncated_state(2, 2).unwrap().get_index(),
        snapshot_index
    );
    let started = std::time::Instant::now();
    while cluster
        .get_raft_engine(2)
        .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
        .is_some()
    {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "completed checkpoint owner was not reclaimed"
        );
        sleep_ms(10);
    }
    assert!(
        cluster
            .get_raft_engine(2)
            .get_term(2, follower_last_index + 1)
            .is_none()
    );
    let references =
        rfstore::store::file_refs::collect_raft_file_references(&cluster.get_raft_engine(2), 2)
            .unwrap();
    let meta = load_engine_meta(&cluster.get_raft_engine(2), 2, 2).unwrap();
    let referenced_files = &references
        .iter()
        .find(|(id, _)| *id == region_id)
        .unwrap()
        .1;
    for file_id in meta.all_file_keys() {
        assert!(referenced_files.contains(&file_id));
    }
    assert!(rfstore::store::file_refs::legacy_dfs_gc_fenced(
        &cluster.get_raft_engine(2)
    ));
    shard_must_not_exist(&cluster.get_engine(2), region_id);

    // Keep a committed suffix beyond the snapshot so recovery must install DFS
    // data and then replay logs before the typed transfer can complete.
    for i in 0..8 {
        cluster.must_put(format!("suffix-key-{i}").as_bytes(), b"from-log");
    }
    let committed = cluster.raft_state(1, 1).unwrap().get_commit();
    let started = std::time::Instant::now();
    while load_witness_apply_state(&cluster.get_raft_engine(2), 2)
        .unwrap()
        .is_none_or(|state| state.get_applied_index() < committed)
    {
        assert!(started.elapsed() < Duration::from_secs(10));
        sleep_ms(10);
    }
    // Re-enter critical pressure only after the unflushed suffix is durable on
    // W. A dedicated Store selects its finite owner without moving the DFS
    // checkpoint, so recovery must use both the snapshot and the retained
    // suffix from the protected election/transfer IO window.
    cluster.cfg.raft_store.witness_disk_stats_for_test = Some((capacity, capacity / 10));
    restart_recovery_witness(&mut cluster, fixed_stores);
    if fixed_stores {
        let started = std::time::Instant::now();
        while cluster
            .get_raft_engine(2)
            .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
            .is_none()
        {
            assert!(
                started.elapsed() < Duration::from_secs(15),
                "critical W did not publish an owner before snapshot recovery"
            );
            sleep_ms(10);
        }
    }
    region = pd.get_region(b"baseline").unwrap();
    let (snapshot_tx, snapshot_rx) = std::sync::mpsc::channel();
    let transfer_count = Arc::new(AtomicUsize::new(0));
    let transfers = transfer_count.clone();
    cluster.sim.wl().add_send_filter(
        2,
        Box::new(
            RegionPacketFilter::new(region_id, 2)
                .direction(Direction::Send)
                .msg_type(MessageType::MsgSnapshot)
                .msg_type(MessageType::MsgTimeoutNow)
                .when(Arc::new(AtomicBool::new(false)))
                .set_msg_callback(Arc::new(move |msg| {
                    if msg.get_to_peer().get_id() == 3 {
                        if msg.get_message().get_msg_type() == MessageType::MsgSnapshot {
                            let _ = snapshot_tx.send(msg.get_message().get_snapshot().clone());
                        } else {
                            transfers.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                })),
        ),
    );
    pd.set_available(false);
    block_on(pd.get_region_by_id(region_id)).unwrap_err();
    block_on(pd.get_tso()).unwrap_err();
    block_on(pd.get_store_async(2)).unwrap_err();
    cluster.stop_node(1);
    let started = std::time::Instant::now();
    while local_region_leader(&cluster, region_id, 2) != Some(2) {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "W did not win the election"
        );
        sleep_ms(10);
    }
    shard_must_not_exist(&cluster.get_engine(2), region_id);
    block_logs.store(false, Ordering::SeqCst);
    let snapshot = snapshot_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    assert_eq!(snapshot.get_metadata().get_index(), snapshot_index);
    let (snapshot_region, change_set) = decode_snap_data(snapshot.get_data()).unwrap();
    assert_eq!(snapshot_region, region);
    assert_eq!(
        change_set.get_snapshot().get_data_sequence(),
        snapshot_index
    );
    assert!(!change_set.get_snapshot().get_l0_creates().is_empty());

    let started = std::time::Instant::now();
    while local_region_leader(&cluster, region_id, 3) != Some(3)
        || local_region_leader(&cluster, region_id, 2) != Some(3)
    {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "snapshot recovery did not finish"
        );
        sleep_ms(10);
    }
    assert!(transfer_count.load(Ordering::SeqCst) > 0);
    assert!(cluster.truncated_state(3, 3).unwrap().get_index() >= snapshot_index);
    for i in 0..16 {
        must_get_equal(
            &cluster.get_engine(3),
            region_id,
            format!("snapshot-key-{i}").as_bytes(),
            b"from-dfs",
        );
    }
    for i in 0..8 {
        must_get_equal(
            &cluster.get_engine(3),
            region_id,
            format!("suffix-key-{i}").as_bytes(),
            b"from-log",
        );
    }
    // Let the fixed disk sample observe reclaimed capacity after transfer.
    // Recovery must reopen admission without restarting W or consulting PD.
    cluster
        .mut_rfstore_config_manager(2)
        .unwrap()
        .set_witness_disk_stats_for_test(healthy_disk_stats)
        .unwrap();
    let mut write = new_write_request(
        region_id,
        region.get_region_epoch().clone(),
        new_put_cmd(b"after-snapshot", b"available"),
    );
    write.mut_header().set_peer(new_peer(3, 3));
    must_call_after_witness_pressure_ready(&cluster, write);
    let mut read = new_request(
        region_id,
        region.get_region_epoch().clone(),
        vec![new_get_cmd(b"after-snapshot")],
        false,
    );
    read.mut_header().set_peer(new_peer(3, 3));
    let resp = cluster.call_command(read, Duration::from_secs(5)).unwrap();
    assert!(!resp.get_header().has_error(), "{:?}", resp);
    assert_eq!(resp.get_responses()[0].get_get().get_value(), b"available");
    block_on(pd.get_region_by_id(region_id)).unwrap_err();
    block_on(pd.get_tso()).unwrap_err();
    shard_must_not_exist(&cluster.get_engine(2), region_id);
    pd.set_available(true);
}
