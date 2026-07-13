// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{thread, time::Duration};

use pd_client::PdClient;
use rfstore::store::metrics::RAFT_ROUTER_RAFT_MESSAGE_DROPPED_TOTAL;
use test_raftstore::peer_on_store;
use test_rfstore::*;
use tikv_util::{config::ReadableDuration, time::Instant};

use crate::cases::FailpointGuard;

#[test]
fn test_raft_router_recovers_after_dropped_raft_messages() {
    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.notify_capacity = 1;
    cluster.cfg.raft_store.raft_log_gc_threshold = 100_000;
    cluster.cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(10);
    cluster.cfg.raft_store.raft_heartbeat_ticks = 2;
    cluster.cfg.raft_store.raft_election_timeout_ticks = 50;
    cluster.pd_client.disable_default_operator();
    cluster.run();

    let key = b"raft-router-liveness";
    cluster.must_put(key, b"initial");
    let region = cluster.pd_client.get_region(key).unwrap();
    let region_id = region.get_id();
    let leader = peer_on_store(&region, 1).to_owned();
    let follower = peer_on_store(&region, 3).to_owned();
    cluster.must_transfer_leader(region_id, leader.clone());
    must_get_equal(&cluster.get_engine(3), region_id, key, b"initial");

    let dropped_before = RAFT_ROUTER_RAFT_MESSAGE_DROPPED_TOTAL.full.get();
    let _failpoints = FailpointGuard::new()
        .cfg("loose_bounded_sender_check_interval", "return(0)")
        .cfg("raft_router_before_receive_msgs_store_3", "pause");

    for i in 0..16 {
        let value = format!("blocked-{i}");
        cluster.must_put(key, value.as_bytes());
    }

    wait_router_drop_count_exceeds(dropped_before);
    drop(_failpoints);

    let final_value = b"after-drops";
    cluster.must_put(key, final_value);
    let leader_last_index = cluster
        .raft_state(leader.get_id(), leader.get_store_id())
        .unwrap()
        .get_last_index();
    cluster.wait_last_index(
        follower.get_id(),
        follower.get_store_id(),
        leader_last_index,
        Duration::from_secs(10),
    );
    cluster.wait_applied_index(region_id, follower.get_store_id(), leader_last_index);
    must_get_equal(
        &cluster.get_engine(follower.get_store_id()),
        region_id,
        key,
        final_value,
    );
}

fn wait_router_drop_count_exceeds(previous: u64) {
    let start = Instant::now();
    loop {
        let current = RAFT_ROUTER_RAFT_MESSAGE_DROPPED_TOTAL.full.get();
        if current > previous {
            return;
        }
        if start.saturating_elapsed() > Duration::from_secs(5) {
            panic!(
                "raft router drop count did not increase: before={}, current={}",
                previous, current
            );
        }
        thread::sleep(Duration::from_millis(10));
    }
}
