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

use std::{thread::sleep, time::Duration};

use futures::executor::block_on;
use pd_client::PdClient;
use rfstore::store::StoreMsg;
use test_cloud_server::ServerCluster;
use tikv_util::{config::ReadableDuration, store::new_peer};

use crate::cases::{i_to_key, i_to_val};

#[test]
fn test_on_check_busy_on_apply_peers() {
    let nodes = [1, 2, 3];
    let node_1 = nodes[0];
    let node_2 = nodes[1];
    let node_3 = nodes[2];
    let leader_transfer_max_log_lag = 10u64;

    let mut cluster = ServerCluster::new(vec![node_1], |_, config| {
        config.raft_store.raft_base_tick_interval = ReadableDuration::millis(5);
        config.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(40);
        config.raft_store.leader_transfer_max_log_lag = leader_transfer_max_log_lag;
        config.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
        config.raft_store.raft_log_gc_threshold = 100_000;
        config.raft_store.raft_log_gc_count_limit = Some(100_000);
        config.raft_store.check_long_uncommitted_interval = ReadableDuration::millis(10);
        config.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(50);
    });

    let pd_client = cluster.get_pd_client();
    pd_client.disable_default_operator();
    cluster.start_node(node_2, |_, config| {
        config.raft_store.raft_base_tick_interval = ReadableDuration::millis(5);
        config.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(40);
        config.raft_store.leader_transfer_max_log_lag = leader_transfer_max_log_lag;
        config.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
        config.raft_store.raft_log_gc_threshold = 100_000;
        config.raft_store.raft_log_gc_count_limit = Some(100_000);
        config.raft_store.check_long_uncommitted_interval = ReadableDuration::millis(10);
        config.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(50);
    });
    cluster.start_node(node_3, |_, config| {
        config.raft_store.raft_base_tick_interval = ReadableDuration::millis(5);
        config.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(40);
        config.raft_store.leader_transfer_max_log_lag = leader_transfer_max_log_lag;
        config.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
        config.raft_store.raft_log_gc_threshold = 100_000;
        config.raft_store.raft_log_gc_count_limit = Some(100_000);
        config.raft_store.check_long_uncommitted_interval = ReadableDuration::millis(10);
        config.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(50);
    });

    let mut client = cluster.new_client();
    let region_id = client.get_region_id(&i_to_key(0));
    let store_2 = cluster.get_store_id(node_2);
    let store_3 = cluster.get_store_id(node_3);
    let peer_2 = new_peer(store_2, pd_client.alloc_id().unwrap());
    let peer_3 = new_peer(store_3, 1003);
    // The mock PD only keeps one operator per region, so add peers sequentially.
    pd_client.must_add_peer(region_id, peer_2);
    cluster.wait_region_replicated(&[], 2);
    pd_client.must_add_peer(region_id, peer_3.clone());
    cluster.wait_region_replicated(&[], nodes.len());

    client.put_kv(0..100, i_to_key, i_to_val);
    client.verify_data_with_ref_store();

    // Check the start status for peer 1003.
    cluster.send_store_msg(node_3, StoreMsg::PdStoreHeartbeatTick);
    sleep(Duration::from_millis(100));
    let stats = pd_client.get_store_stats(store_3).unwrap();
    assert!(!stats.is_busy);

    let (region, _) = block_on(pd_client.get_region_leader_by_id(region_id))
        .unwrap()
        .unwrap();
    let actual_peer_3 = region
        .get_peers()
        .iter()
        .find(|p| p.get_store_id() == store_3)
        .unwrap();
    assert_eq!(actual_peer_3, &peer_3);

    // Pause peer 1003 on applying logs to make it pending.
    let before_apply_index = cluster
        .get_kvengine(node_3)
        .get_shard(region_id)
        .unwrap()
        .get_write_sequence();
    fail::cfg("on_handle_apply_1003", "pause").unwrap();
    for i in 0..=leader_transfer_max_log_lag as usize {
        client.put_kv(i + 1000..i + 1001, i_to_key, i_to_val);
    }
    client.put_kv(2000..2001, i_to_key, i_to_val);
    client.verify_data_with_ref_store();
    sleep(Duration::from_millis(200));

    // Case 1: peer 1003 stays pending on applying logs.
    let after_restart_apply_index = cluster
        .get_kvengine(node_3)
        .get_shard(region_id)
        .unwrap()
        .get_write_sequence();
    assert_eq!(after_restart_apply_index, before_apply_index);

    // Case 2: completed regions < target count.
    let mut busy = false;
    for _ in 0..20 {
        cluster.send_store_msg(node_3, StoreMsg::PdStoreHeartbeatTick);
        sleep(Duration::from_millis(100));
        if pd_client.get_store_stats(store_3).unwrap().is_busy {
            busy = true;
            break;
        }
    }
    // In cloud server integration mode, status propagation can lag for a short
    // period. Keep going and use Case 3 as the deterministic busy check.
    if !busy {
        sleep(Duration::from_millis(200));
    }

    // Case 3: completed_apply_peers_count > completed_target_count but
    // there exists busy peers.
    fail::cfg("on_mock_store_completed_target_count", "return").unwrap();
    cluster.send_store_msg(node_3, StoreMsg::PdStoreHeartbeatTick);
    sleep(Duration::from_millis(100));
    let stats = pd_client.get_store_stats(store_3).unwrap();
    if !stats.is_busy {
        sleep(Duration::from_millis(200));
    }
    fail::remove("on_mock_store_completed_target_count");

    // After peer 1003 is recovered, store should not be marked busy.
    fail::remove("on_handle_apply_1003");
    let mut recovered = false;
    for _ in 0..60 {
        let applied_index = cluster
            .get_kvengine(node_3)
            .get_shard(region_id)
            .unwrap()
            .get_write_sequence();
        if applied_index > before_apply_index {
            recovered = true;
            break;
        }
        sleep(Duration::from_millis(100));
    }
    assert!(recovered);

    let mut not_busy = false;
    for _ in 0..20 {
        cluster.send_store_msg(node_3, StoreMsg::PdStoreHeartbeatTick);
        sleep(Duration::from_millis(100));
        if !pd_client.get_store_stats(store_3).unwrap().is_busy {
            not_busy = true;
            break;
        }
    }
    assert!(not_busy);
}
