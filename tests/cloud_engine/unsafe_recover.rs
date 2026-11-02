// Copyright 2025 PingCAP, Inc.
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

use std::{str::FromStr, thread, time::Duration};

use futures::executor::block_on;
use http::{Request, Uri};
use hyper::Body;
use kvengine::ShardStats;
use pd_client::PdClient;
use rstest::rstest;
use test_cloud_server::{ServerCluster, alloc_node_id_vec, must_wait};
use tikv_util::{codec::bytes::encode_bytes, info};

use crate::{TestEncryptionMode, generate_keyspace_key};

#[rstest]
#[case(TestEncryptionMode::Disabled)]
#[case(TestEncryptionMode::Legacy)]
#[case(TestEncryptionMode::Metadata)]
fn test_unsafe_recover(#[case] encryption_mode: TestEncryptionMode) {
    test_util::init_log_for_test();
    let keyspace_id = 42;

    let nodes = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(nodes.clone(), |_, _| {});
    cluster.wait_region_replicated(&[], 3);

    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();
    let i_to_key = generate_keyspace_key(keyspace_id);

    pd_client
        .set_keyspace_encryption(keyspace_id, encryption_mode.keyspace_encryption_config())
        .unwrap();
    client.split_keyspaces([keyspace_id]);
    cluster.wait_region_replicated(&i_to_key(0), 3);

    let encoded_split_key = encode_bytes(&i_to_key(100));
    block_on(
        pd_client
            .split_regions_with_retry(vec![encoded_split_key.clone()], Duration::from_secs(30)),
    )
    .unwrap();
    cluster.wait_region_replicated(&i_to_key(100), 3);

    let encoded_left_key = encode_bytes(&i_to_key(0));
    let left_region = pd_client.get_region(&encoded_left_key).unwrap();
    let right_region = pd_client.get_region(&encoded_split_key).unwrap();

    let target_node_id = nodes[2];
    let mut right_stats = ShardStats::default();
    must_wait(
        || {
            right_stats = cluster
                .get_kvengine(target_node_id)
                .get_shard_stat_opt(right_region.id)
                .unwrap();
            right_stats.flushed
        },
        10,
        || "wait for initial flushed timeout".to_string(),
    );
    assert_eq!(right_stats.encryption, encryption_mode.is_enabled());

    // Perform unsafe recover.
    {
        let mut stopped_node = None;
        cluster.create_region_panic_mark(target_node_id, right_region.id);
        cluster.restart_node(target_node_id, Duration::from_secs(0), false, |_, _| {});
        thread::sleep(Duration::from_secs(1));

        request_unsafe_recover(&cluster, target_node_id, right_region.id);
        // Stop one non-target node so quorum is lost while the target is down,
        // preventing a competing leader from being elected with a stale log.
        let current_leader_node_id = block_on(pd_client.get_region_leader_by_id(right_region.id))
            .ok()
            .flatten()
            .map(|(_region, leader)| {
                *nodes
                    .iter()
                    .find(|node_id| cluster.get_store_id(**node_id) == leader.store_id)
                    .unwrap()
            });
        let node_to_stop = match current_leader_node_id {
            Some(leader_node_id) if leader_node_id != target_node_id => Some(leader_node_id),
            _ => nodes
                .iter()
                .copied()
                .find(|node_id| *node_id != target_node_id),
        };
        if let Some(node_id) = node_to_stop {
            cluster.stop_node(node_id);
            stopped_node = Some(node_id);
        }
        cluster.remove_region_panic_mark(target_node_id, right_region.id);
        cluster.restart_node(target_node_id, Duration::from_secs(0), false, |_, _| {});

        let target_store_id = cluster.get_store_id(target_node_id);
        must_wait(
            || {
                let Some((_region, leader)) =
                    block_on(pd_client.get_region_leader_by_id(right_region.id))
                        .ok()
                        .flatten()
                else {
                    return false;
                };
                leader.store_id == target_store_id
            },
            60,
            || format!("wait for leader on store {}", target_store_id),
        );
        if let Some(node_id) = stopped_node {
            cluster.restart_node(node_id, Duration::from_secs(0), false, |_, _| {});
            cluster.wait_region_replicated(&i_to_key(100), 3);
        }

        right_stats = cluster
            .get_kvengine(target_node_id)
            .get_shard_stat_opt(right_region.id)
            .unwrap();
        assert_eq!(right_stats.encryption, encryption_mode.is_enabled());
        pd_client.must_merge(right_region.id, left_region.id);
    }

    cluster.stop();
}

/// The ordinary lack of a W Shard must never authorize the Full-only unsafe
/// clear path, whether selection is by peer or by keyspace on another Full.
#[rstest]
#[case(false)]
#[case(true)]
fn test_unsafe_recover_rejects_witness_without_modifying_state(#[case] fixed_stores: bool) {
    use hyper::StatusCode;
    use rfstore::store::{
        StoreCapability, load_last_raft_state, load_raft_truncated_state, load_witness_apply_state,
    };
    use security::SecurityConfig;
    use test_cloud_server::{ServerClusterBuilder, try_wait};
    use test_pd_client::PdWrapper;
    use tikv_util::{
        config::ReadableDuration,
        store::{new_peer, new_witness_peer},
    };

    let nodes = alloc_node_id_vec(3);
    let log_node = nodes[2];
    let pd = PdWrapper::new_test(0, &SecurityConfig::default(), None);
    let client = pd.test_client().unwrap();
    client.disable_default_operator();
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |node, cfg| {
        cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(600);
        cfg.raft_store.split_region_check_tick_interval = ReadableDuration::secs(600);
        if fixed_stores {
            cfg.raft_store.store_capability = if node == log_node {
                StoreCapability::LogOnly
            } else {
                StoreCapability::Full
            };
        }
    })
    .pd(pd)
    .build_ext();

    // Establish the keyspace before adding W; witness topology changes are
    // deliberately unsupported by this prototype.
    let keyspace_id = 42;
    let mut data = cluster.new_client();
    data.split_keyspaces([keyspace_id]);
    let i_to_key = generate_keyspace_key(keyspace_id);
    let region = client.get_region(&encode_bytes(&i_to_key(0))).unwrap();
    let region_id = region.get_id();
    client.must_add_peer(
        region_id,
        new_peer(cluster.get_store_id(nodes[1]), client.alloc_id().unwrap()),
    );
    let witness = new_witness_peer(cluster.get_store_id(log_node), client.alloc_id().unwrap());
    client.must_add_peer(region_id, witness.clone());
    data.put_kv(0..4, &i_to_key, crate::i_to_val);
    data.verify_data_with_ref_store();
    let raft = cluster.get_rfengine(log_node);
    let (_, leader) = block_on(client.get_region_leader_by_id(region_id))
        .unwrap()
        .unwrap();
    let leader_node = cluster.get_server_node_id(leader.get_store_id()).unwrap();
    let committed = load_last_raft_state(&cluster.get_rfengine(leader_node), leader.get_id())
        .unwrap()
        .get_commit();
    assert!(try_wait(
        || load_witness_apply_state(&raft, witness.get_id())
            .unwrap()
            .is_some_and(|state| state.get_applied_index() >= committed),
        10
    ));
    assert!(
        cluster
            .get_kvengine(log_node)
            .get_shard(region_id)
            .is_none()
    );
    let truncated = load_raft_truncated_state(&raft, witness.get_id())
        .map(|state| (state.get_index(), state.get_term()));
    let cursor = load_witness_apply_state(&raft, witness.get_id()).unwrap();

    {
        let dfs = cluster.get_dfs().unwrap();
        let _enter = dfs.get_runtime().enter();
        let cluster_id = client.get_cluster_id().unwrap();
        for (node, selector) in [
            (log_node, format!("region_id={region_id}")),
            (log_node, format!("keyspace_id={keyspace_id}")),
            (nodes[1], format!("keyspace_id={keyspace_id}")),
        ] {
            let url = format!(
                "http://{}/unsafe_recover/clear?cluster_id={cluster_id}&{selector}",
                cluster.status_addr(node)
            );
            let req = Request::post(url).body(Body::empty()).unwrap();
            let response = block_on(hyper::Client::new().request(req)).unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let body = block_on(hyper::body::to_bytes(response.into_body())).unwrap();
            assert!(String::from_utf8_lossy(&body).contains("containing LogOnly peers"));
        }
    }
    assert_eq!(
        load_raft_truncated_state(&raft, witness.get_id())
            .map(|state| (state.get_index(), state.get_term())),
        truncated
    );
    // Regular replication may advance the cursor during the HTTP requests.
    // Rejecting unsafe recovery must not reset it or move the truncation floor.
    let current = load_witness_apply_state(&raft, witness.get_id())
        .unwrap()
        .unwrap();
    assert!(current.get_applied_index() >= cursor.unwrap().get_applied_index());

    // Reopening W must see the original checkpoint/log boundary and still
    // support the acknowledged data on the Full voters.
    cluster.restart_node(log_node, Duration::ZERO, true, |_, _| {});
    assert!(
        cluster
            .get_kvengine(log_node)
            .get_shard(region_id)
            .is_none()
    );
    data.put_kv(4..8, &i_to_key, crate::i_to_val);
    data.verify_data_with_ref_store();
    let (_, leader) = block_on(client.get_region_leader_by_id(region_id))
        .unwrap()
        .unwrap();
    let leader_node = cluster.get_server_node_id(leader.get_store_id()).unwrap();
    let committed = load_last_raft_state(&cluster.get_rfengine(leader_node), leader.get_id())
        .unwrap()
        .get_commit();
    let raft = cluster.get_rfengine(log_node);
    assert!(try_wait(
        || load_witness_apply_state(&raft, witness.get_id())
            .unwrap()
            .is_some_and(|state| state.get_applied_index() >= committed),
        10
    ));
    cluster.stop();
}

fn request_unsafe_recover(cluster: &ServerCluster, node_id: u16, region_id: u64) {
    let _enter = cluster.get_dfs().unwrap().get_runtime().enter();
    let cluster_id = cluster.get_pd_client().get_cluster_id().unwrap();
    let status_addr = cluster.status_addr(node_id);
    let addr = format!(
        "http://{status_addr}/unsafe_recover/clear?cluster_id={cluster_id}&region_id={region_id}"
    );
    let uri = Uri::from_str(&addr).unwrap();

    let req = Request::post(uri).body(Body::empty()).unwrap();
    let client = hyper::Client::new();
    let resp = block_on(client.request(req)).unwrap();
    assert!(resp.status().is_success());
    let resp = block_on(hyper::body::to_bytes(resp.into_body())).unwrap();
    let resp = String::from_utf8_lossy(&resp);
    info!("request_unsafe_recover"; "req" => &addr, "resp" => resp.as_ref());
}
