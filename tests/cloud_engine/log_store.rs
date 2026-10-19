// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{path::PathBuf, sync::Arc, time::Duration};

use futures::executor::block_on;
use kvproto::metapb::{Peer, PeerRole};
use pd_client::PdClient;
use rfstore::store::{STORE_CAPABILITY_LABEL, StoreCapability};
use security::{RestfulClient, SecurityConfig, SecurityManager};
use serde_json::json;
use test_cloud_server::{
    ServerCluster, ServerClusterBuilder, alloc_node_id_vec,
    tidb::{PdServerMode, PdServers},
    try_wait,
};
use test_pd_client::PdWrapper;
use tikv_util::{
    config::ReadableDuration,
    store::{new_peer, new_witness_peer},
};

fn assert_log_store_has_no_data(cluster: &ServerCluster, node: u16, region_id: u64) {
    assert!(cluster.get_kvengine(node).get_shard(region_id).is_none());
    StoreCapability::LogOnly
        .validate_engine(&cluster.get_rfengine(node))
        .unwrap();
    assert!(
        StoreCapability::Full
            .validate_engine(&cluster.get_rfengine(node))
            .is_err()
    );
    assert!(
        StoreCapability::Legacy
            .validate_engine(&cluster.get_rfengine(node))
            .is_err()
    );
}

#[test]
fn test_log_store_fixed_capability_survives_restart() {
    let nodes = alloc_node_id_vec(4);
    let log_node = nodes[2];
    let spare_log_node = nodes[3];
    let pd = PdWrapper::new_test(0, &SecurityConfig::default(), None);
    let client = pd.test_client().unwrap();
    client.disable_default_operator();
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |node, cfg| {
        cfg.raft_store.store_capability = if node == log_node || node == spare_log_node {
            StoreCapability::LogOnly
        } else {
            StoreCapability::Full
        };
    })
    .pd(pd)
    .build_ext();
    let region = client.get_region(b"").unwrap();
    let region_id = region.get_id();
    client.must_add_peer(
        region_id,
        new_peer(cluster.get_store_id(nodes[1]), client.alloc_id().unwrap()),
    );
    let witness = new_witness_peer(cluster.get_store_id(log_node), client.alloc_id().unwrap());
    client.must_add_peer(region_id, witness.clone());
    assert_log_store_has_no_data(&cluster, log_node, region_id);
    let meta = client.get_store(cluster.get_store_id(log_node)).unwrap();
    assert!(meta.get_labels().iter().any(
        |label| label.get_key() == STORE_CAPABILITY_LABEL && label.get_value() == "log-only-v1"
    ));

    // An old PD/manual capability switch must be rejected before commit.
    let region = client.get_region(b"").unwrap();
    let (_, leader) = block_on(client.get_region_leader_by_id(region_id))
        .unwrap()
        .unwrap();
    let mut full = witness;
    full.set_is_witness(false);
    let admin =
        test_raftstore::new_change_peer_request(raft::eraftpb::ConfChangeType::AddNode, full);
    let mut cmd = test_raftstore::new_admin_request(region_id, region.get_region_epoch(), admin);
    cmd.mut_header().set_peer(leader);
    let response = cluster.send_raft_command(cmd).unwrap();
    assert!(response.get_header().has_error(), "{:?}", response);
    assert_log_store_has_no_data(&cluster, log_node, region_id);

    // Reject a brand-new Full on remote Log hardware before committing it to
    // membership. Retry the first asynchronous capability lookup, then require
    // the actual capability rejection rather than accepting a pending lookup.
    let incompatible = new_peer(
        cluster.get_store_id(spare_log_node),
        client.alloc_id().unwrap(),
    );
    assert!(try_wait(
        || {
            let region = client.get_region(&super::i_to_key(0)).unwrap();
            let (_, leader) = block_on(client.get_region_leader_by_id(region_id))
                .unwrap()
                .unwrap();
            let admin = test_raftstore::new_change_peer_request(
                raft::eraftpb::ConfChangeType::AddLearnerNode,
                {
                    let mut p = incompatible.clone();
                    p.set_role(PeerRole::Learner);
                    p
                },
            );
            let mut cmd =
                test_raftstore::new_admin_request(region_id, region.get_region_epoch(), admin);
            cmd.mut_header().set_peer(leader);
            let response = cluster.send_raft_command(cmd).unwrap();
            assert!(response.get_header().has_error(), "{:?}", response);
            response
                .get_header()
                .get_error()
                .get_message()
                .contains("LogOnly rejects Full")
        },
        10
    ));
    let region = client.get_region(&super::i_to_key(0)).unwrap();
    assert!(
        region
            .get_peers()
            .iter()
            .all(|p| p.get_store_id() != incompatible.get_store_id())
    );
    assert_log_store_has_no_data(&cluster, spare_log_node, region_id);

    // Reopening rfengine must retain the admission mode and LogOnly recovery.
    cluster.restart_node(log_node, Duration::ZERO, true, |_, _| {});
    assert_log_store_has_no_data(&cluster, log_node, region_id);
    let mut data = cluster.new_client();
    data.put_kv(0..8, super::i_to_key, super::i_to_val);
    data.verify_data_with_ref_store();
    assert_log_store_has_no_data(&cluster, log_node, region_id);
    cluster.stop();
}

struct TestPd(PdServers);
impl Drop for TestPd {
    fn drop(&mut self) {
        self.0.stop_all();
    }
}

fn wait_2f1w(cluster: &ServerCluster, excluded: Option<u64>) -> kvproto::metapb::Region {
    let pd = cluster.get_pure_pd_client();
    assert!(
        try_wait(
            || {
                let region = pd.get_region(&super::i_to_key(0)).unwrap();
                region.get_peers().len() == 3
                    && region.get_peers().iter().all(|p| {
                        p.get_role() == PeerRole::Voter && Some(p.get_store_id()) != excluded
                    })
                    && region
                        .get_peers()
                        .iter()
                        .filter(|p| p.get_is_witness())
                        .count()
                        == 1
                    && region.get_peers().iter().all(|p| {
                        let store = pd.get_store(p.get_store_id()).unwrap();
                        store.get_labels().iter().any(|label| {
                            label.get_key() == STORE_CAPABILITY_LABEL
                                && label.get_value()
                                    == if p.get_is_witness() {
                                        "log-only-v1"
                                    } else {
                                        "full-v1"
                                    }
                        })
                    })
            },
            60
        ),
        "PD did not converge to compatible 2F1W: {:?}",
        pd.get_region(&super::i_to_key(0))
    );
    pd.get_region(&super::i_to_key(0)).unwrap()
}

/// Runs both PRs together: real PD master operators drive real TiKV snapshots,
/// replication and member replacement. No mock scheduler decides peer roles.
#[test]
#[ignore = "set CSE_LOG_STORE_PD_BINARY to PD master with Log Store support"]
fn test_log_store_real_pd_repairs_full_and_witness_failures() {
    let binary = PathBuf::from(
        std::env::var_os("CSE_LOG_STORE_PD_BINARY")
            .expect("CSE_LOG_STORE_PD_BINARY must point to the matching PD binary"),
    );
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _enter = runtime.enter();
    let pd_dir = tempfile::tempdir().unwrap();
    let security = Arc::new(SecurityManager::default());
    let pd = TestPd(PdServers::new(
        PdServerMode::Normal,
        binary,
        pd_dir.path().to_path_buf(),
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port(),
        0,
        pd_client::pd_control::PdScheduleConfig {
            max_store_down_time: "5s".to_owned(),
            max_merge_region_size: 0,
            ..Default::default()
        },
        security.clone(),
    ));
    pd.0.start(1);
    runtime.block_on(pd.0.must_healthy(Duration::from_secs(30)));
    let ctl = pd.0.get_pd_control();
    let http = RestfulClient::new("log-store-e2e", pd.0.endpoints(), security).unwrap();
    runtime.block_on(async {
        ctl.set_config(&[
            ("enable-witness", "\"true\""),
            ("enable-placement-rules", "\"true\""),
        ])
        .await
        .unwrap();
    });

    // Three Full and two Log Stores provide one replacement of each type.
    let nodes = alloc_node_id_vec(5);
    let log_nodes = [nodes[3], nodes[4]];
    let wrapper = PdWrapper::new_real(
        pd.0.endpoints(),
        &SecurityConfig::default(),
        ReadableDuration::secs(1),
    );
    let mut cluster = ServerClusterBuilder::new(nodes, |node, cfg| {
        let is_log = log_nodes.contains(&node);
        cfg.raft_store.store_capability = if is_log {
            StoreCapability::LogOnly
        } else {
            StoreCapability::Full
        };
        cfg.server.labels.insert(
            "store-class".to_owned(),
            if is_log { "log" } else { "full" }.to_owned(),
        );
        // Keep the short failure threshold from being raised by hibernation.
        cfg.raft_store.hibernate_regions = false;
        cfg.raft_store.max_peer_down_duration = ReadableDuration::secs(1);
        cfg.raft_store.split_region_check_tick_interval = ReadableDuration::secs(600);
    })
    .pd(wrapper)
    .build_ext();
    runtime.block_on(async {
        let rules = json!([
            {"group_id":"cse-log-store", "id":"full", "role":"voter", "count":2, "is_witness":false,
             "label_constraints":[{"key":"store-class", "op":"in", "values":["full"]}, {"key":"cse-store-capability", "op":"in", "values":["full-v1"]}]},
            {"group_id":"cse-log-store", "id":"log", "role":"voter", "count":1, "is_witness":true,
             "label_constraints":[{"key":"store-class", "op":"in", "values":["log"]}, {"key":"cse-store-capability", "op":"in", "values":["log-only-v1"]}]}
        ]);
        let groups = json!([{ "group_id":"cse-log-store", "group_index":100, "group_override":true, "rules": rules }]);
        let _: serde_json::Value = http.post("pd/api/v1/config/placement-rule?partial", &groups).await.unwrap();
    });
    let region = wait_2f1w(&cluster, None);
    let region_id = region.get_id();
    for node in log_nodes {
        assert_log_store_has_no_data(&cluster, node, region_id);
    }
    let mut client = cluster.new_client();
    client.put_kv(0..16, super::i_to_key, super::i_to_val);
    client.verify_data_with_ref_store();

    // A failed Full is replaced with a new Full, leaving W on its Log Store.
    let peer: Peer = region
        .get_peers()
        .iter()
        .find(|p| !p.get_is_witness())
        .unwrap()
        .clone();
    let failed_node = cluster.get_server_node_id(peer.get_store_id()).unwrap();
    cluster.stop_node(failed_node);
    let repaired = wait_2f1w(&cluster, Some(peer.get_store_id()));
    client.put_kv(16..24, super::i_to_key, super::i_to_val);
    client.verify_data_with_ref_store();
    for node in log_nodes {
        assert_log_store_has_no_data(&cluster, node, region_id);
    }

    // A failed W is replaced on the other Log Store, never by converting F.
    let witness = repaired
        .get_peers()
        .iter()
        .find(|p| p.get_is_witness())
        .unwrap();
    let witness_store = witness.get_store_id();
    let old_witness_node = cluster.get_server_node_id(witness_store).unwrap();
    cluster.stop_node(old_witness_node);
    let repaired = wait_2f1w(&cluster, Some(witness_store));
    let new_witness = repaired
        .get_peers()
        .iter()
        .find(|p| p.get_is_witness())
        .unwrap();
    let new_node = cluster
        .get_server_node_id(new_witness.get_store_id())
        .unwrap();
    assert_log_store_has_no_data(&cluster, new_node, region_id);
    cluster.restart_node(new_node, Duration::ZERO, true, |_, _| {});
    assert_log_store_has_no_data(&cluster, new_node, region_id);
    client.put_kv(24..32, super::i_to_key, super::i_to_val);
    client.verify_data_with_ref_store();
    cluster.stop();
}
