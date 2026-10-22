// Copyright 2026 PingCAP, Inc.

use futures::executor::block_on;
use pd_client::PdClient;
use test_cloud_server::{ServerCluster, try_wait};
use tikv_util::store::find_peer;

use crate::{alloc_node_id_vec, i_to_key, i_to_val};

/// Stores replicate Raft logs to each other whether or not they use dedicated
/// gRPC threads for Raft messages, so `server.raft-grpc-concurrency` can be
/// rolled out one store at a time.
#[test]
fn test_replicate_with_mixed_raft_grpc_concurrency() {
    check_replication_with_mixed_raft_grpc_concurrency(RpcFairness::Disabled);
}

#[test]
fn test_replicate_with_mixed_raft_grpc_concurrency_and_rpc_fairness() {
    check_replication_with_mixed_raft_grpc_concurrency(RpcFairness::Independent);
}

#[test]
fn test_replicate_with_mixed_raft_grpc_concurrency_and_shared_read_pool() {
    check_replication_with_mixed_raft_grpc_concurrency(RpcFairness::ReadPool);
}

enum RpcFairness {
    Disabled,
    Independent,
    ReadPool,
}

fn check_replication_with_mixed_raft_grpc_concurrency(rpc_fairness: RpcFairness) {
    const KEYS_PER_LEADER: usize = 50;

    let node_ids = alloc_node_id_vec(3);
    // The first store keeps Raft messages on the shared gRPC threads, and the
    // other two use one and two dedicated threads.
    let raft_grpc_concurrency = |node_id| node_ids.iter().position(|&id| id == node_id).unwrap();
    let fairness_enabled = !matches!(rpc_fairness, RpcFairness::Disabled);
    let reuse_read_pool = matches!(rpc_fairness, RpcFairness::ReadPool);
    let mut cluster = ServerCluster::new(node_ids.clone(), |node_id, conf| {
        conf.server.raft_grpc_concurrency = raft_grpc_concurrency(node_id);
        conf.server.grpc_concurrency = if reuse_read_pool { 4 } else { 2 };
        conf.server.grpc_request_use_fairness_pool = fairness_enabled;
        conf.server.grpc_response_use_fairness_pool = fairness_enabled;
        conf.server.grpc_fairness_pool_size = 2;
        conf.server.grpc_fairness_use_read_pool = reuse_read_pool;
        if reuse_read_pool {
            conf.readpool.unified.min_thread_count = 2;
            conf.readpool.unified.max_thread_count = 2;
            conf.readpool.unified.auto_adjust_pool_size = false;
            conf.readpool.unified.use_tokio = false;
            conf.readpool.unified.keyspace_fairness.enabled = true;
            conf.storage.use_separated_scheduler_pool = true;
        }
    });
    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();
    cluster.wait_region_replicated(&[], 3);
    pd_client.disable_default_operator();

    let region_id = client.get_region_id(&i_to_key(0));
    let region = block_on(pd_client.get_region_by_id(region_id))
        .unwrap()
        .unwrap();
    // Write through a leader on every store, so that each store sends Raft
    // logs to and receives them from stores with different settings.
    for (i, &node_id) in node_ids.iter().enumerate() {
        let store_id = cluster.get_store_id(node_id);
        let peer = find_peer(&region, store_id).unwrap().clone();
        cluster.transfer_leader(region_id, peer);
        let start = i * KEYS_PER_LEADER;
        client.put_kv(start..start + KEYS_PER_LEADER, i_to_key, i_to_val);
        // Exercise large Raft payloads alongside the ordinary KV fairness path.
        let large_key = 1000 + i;
        client.put_kv(large_key..large_key + 1, i_to_key, |_| {
            vec![b'x'; 2 * 1024 * 1024]
        });
    }

    client.verify_data_with_ref_store();
    assert!(try_wait(
        || cluster.get_data_stats().check_data().is_ok(),
        10
    ));
    cluster.stop();
}
