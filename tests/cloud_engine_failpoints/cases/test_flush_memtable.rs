// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::time::Duration;

use pd_client::PdClient;
use test_cloud_server::ServerCluster;
use tikv_util::store::new_peer;

use crate::cases::{FailpointGuard, alloc_node_id_vec, i_to_key, i_to_val};

#[test]
fn test_flush_waits_for_lagging_replica_with_empty_memtable() {
    let nodes = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(vec![nodes[0]], |_, _| {});
    let pd = cluster.get_pd_client();
    pd.disable_default_operator();
    for &node in &nodes[1..] {
        cluster.start_node(node, |_, _| {});
    }
    let mut client = cluster.new_client();
    let region_id = client.get_region_id(&i_to_key(0));
    // Allocate after starting the stores so the generated peer ID cannot reuse
    // the fixed ID required by the follower-specific failpoint.
    let peers = [(nodes[1], pd.alloc_id().unwrap()), (nodes[2], 1003)];
    for (index, (node, peer_id)) in peers.iter().copied().enumerate() {
        pd.must_add_peer(region_id, new_peer(cluster.get_store_id(node), peer_id));
        cluster.wait_region_replicated(&[], index + 2);
    }

    // Flush initial data before holding one follower behind subsequent writes.
    client.put_kv(0..10, i_to_key, i_to_val);
    cluster
        .flush_memtable_and_wait(region_id, Duration::from_secs(10))
        .unwrap();
    let follower = cluster.get_kvengine(nodes[2]);
    let pause = FailpointGuard::new().cfg("on_handle_apply_1003", "pause");
    client.put_kv(10..20, i_to_key, i_to_val);

    // The quorum can flush while the paused follower still has an empty memtable.
    // The replica sequence barrier must reject that otherwise-ready state.
    let error = cluster
        .flush_memtable_and_wait(region_id, Duration::from_secs(5))
        .unwrap_err();
    assert!(error.to_string().contains("peer 1003"), "{}", error);
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)));
    let sequence = follower.get_shard(region_id).unwrap().get_write_sequence();
    assert!(follower.get_shard_stat(region_id).mem_table_is_empty());

    // Once the follower catches up, the same barrier must succeed.
    drop(pause);
    cluster
        .flush_memtable_and_wait(region_id, Duration::from_secs(10))
        .unwrap();
    assert!(follower.get_shard(region_id).unwrap().get_write_sequence() > sequence);
    client.verify_data_with_ref_store();
}
