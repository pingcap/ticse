// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::time::Duration;

use test_cloud_server::ServerCluster;
use tikv_util::time::Instant;

use crate::{alloc_node_id_vec, i_to_key};

#[test]
fn test_independent_memtable_switch_preserves_versions_across_forced_restart() {
    test_util::init_log_for_test();
    let nodes = alloc_node_id_vec(1);
    let node = nodes[0];
    let mut cluster = ServerCluster::new(nodes, |_, cfg| {
        cfg.raft_store.io_worker_keyspace_fairness = true;
        cfg.raft_store.io_worker_independent_memtable_switch = true;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let key = i_to_key(7);
    let before = client.put_kv([7], i_to_key, |_| b"before".to_vec());
    let region_id = client.get_region_id(&key);
    let peer_id = client
        .new_rpc_ctx(region_id, &key)
        .unwrap()
        .get_peer()
        .get_id();
    let last = cluster.get_rfengine(node).get_peer_stats(peer_id).last_idx;

    // Put the switch between two committed MVCC versions on the same peer.
    cluster.flush_memtable(region_id).unwrap();
    let after = client.put_kv([7], i_to_key, |_| b"after".to_vec());
    let engine = cluster.get_rfengine(node);
    let switch = (last + 1..=engine.get_peer_stats(peer_id).last_idx)
        .find(|&i| {
            engine
                .get_raft_entry(peer_id, i)
                .is_some_and(|e| matches!(e.context.as_ref(), [0x40] | [0x50]))
        })
        .expect("ordinary switch was not independently persisted");
    let switch_entry = engine.get_raft_entry(peer_id, switch).unwrap();
    drop(engine);
    drop(client);

    // Force-stop the server and reopen its WAL with new switch permission off.
    cluster.restart_node(node, Duration::ZERO, true, |_, cfg| {
        cfg.raft_store.io_worker_independent_memtable_switch = false;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    assert_eq!(
        cluster.get_rfengine(node).get_raft_entry(peer_id, switch),
        Some(switch_entry)
    );
    for (ts, expected) in [(before, b"before".as_slice()), (after, b"after".as_slice())] {
        assert_eq!(
            client
                .must_get_key_version(&key, ts.into_inner(), Instant::now())
                .0,
            expected
        );
    }
}
