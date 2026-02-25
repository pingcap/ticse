// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{Mutex, mpsc},
    time::Duration,
};

use test_cloud_server::{ServerCluster, must_wait};
use tikv::config::TikvConfig;
use tikv_util::config::ReadableSize;

use crate::cases::i_to_key;

// Test the case that cache is compacted when one node down to check
// if it goes well after the node is back online which triggers async fetch.
// This test mirrors the failpoints/test_node_async_fetch test.
#[test]
fn test_node_async_fetch() {
    test_util::init_log_for_test();

    let nodes = crate::cases::alloc_node_id_vec(3);
    let stopped_node_id = nodes[0];

    let mut cluster = ServerCluster::new(nodes.clone(), |_, conf: &mut TikvConfig| {
        conf.raft_store.raft_log_gc_count_limit = Some(100000);
        conf.raft_store.raft_log_gc_threshold = 200;
        conf.raft_store.raft_log_gc_size_limit = Some(ReadableSize::mb(20));
        conf.rfengine.target_file_size = ReadableSize::kb(1);
        conf.rfengine.rlog_soft_memory_limit = ReadableSize::kb(4);
    });
    cluster.wait_region_replicated(&[], nodes.len());
    cluster.get_pd_client().disable_default_operator();
    let node_store_ids: Vec<(u16, u64)> = nodes
        .iter()
        .map(|&node_id| (node_id, cluster.get_store_id(node_id)))
        .collect();

    let mut client = cluster.new_client();

    // Initial data
    client.put_kv(1..2, i_to_key, |i| format!("v{i}").into_bytes());

    // Stop one node to cause log lag
    cluster.stop_node(stopped_node_id);

    // Generate more entries while node is down.
    let large_value = vec![b'x'; 1024];
    client.put_kv(2..1000, i_to_key, |_| large_value.clone());

    // Ensure raft logs are already offloaded on the leader before restarting the
    // lagging peer, so the catch-up path can trigger async fetch.
    let region = client.get_region_by_key(&[]);
    let leader_store_id = region.get_leader().get_store_id();
    let leader_node_id = node_store_ids
        .iter()
        .find_map(|&(node_id, store_id)| (store_id == leader_store_id).then_some(node_id))
        .unwrap();
    let leader_peer_id = client.get_peer_id(&[], leader_store_id);
    must_wait(
        || {
            cluster
                .get_rfengine(leader_node_id)
                .get_peer_stats(leader_peer_id)
                .num_logs_offloaded
                > 0
        },
        30,
        || {
            format!(
                "wait for leader offload timeout, leader_node_id={}, leader_peer_id={}",
                leader_node_id, leader_peer_id
            )
        },
    );

    // Set up callback to detect async fetch completion
    let (sender, receiver) = mpsc::channel();
    let sender = Mutex::new(sender);
    fail::cfg_callback("on_async_fetch_return", move || {
        let sender = sender.lock().unwrap();
        let _ = sender.send(true);
    })
    .unwrap();

    // Restart the stopped node.
    cluster.start_node(stopped_node_id, |_, _| {});

    // Wait for async fetch to complete
    assert!(receiver.recv_timeout(Duration::from_secs(10)).unwrap());

    fail::remove("on_async_fetch_return");

    client.verify_data_with_ref_store();
    cluster.stop();
}

#[test]
fn test_persist_delay_block_log_compaction() {
    let mut cluster = new_node_cluster(0, 3);

    cluster.cfg.raft_store.cmd_batch_concurrent_ready_max_count = 0;
    cluster.cfg.raft_store.store_io_pool_size = 1;
    cluster.cfg.raft_store.max_apply_unpersisted_log_limit = 10000;

    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(100000);
    cluster.cfg.raft_store.raft_log_gc_threshold = 50;
    cluster.cfg.raft_store.raft_log_gc_size_limit = Some(ReadableSize::mb(20));
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.raft_log_reserve_max_ticks = 2;
    cluster.cfg.raft_store.raft_entry_cache_life_time = ReadableDuration::millis(100);

    cluster.pd_client.disable_default_operator();

    let r1 = cluster.run_conf_change();
    cluster.pd_client.must_add_peer(r1, new_peer(2, 2));
    cluster.pd_client.must_add_peer(r1, new_peer(3, 3));

    cluster.must_put(b"k1", b"v1");

    let region = cluster.pd_client.get_region(b"k1").unwrap();
    let peer_1 = find_peer(&region, 1).cloned().unwrap();
    cluster.must_transfer_leader(region.get_id(), peer_1.clone());

    let raft_before_save_on_store_1_fp = "rfstore_before_save_on_store_1";

    for i in 0..100 {
        let k = format!("k{}", i).into_bytes();
        let v = "v1".as_bytes().to_owned();
        cluster.must_put(&k, &v);
    }
    // Wait log gc.
    sleep(Duration::from_millis(200));

    // Wait for the truncate state to be prepared.
    test_util::eventually(Duration::from_millis(200), Duration::from_secs(2), || {
        let mut initialized = 0;
        for id in cluster.engines.keys() {
            let peer = find_peer(&region, *id).unwrap();
            if cluster
                .truncated_state(peer.get_id(), peer.store_id)
                .is_some()
            {
                initialized += 1;
            }
        }
        initialized == cluster.engines.len()
    });

    let mut before_states: HashMap<u64, RaftTruncatedState> = HashMap::default();
    for (&id, engines) in &cluster.engines {
        must_get_equal(&engines.kv, region.id, b"k1", b"v1");
        let peer = find_peer(&region, id).unwrap();
        let state = cluster
            .truncated_state(peer.get_id(), peer.store_id)
            .unwrap();
        // Should trigger compact.
        assert!(state.get_index() > RAFT_INIT_LOG_INDEX);
        before_states.insert(id, state);
    }

    // Skip persisting to simulate raft log persist lag but not block node restart.
    fail::cfg(raft_before_save_on_store_1_fp, "pause").unwrap();

    for i in 0..100 {
        let k = format!("k{}", i).into_bytes();
        let v = "v2".as_bytes().to_owned();
        cluster.must_put(&k, &v);
    }
    for i in 0..100 {
        let k = format!("k{}", i).into_bytes();
        must_get_equal(&cluster.engines[&1].kv, region.id, &k, "v2".as_bytes());
    }

    // Wait log gc.
    sleep(Duration::from_millis(100));
    // Log perisist is block, should not trigger log gc for peer 1, but the others
    // should keep going.
    let mut others_truncated_index = 0_u64;
    let mut paused_truncated_index = 0_u64;
    for id in cluster.engines.keys() {
        let peer = find_peer(&region, *id).unwrap();
        let after_state = cluster
            .truncated_state(peer.get_id(), peer.store_id)
            .unwrap();
        let before_state = &before_states[id];
        if *id == 1 {
            assert!(after_state.get_index() >= before_state.get_index() + 10);
            paused_truncated_index = after_state.get_index();
        } else {
            assert!(after_state.get_index() >= before_state.get_index() + 100);
            others_truncated_index = after_state.get_index();
        }
    }
    assert!(others_truncated_index >= paused_truncated_index + 50);

    fail::remove(raft_before_save_on_store_1_fp);

    // Wait log persist and trigger gc.
    sleep(Duration::from_millis(200));

    // Log perisist is block, should not trigger log gc.
    for id in cluster.engines.keys() {
        let peer = find_peer(&region, *id).unwrap();
        let after_state = cluster
            .truncated_state(peer.get_id(), peer.store_id)
            .unwrap();
        let before_state = &before_states[id];
        assert!(after_state.get_index() > before_state.get_index() + 100);
    }
}

#[test]
fn test_rfstore_async_io_apply_without_leader_persist() {
    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.cmd_batch_concurrent_ready_max_count = 0;
    cluster.cfg.raft_store.store_io_pool_size = 1;
    cluster.cfg.raft_store.max_apply_unpersisted_log_limit = 10000;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    let region = pd_client.get_region(b"k1").unwrap();
    let peer_1 = find_peer(&region, 1).cloned().unwrap();

    cluster.must_transfer_leader(region.get_id(), peer_1);
    cluster.must_put(b"k1", b"v1");

    let raft_before_save_on_store_1_fp = "rfstore_before_save_on_store_1";
    // Skip persisting to simulate raft log persist lag but not block node restart.
    fail::cfg(raft_before_save_on_store_1_fp, "return").unwrap();

    for i in 2..10 {
        let _ = cluster
            .async_put(format!("k{}", i).as_bytes(), b"v1")
            .unwrap();
    }

    // All node can apply these entries.
    for i in 1..=3 {
        must_get_equal(&cluster.get_engine(i), region.id, b"k9", b"v1");
    }

    cluster.stop_node(1);
    fail::remove(raft_before_save_on_store_1_fp);

    // Node 1 can recover successfully.
    cluster.run_node(1).unwrap();

    cluster.must_put(b"k1", b"v2");
    std::thread::sleep(std::time::Duration::from_millis(100));
    for i in 1..=3 {
        must_get_equal(&cluster.get_engine(i), region.id, b"k1", b"v2");
    }
}
