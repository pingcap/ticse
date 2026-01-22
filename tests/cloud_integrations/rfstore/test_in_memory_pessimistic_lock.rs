// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, thread, time::Duration};

use futures::executor::block_on;
use pd_client::PdClient;
use test_raftstore::configure_for_merge;
use test_rfstore::{new_node_cluster, CloneFilterFactory, RegionPacketFilter};
use tikv_util::config::{ReadableDuration, ReadableSize};
use txn_types::Key;

#[test]
fn test_merge_pessimistic_locks_when_gap_is_too_large() {
    test_util::init_log_for_test();
    let mut cluster = new_node_cluster(0, 2);
    configure_for_merge(&mut cluster.cfg);
    cluster.cfg.pessimistic_txn.pipelined = true;
    cluster.cfg.pessimistic_txn.in_memory = true;
    // Set raft_entry_max_size to 64 KiB. We will try to make the gap larger than
    // the limit later.
    cluster.cfg.raft_store.raft_entry_max_size = ReadableSize::kb(64);

    // Adjust these raft tick & lease related configs to default to avoid unexpected
    // leader transferring during the test while not making the test execution
    // too long.
    cluster.cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(200);
    cluster.cfg.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(500);
    cluster.cfg.raft_store.raft_election_timeout_ticks = 4;
    cluster.cfg.raft_store.peer_stale_state_check_interval = ReadableDuration::secs(2);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    let mut stores = cluster.engines.keys().cloned().collect::<Vec<_>>();
    stores.sort();

    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k3", b"v3");

    let region = cluster.get_region(b"k1");
    cluster.must_split(&region, Key::from_raw(b"k2").as_encoded());
    let left = cluster.get_region(b"k1");
    let right = cluster.get_region(b"k3");

    assert_ne!(left.id, right.id);

    cluster.must_transfer_leader(
        left.id,
        left.peers
            .iter()
            .find(|p| p.store_id == stores[0])
            .cloned()
            .unwrap(),
    );
    cluster.must_transfer_leader(
        right.id,
        right
            .peers
            .iter()
            .find(|p| p.store_id == stores[1])
            .cloned()
            .unwrap(),
    );

    cluster.add_send_filter(CloneFilterFactory(RegionPacketFilter::new(
        left.get_id(),
        2,
    )));

    let large_bytes = vec![b'v'; 32 << 10]; // 32 KiB
    // 4 * 32 KiB = 128 KiB > raft_entry_max_size
    let mut async_put_futures = vec![];
    for _ in 0..4 {
        let future = cluster.async_put(b"k1", &large_bytes).unwrap();
        async_put_futures.push(future);
    }

    cluster.merge_region(left.id, right.id, rfstore::store::msg::Callback::None);
    thread::sleep(Duration::from_millis(150));

    // Ensure that merge didn't succeed.
    let left = pd_client.get_region(b"k1").unwrap();
    let right = pd_client.get_region(b"k3").unwrap();
    assert_ne!(left.id, right.id);

    // The gap is too large, so the previous merge should fail. And this new put
    // request should be allowed.
    let res = cluster.async_put(b"k1", b"new_val").unwrap();

    cluster.clear_send_filters();

    for f in async_put_futures {
        let res = block_on(f);
        assert!(!res.get_header().has_error(), "error response: {:?}", res);
    }

    let res = block_on(res);
    assert!(!res.get_header().has_error(), "error response: {:?}", res);

    assert_eq!(cluster.must_get(b"k1").unwrap(), b"new_val");
}
