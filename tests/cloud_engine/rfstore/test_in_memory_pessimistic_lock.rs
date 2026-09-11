// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use futures::executor::block_on;
use kvengine::LOCK_CF;
use pd_client::PdClient;
use raft::eraftpb::MessageType;
use raftstore::store::LocksStatus;
use rfstore::store::msg::Callback;
use serial_test::serial;
use test_rfstore::{
    CloneFilterFactory, Direction, RegionPacketFilter, configure_for_merge, new_node_cluster,
};
use tikv_util::config::{ReadableDuration, ReadableSize};
use txn_types::{Key, PessimisticLock};

fn must_wait_initial_flushed(
    cluster: &test_rfstore::Cluster<test_rfstore::NodeCluster>,
    region_ids: &[u64],
    store_ids: &[u64],
) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut all_initial_flushed = true;
        'check: for &region_id in region_ids {
            for &store_id in store_ids {
                if !cluster
                    .get_engine(store_id)
                    .get_shard(region_id)
                    .is_some_and(|shard| shard.get_initial_flushed())
                {
                    all_initial_flushed = false;
                    break 'check;
                }
            }
        }
        if all_initial_flushed {
            return;
        }
        if Instant::now() >= deadline {
            panic!(
                "failed to wait for initial flush, regions: {:?}, stores: {:?}",
                region_ids, store_ids
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
#[serial(in_memory_pessimistic_lock)]
fn test_merge_pessimistic_locks_when_gap_is_too_large() {
    test_util::init_log_for_test();
    let mut cluster = new_node_cluster(0, 2);
    configure_for_merge(&mut cluster);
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
    must_wait_initial_flushed(&cluster, &[left.id, right.id], &stores);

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

    cluster.merge_region(left.id, right.id, Callback::None);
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

#[test]
#[serial(in_memory_pessimistic_lock)]
fn test_merge_pessimistic_locks_repeated_merge() {
    test_util::init_log_for_test();

    let mut cluster = new_node_cluster(0, 2);
    configure_for_merge(&mut cluster);
    cluster.cfg.pessimistic_txn.pipelined = true;
    cluster.cfg.pessimistic_txn.in_memory = true;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k3", b"v3");

    let mut stores = cluster.engines.keys().cloned().collect::<Vec<_>>();
    stores.sort();
    let region = cluster.get_region(b"k1");
    cluster.must_transfer_leader(
        region.id,
        region
            .peers
            .iter()
            .find(|p| p.store_id == stores[0])
            .cloned()
            .unwrap(),
    );

    let region = cluster.get_region(b"k1");
    cluster.must_split(&region, Key::from_raw(b"k2").as_encoded());
    let left = cluster.get_region(b"k1");
    let right = cluster.get_region(b"k3");
    must_wait_initial_flushed(&cluster, &[left.id, right.id], &stores);

    let initial_flush_finished = (0..100).any(|_| {
        let finished = [left.id, right.id].iter().all(|&region_id| {
            stores.iter().all(|&store_id| {
                cluster
                    .get_engine(store_id)
                    .get_shard(region_id)
                    .is_some_and(|shard| shard.get_initial_flushed())
            })
        });
        if !finished {
            thread::sleep(Duration::from_millis(10));
        }
        finished
    });
    assert!(initial_flush_finished, "initial flush should finish");

    let snapshot = cluster.must_get_snapshot_of_region(left.id);
    let txn_ext = snapshot.txn_ext.clone().unwrap();
    let lock = PessimisticLock {
        primary: b"k1".to_vec().into_boxed_slice(),
        start_ts: 10.into(),
        ttl: 3000,
        for_update_ts: 20.into(),
        min_commit_ts: 30.into(),
        last_change_ts: 5.into(),
        versions_to_last_change: 3,
    };
    txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![(Key::from_raw(b"k1"), lock.clone())])
        .unwrap();

    // Filter MsgAppend, so the proposed PrepareMerge will not succeed
    cluster.add_send_filter(CloneFilterFactory(
        RegionPacketFilter::new(left.id, 2)
            .msg_type(MessageType::MsgAppend)
            .direction(Direction::Recv),
    ));
    cluster.merge_region(left.id, right.id, Callback::None);
    cluster.merge_region(left.id, right.id, Callback::None);

    // After that, the pessimistic locks status should remain in Merging state.
    // Failing to propose the second merge region will not revert the state
    let merging = (0..100).any(|_| {
        if txn_ext.pessimistic_locks.read().status == LocksStatus::MergingRegion {
            true
        } else {
            thread::sleep(Duration::from_millis(10));
            false
        }
    });
    assert!(merging, "pessimistic locks should enter merging state");

    cluster.clear_send_filters();
    pd_client.check_merged_timeout(left.id, Duration::from_secs(5));
    let snapshot = cluster.must_get_snapshot_of_region(right.id);
    let value = snapshot.snap.get(LOCK_CF, b"k1", 0);
    assert_eq!(value.get_value(), lock.into_lock().to_bytes());
}
