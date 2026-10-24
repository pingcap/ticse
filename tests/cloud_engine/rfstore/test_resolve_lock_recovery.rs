// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use kvengine::{EXTRA_CF, LOCK_CF, UserMeta, WRITE_CF, encode_extra_txn_status_key};
use kvproto::raft_cmdpb::RaftCmdRequest;
use protobuf::Message;
use rfstore::store::{CustomBuilder, CustomRaftLogType, load_engine_meta};
use test_raftstore::find_peer;
use test_rfstore::{Cluster, NodeCluster, must_get_equal, new_node_cluster};
use tikv_util::config::{ReadableDuration, ReadableSize};
use txn_types::{Key, Lock, LockType};

fn index_key(groups: usize, id: u64) -> Vec<u8> {
    let mut key = b"x\0\0\x01t".to_vec();
    key.extend_from_slice(&(1u64 ^ (1 << 63)).to_be_bytes());
    key.extend_from_slice(b"_i");
    key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
    key.push(1);
    for _ in 1..groups {
        key.extend_from_slice(b"aaaaaaaa\xff");
    }
    key.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0, 247]);
    key
}

fn row_key(id: u64) -> Vec<u8> {
    let mut key = b"x\0\0\x01t".to_vec();
    key.extend_from_slice(&(1u64 ^ (1 << 63)).to_be_bytes());
    key.extend_from_slice(b"_r");
    key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
    key
}

#[test]
fn test_resolve_lock_duplicate_payload_replication_and_restart() {
    check_duplicate_payload_replication_and_restart(true);
}

#[test]
fn test_resolve_lock_duplicate_payload_without_keyspace_region_bounds() {
    check_duplicate_payload_replication_and_restart(false);
}

fn check_duplicate_payload_replication_and_restart(bounded_region: bool) {
    test_util::init_log_for_test();
    let mut cluster = new_node_cluster(0, 3);
    cluster.pd_client.disable_default_operator();
    // Keep the damaged entry available throughout catch-up and restart.
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(3600);
    // The default test threshold is only 16 KiB and flushes these long keys.
    cluster.cfg.rocksdb.writecf.write_buffer_size = ReadableSize::mb(64);
    cluster.run();
    // Exercise both region-derived scope and the single-keyspace batch contract.
    if bounded_region {
        for bound in [b"x\0\0\x01", b"x\0\0\x02"] {
            let bound = Key::from_raw(bound).into_encoded();
            let region = cluster.get_region(&bound);
            cluster.must_split(&region, &bound);
        }
    }
    let row = row_key(100);
    let index = index_key(1, 101);
    let following = index_key(1, 102);
    let post_recovery = index_key(1, 103);
    let region = cluster.get_region(&Key::from_raw(&row).into_encoded());
    let leader = find_peer(&region, 1).unwrap().clone();
    cluster.must_transfer_leader(region.id, leader.clone());
    // All five type collisions, for each of the three lock states.
    let keys_for = |base| {
        [26, 83, 141, 198, 255]
            .iter()
            .copied()
            .enumerate()
            .map(|(i, groups)| index_key(groups, base + i as u64))
            .collect::<Vec<_>>()
    };
    let rollback_keys = keys_for(1);
    let retained_keys = keys_for(11);
    let missing_keys = keys_for(21);
    let keys: Vec<&[u8]> = [&row, &index]
        .iter()
        .copied()
        .chain(&rollback_keys)
        .chain(&retained_keys)
        .chain(&missing_keys)
        .map(Vec::as_slice)
        .collect();

    let mut builder = CustomBuilder::new();
    builder.set_type(CustomRaftLogType::OnePc);
    for &key in &keys {
        builder.append_one_pc(key, b"old", false, false, 10, 20);
    }
    cluster.put_custom(&row, builder.build()).unwrap();
    let mut builder = CustomBuilder::new();
    builder.set_type(CustomRaftLogType::Prewrite);
    for &key in &keys {
        if missing_keys.iter().any(|k| k == key) {
            continue;
        }
        let start_ts = if retained_keys.iter().any(|k| k == key) {
            200
        } else {
            100
        };
        let lock = Lock::new(
            LockType::Put,
            row.clone(),
            start_ts.into(),
            3000,
            Some(b"new".to_vec()),
            0.into(),
            4,
            0.into(),
        );
        builder.append_lock(key, &lock.to_bytes());
    }
    cluster.put_custom(&row, builder.build()).unwrap();
    let prewrite_index = cluster
        .get_raft_engine(1)
        .get_peer_stats(leader.id)
        .last_idx;
    cluster.wait_applied_index(region.id, 3, prewrite_index);
    cluster.stop_node(3);

    let mut builder = CustomBuilder::new();
    builder.set_type(CustomRaftLogType::ResolveLock);
    for (lock_state, group) in [&rollback_keys, &retained_keys, &missing_keys]
        .iter()
        .copied()
        .enumerate()
    {
        for key in group {
            builder.append_type(CustomRaftLogType::Rollback);
            builder.append_rollback(key, 100, lock_state == 0);
            for _ in 0..=lock_state {
                builder.append_rollback(key, 100, false);
            }
        }
        if lock_state < 2 {
            builder.append_type(CustomRaftLogType::Commit);
            builder.append_commit(if lock_state == 0 { &row } else { &index }, 110);
        }
    }
    let damaged = builder.build();
    cluster.put_custom(&row, damaged.clone()).unwrap();
    let damaged_index = cluster
        .get_raft_engine(1)
        .get_peer_stats(leader.id)
        .last_idx;
    assert!(damaged_index > prewrite_index);
    let mut original_entries = vec![];
    cluster
        .get_raft_engine(1)
        .fetch_raft_entries_to(
            leader.id,
            damaged_index,
            damaged_index + 1,
            None,
            &mut original_entries,
            None,
        )
        .unwrap();
    assert_eq!(original_entries.len(), 1);
    let mut request = RaftCmdRequest::default();
    request
        .merge_from_bytes(original_entries[0].get_data())
        .unwrap();
    assert_eq!(request.get_custom_request().get_data(), damaged.get_data());
    cluster.must_put(&following, b"after");

    let verify = |cluster: &Cluster<NodeCluster>, stores: &[u64]| {
        for &store in stores {
            let engine = cluster.get_engine(store);
            must_get_equal(&engine, region.id, &following, b"after");
            let shard = engine.get_shard(region.id).unwrap();
            assert!(shard.get_write_sequence() > damaged_index);
            let mut entries = vec![];
            cluster
                .get_raft_engine(store)
                .fetch_raft_entries_to(
                    find_peer(&region, store).unwrap().id,
                    damaged_index,
                    damaged_index + 1,
                    None,
                    &mut entries,
                    None,
                )
                .unwrap();
            assert_eq!(entries, original_entries);
            let snap = shard.new_snap_access();
            for key in [row.as_slice(), index.as_slice()] {
                let item = snap.get(WRITE_CF, key, u64::MAX);
                assert_eq!(item.get_value(), b"new");
                let meta = UserMeta::from_slice(item.user_meta());
                assert_eq!((meta.start_ts, meta.commit_ts), (100, 110));
                assert_eq!(snap.get(WRITE_CF, key, 20).get_value(), b"old");
                assert!(snap.get(LOCK_CF, key, 0).is_value_empty());
            }
            for key in rollback_keys
                .iter()
                .chain(&retained_keys)
                .chain(&missing_keys)
            {
                assert_eq!(snap.get(WRITE_CF, key, u64::MAX).get_value(), b"old");
                let extra = encode_extra_txn_status_key(key, 100);
                let item = snap.get(EXTRA_CF, &extra, u64::MAX);
                assert_eq!(item.get_value(), &[0]);
                let meta = UserMeta::from_slice(item.user_meta());
                assert_eq!((meta.start_ts, meta.commit_ts), (100, 0));
            }
            for key in rollback_keys.iter().chain(&missing_keys) {
                assert!(snap.get(LOCK_CF, key, 0).is_value_empty());
            }
            for key in &retained_keys {
                let item = snap.get(LOCK_CF, key, 0);
                let lock = txn_types::parse_non_shared_lock(item.get_value()).unwrap();
                assert_eq!(lock.ts, 200.into());
            }
        }
    };
    verify(&cluster, &[1, 2]);

    // The offline replica must catch up through the original malformed Raft log.
    cluster.run_node(3).unwrap();
    verify(&cluster, &[1, 2, 3]);
    for peer in region.get_peers() {
        let raft = cluster.get_raft_engine(peer.store_id);
        let meta = load_engine_meta(&raft, peer.store_id, peer.id).unwrap();
        assert!(
            meta.data_persisted_log_index() < damaged_index,
            "store {} persisted {} damaged {}",
            peer.store_id,
            meta.data_persisted_log_index(),
            damaged_index
        );
    }

    // Reopen every engine from its on-disk state. The snapshot predates the
    // malformed entry, so startup recovery has to replay that entry again.
    for store in 1..=3 {
        cluster.stop_node(store);
    }
    for store in 1..=3 {
        cluster.run_node(store).unwrap();
    }
    verify(&cluster, &[1, 2, 3]);
    cluster.must_transfer_leader(region.id, find_peer(&region, 3).unwrap().clone());
    cluster.must_put(&post_recovery, b"available");
    for store in 1..=3 {
        must_get_equal(
            &cluster.get_engine(store),
            region.id,
            &post_recovery,
            b"available",
        );
    }
}
