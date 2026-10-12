// Copyright 2022 PingCAP, Inc.

use std::{thread, time::Duration};

use futures::executor::block_on;
use kvproto::kvrpcpb::{GetRequest, Mutation, Op, PrewriteRequest};
use pd_client::PdClient;
use test_cloud_server::{
    ServerCluster,
    client::{ClusterClient, RequestOptions},
    try_wait,
};
use test_pd_client::PdClientExt;
use tikv::config::TikvConfig;
use tikv_util::{
    config::ReadableDuration,
    store::{find_peer, new_learner_peer},
};
use txn_types::TimeStamp;

use crate::{
    alloc_node_id, destroy_range, generate_keyspace_key, get_keyspace_prefix, i_to_key,
    i_to_key_v1, i_to_val, is_region_belongs_to_keyspace,
};

#[test]
fn test_region_merge() {
    let node_ids = vec![alloc_node_id(), alloc_node_id(), alloc_node_id()];
    let mut cluster = ServerCluster::new(node_ids.clone(), |_, _| {});
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    // Split a keyspace region, because the first region start key is empty
    // and it can't be merged with keyspace region within data.
    let prev_keyspace = i_to_key(0);
    client.split(&prev_keyspace);
    let split_key = i_to_key(5);
    client.split(&split_key);
    cluster.wait_pd_region_count(3);
    client.put_kv(0..10, i_to_key, i_to_val);
    client.merge(&i_to_key(0), &i_to_key(10));
    cluster.wait_pd_region_count(2);
    client.verify_data_with_ref_store();
    for &node_id in &node_ids {
        cluster.stop_node(node_id);
    }
    for &node_id in &node_ids {
        cluster.start_node(node_id, |_, _| {});
    }
    client.verify_data_with_ref_store();
    cluster.stop();
}

/// Test if a peer can be destroyed properly in such conditions as follows
/// 1. A peer is isolated
/// 2. Then its region merges to another region.
/// 3. Isolation disappears
#[test]
fn test_region_merge_isolated_peer() {
    let node_ids = vec![
        alloc_node_id(),
        alloc_node_id(),
        alloc_node_id(),
        alloc_node_id(),
    ];
    let update_conf_fn = |_, conf: &mut TikvConfig| {
        conf.raft_store.peer_stale_state_check_interval = ReadableDuration::secs(1);
        conf.raft_store.abnormal_leader_missing_duration = ReadableDuration::secs(3);
        conf.raft_store.max_leader_missing_duration = ReadableDuration::secs(5);
    };
    let mut cluster = ServerCluster::new(node_ids.clone(), update_conf_fn);
    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();
    cluster.wait_region_replicated(&[], 3);
    pd_client.disable_default_operator();

    let prev_keyspace = i_to_key(0);
    client.split(&prev_keyspace);

    let split_key = i_to_key(5);
    client.split(&split_key);
    cluster.wait_pd_region_count(3);
    client.put_kv(0..10, i_to_key, i_to_val);

    let left_id = client.get_region_id(&i_to_key(0));
    let left = block_on(pd_client.get_region_by_id(left_id))
        .unwrap()
        .unwrap();

    let isolated_node_id = node_ids
        .iter()
        .find(|node_id| {
            let store_id = cluster.get_store_id(**node_id);
            find_peer(&left, store_id).is_none()
        })
        .unwrap()
        .to_owned();
    let isolated_store_id = cluster.get_store_id(isolated_node_id);
    let learner_peer = new_learner_peer(isolated_store_id, 2);

    pd_client.must_add_peer(left_id, learner_peer.clone());
    // Ensure this learner exists.
    assert!(try_wait(
        || {
            cluster
                .get_kvengine(isolated_node_id)
                .get_shard(left_id)
                .is_some()
        },
        10
    ));

    cluster.stop_node(isolated_node_id);
    pd_client.must_remove_peer(left_id, learner_peer);
    thread::sleep(Duration::from_millis(500)); // Wait for node to stop completely.

    client.merge(&i_to_key(0), &i_to_key(10));
    cluster.wait_pd_region_count(2);
    client.verify_data_with_ref_store();

    cluster.start_node(isolated_node_id, update_conf_fn);
    assert!(try_wait(
        || {
            cluster
                .get_kvengine(isolated_node_id)
                .get_shard(left_id)
                .is_none()
        },
        10
    ));

    cluster.get_data_stats().check_data().unwrap();
    client.verify_data_with_ref_store();
    cluster.stop();
}

#[test]
fn test_region_split_merge() {
    let node_ids = vec![alloc_node_id(), alloc_node_id(), alloc_node_id()];
    let mut cluster = ServerCluster::new(node_ids.clone(), |_, _| {});
    cluster.wait_region_replicated(&[], 3);

    let mut client = cluster.new_client();
    let pd_client = cluster.get_pd_client();
    // 1. Generate 1 keyspace region.
    // 2. Split it into 10 regions.
    // 3. Check all regions inner_key_off.
    // 4. Merge 10 inner regions into 1 region.
    // 5. Check the keyspace region's inner_key_off.
    let (ks100, ks101) = (get_keyspace_prefix(100), get_keyspace_prefix(101));
    let generate_ks100_keys = generate_keyspace_key(100);
    let split_keys = vec![ks100.clone(), ks101.clone()];
    for sk in split_keys {
        client.split(sk.as_slice());
    }
    cluster.wait_pd_region_count(3);

    // split keyspace inner regions
    for i in 0..10 {
        let split_key = generate_ks100_keys(i);
        client.split(split_key.as_slice());
    }

    cluster.wait_pd_region_count(13);

    let mut regions = pd_client.get_all_regions();
    regions.sort_by(|a, b| a.get_start_key().cmp(b.get_start_key()));

    // merge inner regions
    for region in &regions {
        if is_region_belongs_to_keyspace(region, 100) {
            let start_key = region.get_start_key();
            let end_key = region.get_end_key();
            if end_key.starts_with(ks101.as_slice()) {
                continue;
            }

            client
                .try_merge_adjacent_region(
                    start_key,
                    Some(ks100.as_slice()),
                    Duration::from_secs(3),
                )
                .unwrap();
        }
    }

    cluster.wait_pd_region_count(3);

    for &node_id in &node_ids {
        cluster.stop_node(node_id);
    }
    for &node_id in &node_ids {
        cluster.start_node(node_id, |_, _| {});
    }
    client.verify_data_with_ref_store();
    cluster.stop();
}

#[test]
fn test_region_merge_with_del_prefixes() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});

    let mut client = cluster.new_client();
    let pd_client = cluster.get_pd_client();
    // 1. Generate 1 keyspace region.
    // 2. Split it into 2 regions.
    // 3. Put some keys to the 2 regions.
    // 4. Destroy range in each region.
    // 5. Merge the 2 regions and check the result.
    let (ks100, ks101) = (get_keyspace_prefix(100), get_keyspace_prefix(101));
    let generate_ks100_keys = generate_keyspace_key(100);
    let split_keys = vec![ks100.clone(), ks101.clone()];
    for sk in split_keys {
        client.split(sk.as_slice());
    }
    cluster.wait_pd_region_count(3);

    // split keyspace 2 inner regions
    let split_key = generate_ks100_keys(1);
    client.split(split_key.as_slice());
    cluster.wait_pd_region_count(4);

    let generate_region_0_key = |i: usize| {
        let mut key = generate_ks100_keys(0);
        key.extend_from_slice(i.to_string().as_bytes());
        key
    };
    let generate_region_1_key = |i: usize| {
        let mut key = generate_ks100_keys(1);
        key.extend_from_slice(i.to_string().as_bytes());
        key
    };
    // put some keys into 2 inner regions
    client.put_kv(0..100, generate_region_0_key, i_to_val);
    client.put_kv(0..100, generate_region_1_key, i_to_val);

    // destroy range in both regions
    let store_id = cluster.get_stores()[0];
    destroy_range(&mut client, store_id, &generate_ks100_keys(0));
    destroy_range(&mut client, store_id, &generate_ks100_keys(1));

    let snap = cluster.get_snap(node_id, &generate_ks100_keys(0));
    assert!(!snap.has_data_in_prefix(&generate_ks100_keys(0)));
    let snap = cluster.get_snap(node_id, &generate_ks100_keys(1));
    assert!(!snap.has_data_in_prefix(&generate_ks100_keys(1)));

    let mut regions = pd_client.get_all_regions();
    regions.sort_by(|a, b| a.get_start_key().cmp(b.get_start_key()));

    // merge inner regions
    for region in &regions {
        if is_region_belongs_to_keyspace(region, 100) {
            let start_key = region.get_start_key();
            let end_key = region.get_end_key();
            if end_key.starts_with(ks101.as_slice()) {
                continue;
            }

            client
                .try_merge_adjacent_region(
                    start_key,
                    Some(ks100.as_slice()),
                    Duration::from_secs(3),
                )
                .unwrap();
        }
    }
    cluster.wait_pd_region_count(3);

    let snap = cluster.get_snap(node_id, &generate_ks100_keys(0));
    assert!(!snap.has_data_in_prefix(&generate_ks100_keys(0)));
    assert!(!snap.has_data_in_prefix(&generate_ks100_keys(1)));

    cluster.stop_node(node_id);
    cluster.stop();
}

#[test]
fn test_region_merge_keyspaces() {
    let node_id = alloc_node_id();
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});

    let mut client = cluster.new_client();
    // 1. Generate 1 APIv1 region and 2 keyspace regions.
    // 2. Put some keys to the regions.
    // 3. 2 keyspaces can not merge with data.
    // 4. Destroy range in each keyspace region.
    // 5. Merge the 2 keyspaces and check the result.
    // 6. Merge the APIv1 region and keyspace region, and check the result.
    let (ks100, ks101, ks102) = (
        get_keyspace_prefix(100),
        get_keyspace_prefix(101),
        get_keyspace_prefix(102),
    );
    let generate_ks100_keys = generate_keyspace_key(100);
    let generate_ks101_keys = generate_keyspace_key(101);
    let split_keys = vec![ks100.clone(), ks101.clone(), ks102];
    for sk in split_keys {
        client.split(sk.as_slice());
    }
    cluster.wait_pd_region_count(4);

    let generate_ks100_ext_key = |i: usize| {
        let mut key = generate_ks100_keys(0);
        key.extend_from_slice(i.to_string().as_bytes());
        key
    };
    let generate_ks101_ext_key = |i: usize| {
        let mut key = generate_ks101_keys(0);
        key.extend_from_slice(i.to_string().as_bytes());
        key
    };

    // put some APIv1 keys
    client.put_kv(0..10, i_to_key_v1, i_to_val);
    let ref_store = client.dump_ref_store();
    // put some keys into 2 keyspace regions
    client.put_kv(0..100, generate_ks100_ext_key, i_to_val);
    client.put_kv(0..100, generate_ks101_ext_key, i_to_val);

    client.try_merge(&ks100, &ks101);
    // the 2 keyspaces can not merge with data
    cluster.wait_pd_region_count(4);

    // destroy range in both keyspace
    let store_id = cluster.get_stores()[0];
    destroy_range(&mut client, store_id, &ks100);
    destroy_range(&mut client, store_id, &ks101);
    let snap = cluster.get_snap(node_id, &ks100);
    assert!(!snap.has_data_in_prefix(&ks100));
    let snap = cluster.get_snap(node_id, &ks101);
    assert!(!snap.has_data_in_prefix(&ks101));

    client.try_merge(&ks100, &ks101);
    // wait for region merge
    cluster.wait_pd_region_count(3);
    let snap = cluster.get_snap(node_id, &ks100);
    assert!(!snap.has_data_in_prefix(&ks100));
    let snap = cluster.get_snap(node_id, &ks101);
    assert!(!snap.has_data_in_prefix(&ks101));

    // merge APIv1 & keyspace region.
    client.try_merge(&[], &ks100);
    cluster.wait_pd_region_count(2);
    client
        .verify_data_with_given_ref_store(&ref_store, None, &RequestOptions::default())
        .unwrap();

    cluster.stop_node(node_id);
    cluster.stop();
}

/// A 1PC prewrite on the merged region must commit above a read ts that the
/// source leader served on another store before the merge. Otherwise a later
/// read at the same ts sees data that the earlier read did not.
#[test]
fn test_one_pc_after_merge_commits_above_source_read_ts() {
    test_util::init_log_for_test();
    let node_ids = vec![alloc_node_id(), alloc_node_id(), alloc_node_id()];
    let mut cluster = ServerCluster::new(node_ids, |_, _| {});
    cluster.wait_region_replicated(&[], 3);
    let mut client = cluster.new_client();
    let pd_client = cluster.get_pd_client();
    // Split a keyspace region, because the first region start key is empty
    // and it can't be merged with keyspace region within data.
    client.split(&i_to_key(0));
    client.split(&i_to_key(5));
    cluster.wait_pd_region_count(3);

    let key = i_to_key(1);
    let source_id = client.get_region_id(&key);
    let target_id = client.get_region_id(&i_to_key(10));
    let source = block_on(pd_client.get_region_by_id(source_id))
        .unwrap()
        .unwrap();
    let target = block_on(pd_client.get_region_by_id(target_id))
        .unwrap()
        .unwrap();

    // Put the source leader and the target leader on different stores.
    let stores = cluster.get_stores();
    let (source_store, target_store) = (stores[0], stores[1]);
    cluster.transfer_leader(source_id, find_peer(&source, source_store).unwrap().clone());
    cluster.transfer_leader(target_id, find_peer(&target, target_store).unwrap().clone());
    // Wait for the target leader's become-leader max ts sync, so the max ts of
    // the target store comes from a TSO taken before `start_ts` and `read_ts`.
    assert!(
        try_wait(
            || cluster
                .get_txn_ext(target_id)
                .is_some_and(|txn_ext| txn_ext.is_max_ts_synced()),
            5
        ),
        "become-leader max ts sync not finished"
    );

    let start_ts = client.get_ts();
    let read_ts = client.get_ts();
    // Read the key on the source leader. It pushes the max ts of the source
    // store, but not the target store.
    let value = kv_get_on_leader(&mut client, source_id, &key, read_ts, source_store);
    assert_eq!(value, None);

    client.merge(&key, &i_to_key(10));
    pd_client.check_merged_timeout(source_id, Duration::from_secs(30));
    assert_eq!(
        cluster.leader_of_region(target_id).unwrap().get_store_id(),
        target_store
    );

    // Prewrite with 1PC on the merged region. `min_commit_ts` is `start_ts + 1`,
    // the same as a client that doesn't fetch a newer TSO for linearizability,
    // so the commit ts is decided by the max ts of the target store.
    let commit_ts =
        must_one_pc_prewrite_on_leader(&mut client, target_id, &key, b"v", start_ts, target_store);
    // A read at the same ts must still not see the write.
    let value = kv_get_on_leader(&mut client, target_id, &key, read_ts, target_store);
    assert!(
        commit_ts > read_ts && value.is_none(),
        "1PC commit ts {} (start ts {}) is not greater than read ts {} served by the source \
         leader, read at {} after merge returns {:?}",
        commit_ts,
        start_ts,
        read_ts,
        read_ts,
        value
    );
    cluster.stop();
}

fn kv_get_on_leader(
    client: &mut ClusterClient,
    region_id: u64,
    key: &[u8],
    version: TimeStamp,
    expected_store: u64,
) -> Option<Vec<u8>> {
    client.clear_region_cache();
    let ctx = client.new_rpc_ctx(region_id, key).unwrap();
    assert_eq!(ctx.get_peer().get_store_id(), expected_store);
    let kv_client = client.get_kv_client(expected_store);
    let mut req = GetRequest::default();
    req.set_context(ctx);
    req.set_key(key.to_vec());
    req.set_version(version.into_inner());
    let resp = kv_client.kv_get(&req).unwrap();
    assert!(
        !resp.has_region_error() && !resp.has_error(),
        "resp {:?}",
        resp
    );
    (!resp.get_not_found()).then(|| resp.get_value().to_vec())
}

/// Prewrite a single key with 1PC, retrying while max ts is not synced.
/// Returns the 1PC commit ts.
fn must_one_pc_prewrite_on_leader(
    client: &mut ClusterClient,
    region_id: u64,
    key: &[u8],
    value: &[u8],
    start_ts: TimeStamp,
    expected_store: u64,
) -> TimeStamp {
    for _ in 0..50 {
        client.clear_region_cache();
        let ctx = client.new_rpc_ctx(region_id, key).unwrap();
        assert_eq!(ctx.get_peer().get_store_id(), expected_store);
        let kv_client = client.get_kv_client(expected_store);
        let mut mutation = Mutation::default();
        mutation.set_op(Op::Put);
        mutation.set_key(key.to_vec());
        mutation.set_value(value.to_vec());
        let mut req = PrewriteRequest::default();
        req.set_context(ctx);
        req.set_mutations(vec![mutation].into());
        req.set_primary_lock(key.to_vec());
        req.set_start_version(start_ts.into_inner());
        req.set_lock_ttl(3000);
        req.set_txn_size(1);
        req.set_min_commit_ts(start_ts.into_inner() + 1);
        req.set_try_one_pc(true);
        let resp = kv_client.kv_prewrite(&req).unwrap();
        if resp.get_region_error().has_max_timestamp_not_synced() {
            thread::sleep(Duration::from_millis(100));
            continue;
        }
        assert!(
            !resp.has_region_error() && resp.get_errors().is_empty(),
            "resp {:?}",
            resp
        );
        assert_ne!(resp.get_one_pc_commit_ts(), 0, "resp {:?}", resp);
        return resp.get_one_pc_commit_ts().into();
    }
    panic!("max ts of region {} is not synced", region_id);
}
