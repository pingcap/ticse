// Copyright 2025 PingCAP, Inc.

use std::{str::FromStr, thread, time::Duration};

use api_version::ApiV2;
use futures::executor::block_on;
use http::{Request, StatusCode, Uri};
use hyper::Body;
use kvengine::ShardStats;
use kvproto::{coprocessor::DelegateResponse, kvrpcpb::Op};
use pd_client::PdClient;
use protobuf::Message;
use rfstore::store::peer_storage::load_raft_engine_meta;
use rstest::rstest;
use test_cloud_server::{
    ServerCluster, alloc_node_id_vec, client::TxnMutations, must_wait, util::Mutation,
};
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

    // A single-keyspace region ending at the next keyspace prefix still needs
    // to be blacklisted before it can be cleared.
    let resp = request_unsafe_recover(
        &cluster,
        target_node_id,
        &format!("region_id={}", right_region.id),
        Body::empty(),
        StatusCode::BAD_REQUEST,
    );
    assert!(resp.contains("not in blacklist"), "{}", resp);

    // Perform unsafe recover.
    {
        let mut stopped_node = None;
        cluster.create_region_panic_mark(target_node_id, right_region.id);
        cluster.restart_node(target_node_id, Duration::from_secs(0), false, |_, _| {});
        thread::sleep(Duration::from_secs(1));

        request_unsafe_recover(
            &cluster,
            target_node_id,
            &format!("region_id={}", right_region.id),
            Body::empty(),
            StatusCode::OK,
        );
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

#[rstest]
#[case::bounded(Some(42), Some(44))]
#[case::unbounded_start(None, Some(44))]
#[case::unbounded_end(Some(42), None)]
#[case::unbounded(None, None)]
fn test_unsafe_recover_clears_cross_keyspace_region_without_blacklist(
    #[case] start_keyspace: Option<u32>,
    #[case] end_keyspace: Option<u32>,
) {
    test_util::init_log_for_test();
    let nodes = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(nodes.clone(), |_, cfg| {
        cfg.pessimistic_txn.pipelined = true;
        cfg.pessimistic_txn.in_memory = true;
    });
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();

    // Keep multiple keyspaces in the same region and persist data in that range.
    let split_keys = [start_keyspace, end_keyspace]
        .iter()
        .flatten()
        .map(|&id| encode_bytes(&ApiV2::get_txn_keyspace_prefix(id)))
        .collect::<Vec<_>>();
    if !split_keys.is_empty() {
        block_on(pd_client.split_regions_with_retry(split_keys, Duration::from_secs(30))).unwrap();
    }
    let start = start_keyspace
        .map(ApiV2::get_txn_keyspace_prefix)
        .unwrap_or_default();
    let end = end_keyspace
        .map(ApiV2::get_txn_keyspace_prefix)
        .unwrap_or_else(|| kvengine::GLOBAL_SHARD_END_KEY.to_vec());
    let region = pd_client.get_region(&encode_bytes(&start)).unwrap();
    let i_to_key = generate_keyspace_key(42);
    let other_keyspace_key = generate_keyspace_key(43);
    cluster.wait_region_replicated(&i_to_key(0), 3);
    client.put_kv(0..10, &i_to_key, |_| b"stale value".to_vec());
    client.put_kv(0..10, &other_keyspace_key, |_| b"stale value".to_vec());
    cluster.flush_memtable(region.id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region.id, Duration::from_secs(30)));
    assert_eq!(
        client.get_key_version(&i_to_key(0), u64::MAX).unwrap(),
        Some(b"stale value".to_vec())
    );
    // Leave additional data in the live memtable and locks in the live peer.
    client.put_kv(10..20, &i_to_key, |_| b"stale memtable value".to_vec());
    client.put_kv(10..20, &other_keyspace_key, |_| {
        b"stale memtable value".to_vec()
    });
    let mut mutation = Mutation::default();
    mutation.set_key(i_to_key(21));
    mutation.set_value(b"uncommitted value".to_vec());
    mutation.set_op(Op::Put);
    let mutations = TxnMutations::from_normal(vec![mutation]);
    let prewrite_ts = client.get_ts();
    client
        .kv_prewrite(mutations.primary(), None, mutations, prewrite_ts)
        .unwrap();
    let lock_ts = client.get_ts();
    let lock_key = i_to_key(20);
    let (_, errors) = client
        .kv_pessimistic_lock(
            lock_key.clone().into(),
            vec![lock_key.into()],
            lock_ts,
            60_000,
            lock_ts,
            None,
        )
        .unwrap();
    assert!(errors.is_empty(), "{:?}", errors);
    let txn_ext = cluster.get_txn_ext(region.id).unwrap();
    assert!(!txn_ext.pessimistic_locks.read().is_empty());
    let leader = cluster.leader_of_region(region.id).unwrap();
    let node_id = *nodes
        .iter()
        .find(|&&id| cluster.get_store_id(id) == leader.store_id)
        .unwrap();
    let stats = cluster.get_kvengine(node_id).get_shard_stat(region.id);
    assert_eq!(stats.id, region.id);
    assert_eq!(stats.start.as_ref(), start);
    assert_eq!(stats.end.as_ref(), end);

    // Clear through the leader and verify live data and locks without restarting.
    request_unsafe_recover(
        &cluster,
        node_id,
        &format!("region_id={}", region.id),
        Body::empty(),
        StatusCode::OK,
    );
    assert!(txn_ext.pessimistic_locks.read().is_empty());
    for i in 0..22 {
        assert_eq!(
            client.get_key_version(&i_to_key(i), u64::MAX).unwrap(),
            None
        );
        assert_eq!(
            client
                .get_key_version(&other_keyspace_key(i), u64::MAX)
                .unwrap(),
            None
        );
    }
    must_wait(
        || {
            nodes
                .iter()
                .all(|&id| cluster.get_kvengine(id).get_shard_stat(region.id).ver == stats.ver + 1)
        },
        10,
        || "wait for clear to apply on every replica".to_owned(),
    );
    for &id in &nodes {
        let snap = cluster.get_snap(id, &i_to_key(0));
        for i in 0..22 {
            for key in [i_to_key(i), other_keyspace_key(i)] {
                assert!(!snap.get(kvengine::WRITE_CF, &key, u64::MAX).exists());
                assert!(
                    snap.get(kvengine::LOCK_CF, &key, u64::MAX)
                        .get_value()
                        .is_empty()
                );
            }
        }
    }

    // New writes must work immediately and both the clear and new data must
    // survive a later restart.
    client.put_kv(20..21, &i_to_key, |_| b"new value".to_vec());
    assert_eq!(
        client.get_key_version(&i_to_key(20), u64::MAX).unwrap(),
        Some(b"new value".to_vec())
    );
    cluster.restart_node(node_id, Duration::ZERO, false, |_, _| {});
    assert_eq!(
        client.get_key_version(&i_to_key(0), u64::MAX).unwrap(),
        None
    );
    assert_eq!(
        client.get_key_version(&i_to_key(20), u64::MAX).unwrap(),
        Some(b"new value".to_vec())
    );
    cluster.stop();
}

#[rstest]
#[case::loaded(false)]
#[case::blacklisted(true)]
fn test_unsafe_recover_rejects_multiple_regions_without_clearing_data(#[case] blacklisted: bool) {
    test_util::init_log_for_test();
    let node_id = alloc_node_id_vec(1)[0];
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});
    let mut client = cluster.new_client();
    let pd_client = cluster.get_pd_client();
    let key = generate_keyspace_key(42);

    // Select both a single-keyspace region and a cross-keyspace region.
    let split_keys = vec![
        encode_bytes(&ApiV2::get_txn_keyspace_prefix(42)),
        encode_bytes(&key(10)),
        encode_bytes(&ApiV2::get_txn_keyspace_prefix(44)),
    ];
    block_on(pd_client.split_regions_with_retry(split_keys, Duration::from_secs(30))).unwrap();
    client.put_kv(0..20, &key, |_| b"keep on rejected request".to_vec());
    let regions = [
        pd_client.get_region(&encode_bytes(&key(0))).unwrap(),
        pd_client.get_region(&encode_bytes(&key(10))).unwrap(),
    ];
    assert_ne!(regions[0].id, regions[1].id);
    for region in &regions {
        cluster.flush_memtable(region.id).unwrap();
        assert!(cluster.wait_for_memtable_flushed(region.id, Duration::from_secs(30)));
    }
    if blacklisted {
        for region in &regions {
            cluster.create_region_panic_mark(node_id, region.id);
        }
        cluster.restart_node(node_id, Duration::ZERO, false, |_, _| {});
    }

    // Reject the entire selection before either target can be cleared.
    let response = request_unsafe_recover(
        &cluster,
        node_id,
        "keyspace_id=42",
        Body::empty(),
        StatusCode::BAD_REQUEST,
    );
    assert!(
        response.contains("only supports a single region"),
        "{}",
        response
    );
    if blacklisted {
        for region in &regions {
            cluster.remove_region_panic_mark(node_id, region.id);
        }
        cluster.restart_node(node_id, Duration::ZERO, false, |_, _| {});
    }
    for i in 0..20 {
        assert_eq!(
            client.get_key_version(&key(i), u64::MAX).unwrap(),
            Some(b"keep on rejected request".to_vec())
        );
    }
    cluster.stop();
}

#[rstest]
#[case::loaded(false)]
#[case::blacklisted(true)]
fn test_unsafe_recover_rejects_parent_snapshot_without_clearing_data(#[case] blacklisted: bool) {
    test_util::init_log_for_test();
    let node_id = alloc_node_id_vec(1)[0];
    let mut cluster = ServerCluster::new(vec![node_id], |_, _| {});
    let mut client = cluster.new_client();
    let pd_client = cluster.get_pd_client();
    let key = generate_keyspace_key(42);

    // Persist a parent SST before splitting out the cross-keyspace target.
    client.put_kv(0..1, &key, |_| b"data from supplied snapshot".to_vec());
    let region_id = client.get_region_id(&key(0));
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(30)));
    let raft = cluster.get_rfengine(node_id);
    let peer_id = raft.get_region_peer_map()[&region_id];
    let parent = load_raft_engine_meta(&raft, peer_id).unwrap();
    assert!(!parent.has_parent());
    assert!(
        !parent.get_snapshot().get_l0_creates().is_empty()
            || !parent.get_snapshot().get_table_creates().is_empty()
    );
    let start = ApiV2::get_txn_keyspace_prefix(42);
    let end = ApiV2::get_txn_keyspace_prefix(44);
    block_on(pd_client.split_regions_with_retry(
        vec![encode_bytes(&start), encode_bytes(&end)],
        Duration::from_secs(30),
    ))
    .unwrap();
    let region_id = pd_client.get_region(&encode_bytes(&key(0))).unwrap().id;
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(30)));
    must_wait(
        || {
            cluster
                .get_kvengine(node_id)
                .get_shard_stat(region_id)
                .flushed
        },
        10,
        || "wait for target initial flush".to_owned(),
    );
    let peer_id = raft.get_region_peer_map()[&region_id];
    let current = load_raft_engine_meta(&raft, peer_id).unwrap();
    assert!(!current.has_parent());

    // Construct a split snapshot whose SSTs reside entirely in its parent.
    let mut split_meta = kvengine::ShardMeta::new_split(
        region_id,
        current.shard_ver,
        &start,
        &end,
        current.get_snapshot().get_properties(),
        Box::new(kvengine::ShardMeta::new(
            cluster.get_store_id(node_id),
            &parent,
        )),
    );
    split_meta.seq = current.sequence;
    split_meta.data_sequence = current.get_snapshot().get_data_sequence();
    let supplied = split_meta.to_change_set();
    assert!(supplied.has_parent());
    assert!(supplied.get_snapshot().get_l0_creates().is_empty());
    assert!(supplied.get_snapshot().get_table_creates().is_empty());
    let mut delegate = DelegateResponse::default();
    delegate.set_snapshot(supplied.write_to_bytes().unwrap());
    if blacklisted {
        cluster.create_region_panic_mark(node_id, region_id);
        cluster.restart_node(node_id, Duration::ZERO, false, |_, _| {});
    }

    // Both online and offline clear must reject the parent without changing data.
    let selector = format!("region_id={region_id}");
    let response = request_unsafe_recover(
        &cluster,
        node_id,
        &selector,
        Body::from(delegate.write_to_bytes().unwrap()),
        StatusCode::BAD_REQUEST,
    );
    assert!(
        response.contains("does not support snapshots with a parent"),
        "{}",
        response
    );
    if blacklisted {
        cluster.remove_region_panic_mark(node_id, region_id);
        cluster.restart_node(node_id, Duration::ZERO, false, |_, _| {});
    }
    assert_eq!(
        client.get_key_version(&key(0), u64::MAX).unwrap(),
        Some(b"data from supplied snapshot".to_vec())
    );

    // A self-contained snapshot for one region remains supported.
    delegate.set_snapshot(current.write_to_bytes().unwrap());
    request_unsafe_recover(
        &cluster,
        node_id,
        &selector,
        Body::from(delegate.write_to_bytes().unwrap()),
        StatusCode::OK,
    );
    assert_eq!(
        client.get_key_version(&key(0), u64::MAX).unwrap(),
        Some(b"data from supplied snapshot".to_vec())
    );
    assert_eq!(
        cluster.get_kvengine(node_id).get_shard_stat(region_id).ver,
        current.shard_ver + 1
    );
    cluster.stop();
}

fn request_unsafe_recover(
    cluster: &ServerCluster,
    node_id: u16,
    selector: &str,
    body: Body,
    expected_status: StatusCode,
) -> String {
    let _enter = cluster.get_dfs().unwrap().get_runtime().enter();
    let cluster_id = cluster.get_pd_client().get_cluster_id().unwrap();
    let status_addr = cluster.status_addr(node_id);
    let addr =
        format!("http://{status_addr}/unsafe_recover/clear?cluster_id={cluster_id}&{selector}");
    let uri = Uri::from_str(&addr).unwrap();

    let req = Request::post(uri).body(body).unwrap();
    let client = hyper::Client::new();
    let resp = block_on(client.request(req)).unwrap();
    let status = resp.status();
    let resp = block_on(hyper::body::to_bytes(resp.into_body())).unwrap();
    let resp = String::from_utf8_lossy(&resp);
    info!("request_unsafe_recover"; "req" => &addr, "resp" => resp.as_ref());
    assert_eq!(status, expected_status, "{resp}");
    resp.into_owned()
}
