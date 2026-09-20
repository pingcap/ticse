// Copyright 2025 PingCAP, Inc.

use std::time::Duration;

use futures::executor::block_on;
use pd_client::PdClient;
use test_cloud_server::{ServerCluster, alloc_node_id_vec};
use tikv_util::codec::bytes::encode_bytes;

use crate::i_to_key;

#[test]
fn test_split_regions_exceed_limit() {
    const SPLIT_REGION_MAX_KEYS: usize = 64;

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, conf| {
        conf.raft_store.split_region_max_keys = SPLIT_REGION_MAX_KEYS;
    });
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();

    {
        let split_keys: Vec<Vec<u8>> = (0..=SPLIT_REGION_MAX_KEYS)
            .map(|i| encode_bytes(&i_to_key(i)))
            .collect();
        let (region_ids, percent) =
            block_on(pd_client.split_regions_opt(split_keys, Duration::from_secs(3), 1)).unwrap();
        assert!(region_ids.is_empty());
        assert_eq!(percent, 0);
    }

    {
        let split_keys: Vec<Vec<u8>> = (0..SPLIT_REGION_MAX_KEYS)
            .map(|i| encode_bytes(&i_to_key(i)))
            .collect();
        let region_ids =
            block_on(pd_client.split_regions_with_retry(split_keys, Duration::from_secs(60)))
                .unwrap();
        assert!(!region_ids.is_empty());
    }

    cluster.stop();
}

#[cfg(feature = "api-v3-only")]
#[test]
fn test_api_v3_requests_wait_for_keyspace_split() {
    use api_version::{ActiveLayout, KeyspaceIdentity};
    use kvproto::kvrpcpb::{ApiVersion, CommitRequest, GetRequest, Mutation, Op, PrewriteRequest};
    use test_cloud_server::keyspace::CreateKeyspaceOptions;

    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, conf| {
        conf.storage.api_version = 3;
    });
    cluster.wait_region_replicated(&[], 1);
    let manager = cluster.keyspace_manager();
    let first_id = manager.new_keyspace_id(1);
    let second_id = manager.new_keyspace_id(1);
    manager.create_keyspaces(
        &[first_id, second_id],
        vec!["first-keyspace".to_owned(), "second-keyspace".to_owned()],
        &CreateKeyspaceOptions::default(),
        None,
    );
    let user_key = b"format-marker";
    let route = |keyspace_id| {
        let (mut physical_key, _) =
            ActiveLayout::keyspace_range(KeyspaceIdentity::from_keyspace_id(keyspace_id).unwrap());
        physical_key.extend_from_slice(user_key);
        let mut locator = cluster.new_client();
        let region_id = locator.get_region_id(&physical_key);
        let mut ctx = locator.new_rpc_ctx(region_id, &physical_key).unwrap();
        ctx.set_api_version(ApiVersion::V3);
        ctx.mut_keyspace_identity().set_namespace_id(7);
        ctx.mut_keyspace_identity().set_keyspace_id(keyspace_id);
        let rpc = locator.get_kv_client(ctx.get_peer().get_store_id());
        (rpc, ctx)
    };
    let timestamps = cluster.new_client();
    let read = |keyspace_id| {
        let (rpc, ctx) = route(keyspace_id);
        let mut req = GetRequest::default();
        req.set_context(ctx);
        req.set_key(user_key.to_vec());
        req.set_version(timestamps.get_ts().into_inner());
        rpc.kv_get(&req).unwrap()
    };

    // Both reads and writes must return a retryable error while the physical
    // parent still spans keyspaces, even though their metadata already exists.
    let response = read(first_id);
    assert!(
        response.get_region_error().has_region_not_initialized(),
        "{:?}",
        response
    );
    let (rpc, ctx) = route(first_id);
    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(user_key.to_vec());
    mutation.set_value(b"first-keyspace-format".to_vec());
    let mut prewrite = PrewriteRequest::default();
    prewrite.set_context(ctx);
    prewrite.set_mutations(vec![mutation].into());
    prewrite.set_primary_lock(user_key.to_vec());
    prewrite.set_start_version(timestamps.get_ts().into_inner());
    prewrite.set_lock_ttl(3000);
    prewrite.set_txn_size(1);
    let response = rpc.kv_prewrite(&prewrite).unwrap();
    assert!(
        response.get_region_error().has_region_not_initialized(),
        "{:?}",
        response
    );

    let mut splitter = cluster.new_client();
    splitter.split_keyspaces([first_id, second_id]);
    assert!(test_cloud_server::try_wait(
        || !read(first_id).has_region_error(),
        10
    ));
    let response = read(first_id);
    assert!(!response.has_error(), "{:?}", response);
    assert!(
        response.get_not_found(),
        "rejected prewrite must not persist: {:?}",
        response
    );

    // Retry the transaction through the same public API after physical split.
    let (rpc, ctx) = route(first_id);
    prewrite.set_context(ctx.clone());
    let start_ts = timestamps.get_ts().into_inner();
    prewrite.set_start_version(start_ts);
    // Raft metadata and the writable shard become ready asynchronously. Retry
    // only the admission error; every other region or transaction error fails.
    assert!(
        test_cloud_server::try_wait(
            || {
                let response = rpc.kv_prewrite(&prewrite).unwrap();
                if response.get_region_error().has_region_not_initialized() {
                    return false;
                }
                assert!(!response.has_region_error(), "{:?}", response);
                assert!(response.get_errors().is_empty(), "{:?}", response);
                true
            },
            10,
        ),
        "split keyspace must become writable"
    );
    let mut commit = CommitRequest::default();
    commit.set_context(ctx);
    commit.set_keys(vec![user_key.to_vec()].into());
    commit.set_start_version(start_ts);
    commit.set_commit_version(timestamps.get_ts().into_inner());
    let response = rpc.kv_commit(&commit).unwrap();
    assert!(!response.has_region_error(), "{:?}", response);
    assert!(!response.has_error(), "{:?}", response);
    let first = read(first_id);
    assert!(
        !first.has_region_error() && !first.has_error(),
        "{:?}",
        first
    );
    assert_eq!(first.get_value(), b"first-keyspace-format");
    let second = read(second_id);
    assert!(
        !second.has_region_error() && !second.has_error(),
        "{:?}",
        second
    );
    assert!(second.get_not_found(), "{:?}", second);
    cluster.stop();
}
