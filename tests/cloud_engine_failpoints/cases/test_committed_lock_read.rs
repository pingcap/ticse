// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use futures::{SinkExt, StreamExt, executor::block_on};
use grpcio::WriteFlags;
use kvproto::{
    kvrpcpb::{BatchGetRequest, GetRequest, Op},
    tikvpb::{BatchCommandsRequest, BatchCommandsRequestRequest},
};
use test_cloud_server::{ServerCluster, client::TxnMutations, util::Mutation};
use txn_types::LockType;

use super::{FailpointGuard, alloc_node_id_vec, i_to_key};

// Read the exported counters, including lazy registration on the first hint.
// The failpoint test runner serializes tests, so exact deltas are
// deterministic.
fn committed_lock_read_counts() -> [u64; 5] {
    let metrics = tikv_util::metrics::dump(false);
    ["put", "delete", "fallback", "unmatched_lock", "error"].map(|result| {
        let prefix = format!("tikv_storage_committed_lock_read_total{{result=\"{result}\"}} ");
        metrics
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .map(|value| value.parse().unwrap())
            .unwrap_or(0)
    })
}

#[test]
fn test_get_and_batch_get_read_committed_secondary_without_resolving() {
    let _failpoint_guard = FailpointGuard::new().cfg("force_batch_get_command", "return");
    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, config| {
        config.server.enable_request_batch = true;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let primary_key = i_to_key(1);
    let key = i_to_key(2);
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&key).unwrap();
    client.split_keyspace(keyspace_id);

    for value in [Some(b"new".to_vec()), Some(vec![b'x'; 4096]), None] {
        let primary = Mutation {
            key: primary_key.clone().into(),
            value: b"primary".to_vec().into(),
            op: Op::Put,
            ..Default::default()
        };
        let secondary = Mutation {
            key: key.clone().into(),
            value: value.clone().unwrap_or_default().into(),
            op: if value.is_some() { Op::Put } else { Op::Del },
            ..Default::default()
        };
        let start_ts = client.get_ts();
        client
            .kv_prewrite(
                primary_key.clone().into(),
                None,
                TxnMutations::from_normal(vec![primary.clone(), secondary.clone()]),
                start_ts,
            )
            .unwrap();
        // Commit the primary only, leaving the secondary's value in LOCK_CF.
        let commit_ts = client.get_ts();
        let commit_ts = client
            .kv_commit(
                TxnMutations::from_normal(vec![primary]),
                start_ts,
                commit_ts,
                false,
            )
            .unwrap();
        let read_ts = client.get_ts();
        let region = client.get_region_by_key(&key);
        let mut ctx = client.new_rpc_ctx(region.id, &key).unwrap();
        let rpc = client.get_kv_client(ctx.get_peer().get_store_id());
        let mut get = GetRequest::default();
        get.set_context(ctx.clone());
        get.set_key(key.clone());
        get.set_version(read_ts.into_inner());
        let mut expected_counts = committed_lock_read_counts();
        let response = rpc.kv_get(&get).unwrap();
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(response.get_error().has_locked(), "{:?}", response);
        assert_eq!(committed_lock_read_counts(), expected_counts);

        // A hint for another transaction still returns this lock and is counted.
        ctx.set_committed_locks(vec![start_ts.into_inner() - 1]);
        get.set_context(ctx.clone());
        let response = rpc.kv_get(&get).unwrap();
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(response.get_error().has_locked(), "{:?}", response);
        expected_counts[3] += 1;
        assert_eq!(committed_lock_read_counts(), expected_counts);

        ctx.set_committed_locks(vec![start_ts.into_inner()]);
        get.set_context(ctx.clone());
        let response = rpc.kv_get(&get).unwrap();
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(!response.has_error(), "{:?}", response);
        assert_eq!(response.get_not_found(), value.is_none());
        assert_eq!(response.get_value(), value.as_deref().unwrap_or_default());

        // BatchCommands Get has a separate storage entry point from kv_get.
        let (mut sender, mut receiver) = rpc.batch_commands().unwrap();
        let mut command = BatchCommandsRequestRequest::default();
        command.set_get(get.clone());
        let mut request = BatchCommandsRequest::default();
        request.mut_request_ids().push(1);
        request.mut_requests().push(command);
        block_on(sender.send((request, WriteFlags::default()))).unwrap();
        let response = block_on(receiver.next()).unwrap().unwrap();
        assert_eq!(response.get_request_ids(), &[1]);
        assert_eq!(response.get_responses().len(), 1);
        assert!(response.get_responses()[0].has_get());
        let response = response.get_responses()[0].get_get();
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(!response.has_error(), "{:?}", response);
        assert_eq!(response.get_not_found(), value.is_none());
        assert_eq!(response.get_value(), value.as_deref().unwrap_or_default());
        block_on(sender.close()).unwrap();

        let mut batch = BatchGetRequest::default();
        batch.set_context(ctx);
        batch.set_keys(vec![key.clone()].into());
        batch.set_version(read_ts.into_inner());
        let response = rpc.kv_batch_get(&batch).unwrap();
        assert!(!response.has_region_error(), "{:?}", response);
        if let Some(value) = &value {
            assert_eq!(response.get_pairs().len(), 1, "{:?}", response);
            assert!(!response.get_pairs()[0].has_error(), "{:?}", response);
            assert_eq!(response.get_pairs()[0].get_value(), value);
        } else {
            assert!(response.get_pairs().is_empty(), "{:?}", response);
        }

        // All three RPC paths count one point-key access, including Delete.
        expected_counts[usize::from(value.is_none())] += 3;
        assert_eq!(committed_lock_read_counts(), expected_counts);

        // Reads leave the lock intact; the ordinary commit path still cleans it.
        client.must_locked_with_properties(
            &key,
            &primary_key,
            start_ts,
            if value.is_some() {
                LockType::Put
            } else {
                LockType::Delete
            },
        );
        client
            .kv_commit(
                TxnMutations::from_normal(vec![secondary]),
                start_ts,
                commit_ts,
                false,
            )
            .unwrap();
        // The same hint remains valid after physical cleanup; reads now use
        // the ordinary committed version instead of the lock value.
        let response = rpc.kv_get(&get).unwrap();
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(!response.has_error(), "{:?}", response);
        assert_eq!(response.get_not_found(), value.is_none());
        assert_eq!(response.get_value(), value.as_deref().unwrap_or_default());
        expected_counts[2] += 1;
        assert_eq!(committed_lock_read_counts(), expected_counts);
    }
    cluster.stop();
}
