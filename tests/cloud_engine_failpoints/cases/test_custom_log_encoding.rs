// Copyright 2026 PingCAP, Inc.

use std::time::Duration;

use grpcio::CallOption;
use kvproto::kvrpcpb::*;
use test_cloud_server::ServerCluster;
use txn_types::TimeStamp;

use super::{FailpointGuard, alloc_node_id_vec, i_to_key};

#[test]
fn test_custom_log_error_through_scheduler_allows_retry() {
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, cfg| {
        cfg.pessimistic_txn.pipelined = false;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    client.split_keyspace(api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap());
    let node = cluster.get_nodes()[0];
    let raft = cluster.get_rfengine(node);

    // Exercise ordinary and async-commit prewrite guards, as well as a
    // persisted pessimistic lock that must survive the failed replacement.
    for mode in 0..3 {
        let key = i_to_key(mode + 1);
        let start = client.get_ts();
        if mode == 2 {
            let (_, errors) = client
                .kv_pessimistic_lock(
                    key.clone().into(),
                    vec![key.clone().into()],
                    start,
                    3000,
                    start,
                    None,
                )
                .unwrap();
            assert!(errors.is_empty(), "{:?}", errors);
        }
        let region = client.get_region_by_key(&key);
        let ctx = client.new_rpc_ctx(region.id, &key).unwrap();
        let rpc = client.get_kv_client(ctx.get_peer().get_store_id());
        let before = raft.get_last_index(ctx.get_peer().id);
        let mut mutation = Mutation::default();
        mutation.set_key(key.clone());
        mutation.set_op(Op::Put);
        mutation.set_value(vec![42; 512]);
        let mut prewrite = PrewriteRequest::default();
        prewrite.set_context(ctx.clone());
        prewrite.set_start_version(start.into_inner());
        prewrite.set_primary_lock(key.clone());
        prewrite.set_lock_ttl(3000);
        prewrite.set_min_commit_ts(start.next().into_inner());
        prewrite.set_mutations(vec![mutation].into());
        prewrite.set_use_async_commit(mode == 1);
        if mode == 2 {
            prewrite.set_for_update_ts(start.into_inner());
            prewrite.set_pessimistic_actions(vec![
                PrewriteRequestPessimisticAction::DoPessimisticCheck,
            ]);
        }

        let guard = FailpointGuard::new().cfg("custom_log_encode_error", "return");
        let resp = rpc
            .kv_prewrite_opt(
                &prewrite,
                CallOption::default().timeout(Duration::from_secs(10)),
            )
            .unwrap();
        assert!(!resp.has_region_error(), "{:?}", resp);
        assert_eq!(resp.get_errors().len(), 1, "{:?}", resp);
        assert!(
            resp.get_errors()[0]
                .get_abort()
                .contains("injected encoding error"),
            "{:?}",
            resp
        );
        assert_eq!(resp.get_one_pc_commit_ts(), 0);
        assert_eq!(raft.get_last_index(ctx.get_peer().id), before);
        drop(guard);
        let info = client.kv_get_mvcc_by_key(&key).unwrap();
        if mode == 2 {
            assert_eq!(info.unwrap().get_lock().get_type(), Op::PessimisticLock);
        } else {
            assert!(info.is_none_or(|i| !i.has_lock() && i.get_writes().is_empty()));
        }
        // A synchronous same-key retry also checks latch and key-guard release.
        let resp = rpc
            .kv_prewrite_opt(
                &prewrite,
                CallOption::default().timeout(Duration::from_secs(10)),
            )
            .unwrap();
        assert!(
            !resp.has_region_error() && resp.get_errors().is_empty(),
            "{:?}",
            resp
        );
        let commit_ts = client.get_ts().into_inner().max(resp.get_min_commit_ts());
        let mut commit = CommitRequest::default();
        commit.set_context(ctx.clone());
        commit.set_start_version(start.into_inner());
        commit.set_commit_version(commit_ts);
        commit.set_keys(vec![key.clone()].into());
        let before = raft.get_last_index(ctx.get_peer().id);
        let guard = FailpointGuard::new().cfg("custom_log_encode_error", "return");
        let resp = rpc
            .kv_commit_opt(
                &commit,
                CallOption::default().timeout(Duration::from_secs(10)),
            )
            .unwrap();
        assert!(!resp.has_region_error(), "{:?}", resp);
        assert!(
            resp.get_error()
                .get_abort()
                .contains("injected encoding error"),
            "{:?}",
            resp
        );
        assert_eq!(raft.get_last_index(ctx.get_peer().id), before);
        drop(guard);
        let info = client.kv_get_mvcc_by_key(&key).unwrap().unwrap();
        assert!(info.has_lock());
        assert_eq!(info.get_lock().get_short_value(), &[42; 512]);
        assert!(info.get_writes().is_empty());
        let status = client
            .kv_check_txn_status(
                &key,
                start,
                TimeStamp::zero(),
                start,
                true,
                false,
                false,
                false,
            )
            .unwrap();
        assert!(
            !status.has_error() && status.get_commit_version() == 0,
            "{:?}",
            status
        );
        let resp = rpc
            .kv_commit_opt(
                &commit,
                CallOption::default().timeout(Duration::from_secs(10)),
            )
            .unwrap();
        assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
        let mut get = GetRequest::default();
        get.set_context(ctx);
        get.set_key(key.clone());
        get.set_version(commit_ts + 1);
        let resp = rpc.kv_get(&get).unwrap();
        assert!(!resp.has_region_error() && !resp.has_error(), "{:?}", resp);
        assert_eq!(resp.get_value(), &[42; 512]);
        assert!(!client.kv_get_mvcc_by_key(&key).unwrap().unwrap().has_lock());
    }
}
