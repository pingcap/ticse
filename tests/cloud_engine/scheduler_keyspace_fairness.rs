// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::kvrpcpb::{CommitRequest, GetRequest, Mutation, Op, PrewriteRequest};
use test_cloud_server::{ServerCluster, alloc_node_id_vec, try_wait};

use crate::generate_keyspace_key;

#[test]
fn test_scheduler_keyspace_fairness_preserves_batch_transaction_results() {
    // Exercise queue-only and cooperative scheduling with one foreground worker.
    // Read-pool fairness is not needed for either mode.
    for (index, (slice, metrics)) in [(0, false), (0, true), (100, false), (100, true)]
        .iter()
        .copied()
        .enumerate()
    {
        let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, cfg| {
            cfg.storage.use_separated_scheduler_pool = true;
            cfg.storage.scheduler_use_tokio = false;
            cfg.storage.scheduler_enable_yatp_keyspace_metrics = metrics;
            cfg.storage.scheduler_worker_pool_size = 1;
            cfg.storage.scheduler_keyspace_fairness.enabled = true;
            cfg.storage.scheduler_keyspace_fairness.max_time_slice_us = slice;
            cfg.storage.enable_async_apply_prewrite = true;
            cfg.pessimistic_txn.pipelined = true;
            cfg.pessimistic_txn.in_memory = Some(false);
        });
        cluster.wait_region_replicated(&[], 1);
        let mut client = cluster.new_client();
        for tenant in 0..2 {
            let keyspace = 8_200_000 + index as u32 * 2 + tenant;
            client.split_keyspace(keyspace);
            let gen_key = generate_keyspace_key(keyspace);

            // Client helpers verify all values after optimistic prewrite/commit.
            client.put_kv(0..256, &gen_key, |_| b"initial".to_vec());
            let keys: Vec<_> = (0..256).map(&gen_key).collect();
            let start_ts = client.get_ts();
            let (_, errors) = client
                .kv_pessimistic_lock(
                    keys[0].clone().into(),
                    keys.iter().cloned().map(Into::into).collect(),
                    start_ts,
                    5000,
                    start_ts,
                    None,
                )
                .unwrap();
            assert!(errors.is_empty(), "{:?}", errors);

            // Pessimistic 2PC, async commit and 1PC all cross key checkpoints.
            for protocol in 0..3 {
                let keys: Vec<_> = (protocol * 256..(protocol + 1) * 256)
                    .map(&gen_key)
                    .collect();
                let region = client.get_region_id(&keys[0]);
                let context = client.new_rpc_ctx(region, &keys[0]).unwrap();
                assert_eq!(context.get_keyspace_id(), 0); // Normalize from API V2 keys.
                let kv_client = client.get_kv_client(context.get_peer().get_store_id());
                let ts = if protocol == 0 {
                    start_ts
                } else {
                    client.get_ts()
                };
                let mut request = PrewriteRequest {
                    start_version: ts.into_inner(),
                    primary_lock: keys[0].clone(),
                    lock_ttl: 5000,
                    txn_size: keys.len() as u64,
                    use_async_commit: protocol == 1,
                    try_one_pc: protocol == 2,
                    ..Default::default()
                };
                request.set_context(context.clone());
                request.mutations = keys
                    .iter()
                    .map(|key| Mutation {
                        op: Op::Put,
                        key: key.clone(),
                        value: b"updated".to_vec(),
                        ..Default::default()
                    })
                    .collect();
                if protocol == 0 {
                    request.for_update_ts = ts.into_inner();
                    request.pessimistic_actions = vec![
                            kvproto::kvrpcpb::PrewriteRequestPessimisticAction::DoPessimisticCheck;
                            keys.len()
                        ];
                } else if protocol == 1 {
                    request.set_secondaries(keys[1..].to_vec().into());
                }
                let response = kv_client.kv_prewrite(&request).unwrap();
                assert!(!response.has_region_error(), "{:?}", response);
                assert!(response.get_errors().is_empty(), "{:?}", response);
                let commit_ts = if protocol == 2 {
                    assert!(
                        response.get_one_pc_commit_ts() > ts.into_inner(),
                        "{:?}",
                        response
                    );
                    response.get_one_pc_commit_ts()
                } else {
                    if protocol == 1 {
                        assert!(response.get_min_commit_ts() > 0, "{:?}", response);
                    }
                    let commit_ts = client
                        .get_ts()
                        .into_inner()
                        .max(response.get_min_commit_ts());
                    let mut commit = CommitRequest {
                        start_version: ts.into_inner(),
                        commit_version: commit_ts,
                        keys: keys.clone().into(),
                        use_async_commit: protocol == 1,
                        ..Default::default()
                    };
                    commit.set_context(context.clone());
                    let response = kv_client.kv_commit(&commit).unwrap();
                    assert!(!response.has_region_error(), "{:?}", response);
                    assert!(!response.has_error(), "{:?}", response);
                    commit_ts
                };
                for key in keys {
                    let mut get = GetRequest {
                        key,
                        version: commit_ts,
                        ..Default::default()
                    };
                    get.set_context(context.clone());
                    // Async-apply 1PC responds at commit before its in-memory
                    // locks are removed. Its scheduler future must keep making
                    // progress after that early response until apply finishes.
                    assert!(
                        try_wait(
                            || {
                                let response = kv_client.kv_get(&get).unwrap();
                                assert!(!response.has_region_error(), "{:?}", response);
                                if response.has_error() {
                                    assert!(response.get_error().has_locked(), "{:?}", response);
                                    return false;
                                }
                                assert_eq!(response.get_value(), b"updated");
                                true
                            },
                            5
                        ),
                        "write did not become visible after commit"
                    );
                }
            }
        }
    }
}
