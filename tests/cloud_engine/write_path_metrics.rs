// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use futures::{SinkExt, StreamExt, executor::block_on};
use grpcio::WriteFlags;
use kvproto::{
    kvrpcpb::{Mutation, Op, PrewriteRequest},
    tikvpb::{BatchCommandsRequest, BatchCommandsRequestRequest},
};
use test_cloud_server::{ServerCluster, alloc_node_id_vec, try_wait};
use tikv_util::metrics::dump;

use crate::generate_keyspace_key;

fn has_stage(metrics: &str, keyspace: u32, kind: &str, stage: &str) -> bool {
    metrics.lines().any(|line| {
        line.starts_with("tikv_write_path_duration_seconds_count{")
            && line.contains(&format!("keyspace_id=\"{keyspace}\""))
            && line.contains(&format!("type=\"{kind}\""))
            && line.contains(&format!("stage=\"{stage}\""))
            && line.rsplit_once(' ').unwrap().1.parse::<u64>().unwrap() > 0
    })
}

#[test]
fn test_write_path_metrics_preserve_keyspaces_without_waterfall() {
    // Separate Tokio, regular/fair YATP, and the shared read-pool scheduler.
    for (index, (separated, tokio, fair)) in [
        (true, true, false),
        (true, false, false),
        (false, false, false),
        (true, false, true),
    ]
    .iter()
    .copied()
    .enumerate()
    {
        let keyspaces = [8_100_000 + index as u32 * 3, 8_100_001 + index as u32 * 3];
        let excluded = keyspaces[1] + 1;
        let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, cfg| {
            cfg.storage.write_path_metrics_keyspaces = keyspaces.to_vec();
            cfg.storage.use_separated_scheduler_pool = separated;
            cfg.storage.scheduler_use_tokio = tokio;
            cfg.storage.scheduler_keyspace_fairness.enabled = fair;
            cfg.raft_store.waterfall_metrics = false;
            cfg.pessimistic_txn.pipelined = true;
            cfg.pessimistic_txn.in_memory = false;
        });
        cluster.wait_region_replicated(&[], 1);
        let mut client = cluster.new_client();
        for keyspace in keyspaces.iter().copied().chain(std::iter::once(excluded)) {
            client.split_keyspace(keyspace);
            // This client leaves Context.keyspace_id at zero. Attribution must
            // follow the API V2 keys, as the scheduler's latch path does.
            client.put_kv(0..1, generate_keyspace_key(keyspace), |_| b"value".to_vec());
            let key = generate_keyspace_key(keyspace)(1);
            let ts = client.get_ts();
            let (_, errors) = client
                .kv_pessimistic_lock(key.clone().into(), vec![key.into()], ts, 5000, ts, None)
                .unwrap();
            assert!(errors.is_empty(), "{:?}", errors);
        }

        // One BatchCommands envelope carries two tenants. Its per-command RPC
        // and response-queue observers must retain their respective labels.
        let mut batch = BatchCommandsRequest::default();
        let mut store_id = None;
        for (index, keyspace) in keyspaces.iter().copied().enumerate() {
            let key = generate_keyspace_key(keyspace)(2);
            let region_id = client.get_region_id(&key);
            let context = client.new_rpc_ctx(region_id, &key).unwrap();
            assert_eq!(context.get_keyspace_id(), 0);
            let peer_store = context.get_peer().get_store_id();
            assert_eq!(*store_id.get_or_insert(peer_store), peer_store);
            let mut mutation = Mutation::default();
            mutation.set_op(Op::Put);
            mutation.set_key(key.clone());
            mutation.set_value(b"batch".to_vec());
            let mut request = PrewriteRequest::default();
            request.set_context(context);
            request.set_start_version(client.get_ts().into_inner());
            request.set_primary_lock(key);
            request.set_lock_ttl(5000);
            request.mut_mutations().push(mutation);
            let mut command = BatchCommandsRequestRequest::default();
            command.set_prewrite(request);
            batch.mut_request_ids().push(index as u64);
            batch.mut_requests().push(command);
        }
        let kv_client = client.get_kv_client(store_id.unwrap());
        let (mut sender, mut receiver) = kv_client.batch_commands().unwrap();
        block_on(sender.send((batch, WriteFlags::default()))).unwrap();
        let mut responses = 0;
        while responses < keyspaces.len() {
            let response = block_on(receiver.next()).unwrap().unwrap();
            for command in response.get_responses() {
                assert!(command.has_prewrite());
                let prewrite = command.get_prewrite();
                assert!(!prewrite.has_region_error(), "{:?}", prewrite);
                assert!(prewrite.get_errors().is_empty(), "{:?}", prewrite);
                responses += 1;
            }
        }
        block_on(sender.close()).unwrap();

        // Pipelined lock RPCs may complete before IO/apply. Check the eventual
        // samples, without requiring the RPC tracker to remain alive.
        let complete = try_wait(
            || {
                let metrics = dump(false);
                keyspaces.iter().all(|&ks| {
                    ["pessimistic_lock", "prewrite", "commit"]
                        .iter()
                        .all(|kind| {
                            [
                                "rpc",
                                "scheduler_first_poll",
                                "scheduler_poll_wall",
                                "scheduler_poll_cpu",
                                "latch",
                                "snapshot",
                                "prepare",
                                "encode_wall",
                                "encode_cpu",
                                "raft_channel",
                                "raft_dispatch",
                                "raft_queue",
                                "propose_wall",
                                "propose_cpu",
                                "raft_to_io",
                                "io_queue",
                                "io_batch",
                                "persist",
                                "apply_queue",
                                "apply_finish",
                            ]
                            .iter()
                            .all(|stage| has_stage(&metrics, ks, kind, stage))
                        })
                        && has_stage(&metrics, ks, "prewrite", "response_queue")
                })
            },
            10,
        );
        let metrics = dump(false);
        let write_metrics = metrics
            .lines()
            .filter(|line| line.starts_with("tikv_write_path_") && !line.contains("_bucket{"))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            complete,
            "missing write stages for scheduler {}/{}:\n{}",
            separated, tokio, write_metrics
        );
        assert!(!write_metrics.contains(&format!("keyspace_id=\"{excluded}\"")));
    }
}
