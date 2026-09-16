// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::time::Duration;

use futures::executor::block_on;
use kvengine::RESTORE_TASK_ID_KEY;
use pd_client::PdClient;
use test_cloud_server::{alloc_node_id_vec, must_wait};

use super::classic_restore_retry_util::*;

#[test]
fn test_restore_empty_output_does_not_record_task() {
    let (mut cluster, nodes, mut worker) = cluster_with_worker(1);
    let (client, request) = restore_request(&cluster, b"a", 1);
    let region_id = request.get_context().get_region_id();
    let shard = cluster.get_kvengine(nodes[0]).get_shard(region_id).unwrap();
    let empty = rfstore::store::classic_restore::worker_protocol::PrepareTaskResult {
        outputs: vec![],
        max_ts: 0,
    };

    // Empty output succeeds for both old and identified requests without
    // installing files or recording a task identity.
    let mut empty_request = request.clone();
    let sequence = shard.get_meta_sequence();
    for task_id in [Vec::new(), vec![2; 32]] {
        empty_request.set_restore_task_id(task_id);
        restore_output(&mut worker, &client, &empty_request, &empty);
        assert!(shard.get_property(RESTORE_TASK_ID_KEY).is_none());
        assert_eq!(shard.get_meta_sequence(), sequence);
    }
    assert_versions(&cluster, &nodes, region_id, &[]);

    // An empty result from a later task must not replace the identity of
    // previously ingested files, including when the empty request is retried.
    let first = build_output(&cluster, &request, &[b"a"]);
    restore_output(&mut worker, &client, &request, &first);
    let sequence = shard.get_meta_sequence();
    for _ in 0..2 {
        restore_output(&mut worker, &client, &empty_request, &empty);
        assert_eq!(
            shard.get_property(RESTORE_TASK_ID_KEY).unwrap().as_ref(),
            &[1; 32]
        );
        assert_eq!(shard.get_meta_sequence(), sequence);
    }
    let duplicate = build_output(&cluster, &request, &[b"a"]);
    restore_output(&mut worker, &client, &request, &duplicate);
    assert!(
        !shard
            .get_all_sst_files()
            .contains(&duplicate.outputs[0].file_id)
    );
    assert_versions(&cluster, &nodes, region_id, &[b"a"]);
    worker.assert_request_count(6);
    drop(shard);
    cluster.stop();
}

#[test]
fn test_restore_task_retry_keeps_one_file_and_survives_restart() {
    let (mut cluster, nodes, mut worker) = cluster_with_worker(1);
    let (client, request) = restore_request(&cluster, b"a", 1);
    let region_id = request.get_context().get_region_id();
    let first = build_output(&cluster, &request, &[b"a", b"b"]);

    // Rejected routing must not reserve an otherwise valid task identity.
    let mut stale = request.clone();
    let stale_version = stale.get_context().get_region_epoch().get_version() - 1;
    stale
        .mut_context()
        .mut_region_epoch()
        .set_version(stale_version);
    let response = block_on(start_restore(&client, &stale)).unwrap();
    assert!(response.get_error().has_epoch_not_match(), "{:?}", response);
    worker.assert_request_count(0);
    restore_output(&mut worker, &client, &request, &first);

    // Identical logical work has a fresh physical SST on every Worker execution.
    let duplicate = build_output(&cluster, &request, &[b"a", b"b"]);
    assert_ne!(first.outputs[0].file_id, duplicate.outputs[0].file_id);
    restore_output(&mut worker, &client, &request, &duplicate);
    let engine = cluster.get_kvengine(nodes[0]);
    let shard = engine.get_shard(region_id).unwrap();
    assert!(
        shard
            .get_all_sst_files()
            .contains(&first.outputs[0].file_id)
    );
    assert!(
        !shard
            .get_all_sst_files()
            .contains(&duplicate.outputs[0].file_id)
    );
    assert_versions(&cluster, &nodes, region_id, &[b"a", b"b"]);
    drop(shard);
    drop(engine);

    // A different task with disjoint data is accepted normally and becomes the
    // latest identity. This contract does not retain a history of older tasks.
    let mut next = request.clone();
    next.set_restore_task_id(vec![2; 32]);
    let different = build_output(&cluster, &next, &[b"c"]);
    restore_output(&mut worker, &client, &next, &different);
    assert_versions(&cluster, &nodes, region_id, &[b"a", b"b", b"c"]);

    cluster.restart_node(nodes[0], Duration::ZERO, false, |_, _| {});
    cluster.wait_region_replicated(&raw_key(b"a"), 1);
    cluster
        .get_kvengine(nodes[0])
        .comp_client
        .add_remote_compactor(worker.address.clone());
    let (client, resumed) = restore_request(&cluster, b"a", 2);
    let shard = cluster.get_kvengine(nodes[0]).get_shard(region_id).unwrap();
    assert_eq!(
        shard.get_property(RESTORE_TASK_ID_KEY).unwrap().as_ref(),
        &[2; 32]
    );
    let duplicate_after_restart = build_output(&cluster, &resumed, &[b"c"]);
    restore_output(&mut worker, &client, &resumed, &duplicate_after_restart);
    assert!(
        !shard
            .get_all_sst_files()
            .contains(&duplicate_after_restart.outputs[0].file_id)
    );
    assert_versions(&cluster, &nodes, region_id, &[b"a", b"b", b"c"]);
    drop(shard);
    cluster.stop();
}

#[test]
fn test_restore_task_concurrent_fresh_outputs_accepts_only_one() {
    let (mut cluster, nodes, mut worker) = cluster_with_worker(3);
    let (client, request) = restore_request(&cluster, b"a", 3);
    let region_id = request.get_context().get_region_id();
    let output_a = build_output(&cluster, &request, &[b"a", b"z"]);
    let output_b = build_output(&cluster, &request, &[b"a", b"z"]);
    let mut rpc_a = start_restore(&client, &request);
    let reply_a = worker.next_request(&mut rpc_a);
    let mut rpc_b = start_restore(&client, &request);
    let reply_b = worker.next_request(&mut rpc_b);
    reply_output(reply_a, &output_a);
    reply_output(reply_b, &output_b);
    for response in [block_on(rpc_a).unwrap(), block_on(rpc_b).unwrap()] {
        assert!(!response.has_error(), "{:?}", response);
    }
    assert_versions(&cluster, &nodes, region_id, &[b"a", b"z"]);
    let mut winning_file = None;
    for node in &nodes {
        let engine = cluster.get_kvengine(*node);
        must_wait(
            || {
                engine
                    .get_shard(region_id)
                    .is_some_and(|shard| shard.get_property(RESTORE_TASK_ID_KEY).is_some())
            },
            30,
            || format!("node {node} has not applied restore"),
        );
        let files = engine.get_shard(region_id).unwrap().get_all_sst_files();
        let accepted = [output_a.outputs[0].file_id, output_b.outputs[0].file_id]
            .iter()
            .filter(|id| files.contains(id))
            .count();
        assert_eq!(accepted, 1, "node {node}: {files:?}");
        let winner = [output_a.outputs[0].file_id, output_b.outputs[0].file_id]
            .iter()
            .copied()
            .find(|id| files.contains(id))
            .unwrap();
        assert_eq!(
            *winning_file.get_or_insert(winner),
            winner,
            "replicas accepted different physical outputs"
        );
    }
    worker.assert_request_count(2);

    // Remove the mocked Prepare endpoint so real major compaction runs locally.
    // Waiting for the accepted SST to disappear proves that compaction applied.
    for node in &nodes {
        let engine = cluster.get_kvengine(*node);
        engine
            .comp_client
            .delete_remote_compactor(&engine.comp_client.get_remote_compactor());
    }
    let dfs = cluster.get_dfs().unwrap();
    for store in cluster.get_pd_client().get_all_stores(true).unwrap() {
        dfs.get_runtime()
            .block_on(test_cloud_server::util::request_major_compact_on_store(
                &store,
                &format!("major_compact=true&region_id={region_id}"),
                false,
            ));
    }
    for node in &nodes {
        let engine = cluster.get_kvengine(*node);
        must_wait(
            || {
                !engine
                    .get_shard(region_id)
                    .unwrap()
                    .get_all_sst_files()
                    .contains(&winning_file.unwrap())
            },
            30,
            || format!("node {node} did not apply major compaction"),
        );
    }
    assert_versions(&cluster, &nodes, region_id, &[b"a", b"z"]);
    for node in &nodes {
        let engine = cluster.get_kvengine(*node);
        assert_eq!(
            engine
                .get_shard(region_id)
                .unwrap()
                .get_property(RESTORE_TASK_ID_KEY)
                .unwrap()
                .as_ref(),
            &[3; 32]
        );
        engine
            .comp_client
            .add_remote_compactor(worker.address.clone());
    }
    let (client, request) = restore_request(&cluster, b"a", 3);
    let after_compaction = build_output(&cluster, &request, &[b"a", b"z"]);
    restore_output(&mut worker, &client, &request, &after_compaction);
    assert_versions(&cluster, &nodes, region_id, &[b"a", b"z"]);
    for node in &nodes {
        assert!(
            !cluster
                .get_kvengine(*node)
                .get_shard(region_id)
                .unwrap()
                .get_all_sst_files()
                .contains(&after_compaction.outputs[0].file_id)
        );
    }
    worker.assert_request_count(3);
    cluster.stop();
}

#[test]
fn test_restore_task_split_inherits_only_applied_parent_work() {
    for applied_before_split in [false, true] {
        let (mut cluster, nodes, mut worker) = cluster_with_worker(1);
        let (client, request) = restore_request(&cluster, b"a", 4);
        let output = build_output(&cluster, &request, &[b"a", b"z"]);
        let mut parent_rpc = start_restore(&client, &request);
        let parent_reply = worker.next_request(&mut parent_rpc);
        if applied_before_split {
            reply_output(parent_reply, &output);
            let response = block_on(parent_rpc).unwrap();
            assert!(!response.has_error(), "{:?}", response);
            cluster.new_client().try_split(&raw_key(b"m"), 30).unwrap();
        } else {
            cluster.new_client().try_split(&raw_key(b"m"), 30).unwrap();
            // The new shard version must finish initial flush before the old
            // request reaches epoch validation at proposal admission.
            let _ = restore_request(&cluster, b"a", 4);
            let _ = restore_request(&cluster, b"z", 4);
            reply_output(parent_reply, &output);
            let response = block_on(parent_rpc).unwrap();
            assert!(response.get_error().has_epoch_not_match(), "{:?}", response);
        }

        for key in [b"a".as_slice(), b"z".as_slice()] {
            let (child_client, child_request) = restore_request(&cluster, key, 4);
            let region_id = child_request.get_context().get_region_id();
            let engine = cluster.get_kvengine(nodes[0]);
            let shard = engine.get_shard(region_id).unwrap();
            assert_eq!(
                shard.get_property(RESTORE_TASK_ID_KEY).is_some(),
                applied_before_split
            );
            let retry = build_output(&cluster, &child_request, &[key]);
            restore_output(&mut worker, &child_client, &child_request, &retry);
            assert_eq!(
                shard
                    .get_all_sst_files()
                    .contains(&retry.outputs[0].file_id),
                !applied_before_split
            );
            assert_versions(&cluster, &nodes, region_id, &[key]);
        }
        cluster.stop();
    }
}

#[test]
fn test_restore_task_snapshot_after_log_gc_keeps_deduplication() {
    let (mut cluster, mut nodes, mut worker) = cluster_with_worker(1);
    let pd = cluster.get_pd_client();
    pd.disable_default_operator();
    let (client, request) = restore_request(&cluster, b"a", 7);
    let region_id = request.get_context().get_region_id();
    let peer_id = request.get_context().get_peer().get_id();
    let first = build_output(&cluster, &request, &[b"a"]);
    restore_output(&mut worker, &client, &request, &first);
    let accepted_index = cluster
        .get_kvengine(nodes[0])
        .get_shard(region_id)
        .unwrap()
        .get_meta_sequence();
    let raft = cluster.get_rfengine(nodes[0]);
    must_wait(
        || {
            raft.get_truncated_index(peer_id)
                .is_some_and(|index| index >= accepted_index)
        },
        30,
        || format!("restore log {accepted_index} was not garbage collected"),
    );

    // A brand-new peer cannot recover the accepted ingest from the truncated
    // log. It must receive the persisted files and task marker in a snapshot.
    let new_node = alloc_node_id_vec(1)[0];
    cluster.start_node(new_node, |_, _| {});
    assert!(
        cluster
            .get_kvengine(new_node)
            .get_shard(region_id)
            .is_none()
    );
    let mut new_peer = kvproto::metapb::Peer::default();
    new_peer.set_id(pd.alloc_id().unwrap());
    new_peer.set_store_id(cluster.get_store_id(new_node));
    pd.must_add_peer(region_id, new_peer.clone());
    cluster.wait_region_replicated(&raw_key(b"a"), 2);
    nodes.push(new_node);
    let new_engine = cluster.get_kvengine(new_node);
    must_wait(
        || {
            new_engine
                .get_shard(region_id)
                .is_some_and(|shard| shard.get_property(RESTORE_TASK_ID_KEY).is_some())
        },
        30,
        || "snapshot did not install restore marker".to_owned(),
    );
    assert_versions(&cluster, &nodes, region_id, &[b"a"]);
    cluster.transfer_leader(region_id, new_peer);
    new_engine
        .comp_client
        .add_remote_compactor(worker.address.clone());
    let (new_client, retry_request) = restore_request(&cluster, b"a", 7);
    assert_eq!(
        retry_request.get_context().get_peer().get_store_id(),
        cluster.get_store_id(new_node)
    );
    let duplicate = build_output(&cluster, &retry_request, &[b"a"]);
    restore_output(&mut worker, &new_client, &retry_request, &duplicate);
    assert_versions(&cluster, &nodes, region_id, &[b"a"]);
    for node in &nodes {
        let shard = cluster.get_kvengine(*node).get_shard(region_id).unwrap();
        assert!(
            !shard
                .get_all_sst_files()
                .contains(&duplicate.outputs[0].file_id)
        );
    }
    drop(new_engine);
    cluster.stop();
}
