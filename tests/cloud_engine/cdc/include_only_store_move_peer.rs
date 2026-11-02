// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{collections::BTreeSet, net::TcpListener, sync::Arc, thread};

use futures::executor::block_on;
use kvengine::dfs::new_dfs_from_config;
use pd_client::PdClient;
use replication_worker::{CdcMsg, ReplicationWorker, ReplicationWorkerConfig};
use test_cloud_server::{
    ServerClusterBuilder, alloc_node_id_vec, move_region_to_voter_stores, oss::prepare_dfs,
    ticdc::KeyspaceTestService,
};
use tikv::config::TikvConfig;
use tikv_util::{AsyncSafeRuntime, config::ReadableDuration, sys::thread::StdThreadBuildWrapper};

use super::util::*;
use crate::new_security_config;

#[test]
fn test_replication_worker_include_only_store_move_peer() {
    // Set up the shared storage backend and runtimes for the test.
    let (_tmp_dir, _oss, dfs_config) = prepare_dfs("test_replication_worker_include_only_store_");
    let runtime = Arc::new(AsyncSafeRuntime::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("rep-worker-include-only")
            .enable_all()
            .build()
            .unwrap(),
    ));
    let backup_rt = tokio::runtime::Runtime::new().unwrap();

    // Start a six-node cluster with lightweight backup enabled.
    let nodes = alloc_node_id_vec(6);
    let cluster = ServerClusterBuilder::new(nodes, |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.rfengine.lightweight_backup = true;
    })
    .pd_server_cnt(1)
    .build();
    cluster.wait_region_replicated(&[], REGION_REPLICA_COUNT);

    let pd_client = cluster.get_pd_client();
    pd_client.disable_default_operator();

    // Split the cluster into non-included and include-only store groups.
    let mut nodes = cluster.get_nodes();
    nodes.sort_unstable();
    let group0_nodes = nodes[..3].to_vec();
    let group1_nodes = nodes[3..].to_vec();
    let group0_store_ids = group0_nodes
        .iter()
        .map(|node_id| cluster.get_store_id(*node_id))
        .collect::<Vec<_>>();
    let group1_store_ids = group1_nodes
        .iter()
        .map(|node_id| cluster.get_store_id(*node_id))
        .collect::<Vec<_>>();
    let group1_store_addrs = group1_nodes
        .iter()
        .map(|node_id| cluster.get_node_config(*node_id).server.addr.clone())
        .collect::<Vec<_>>();
    let group0_leader_store_id = group0_store_ids[0];
    let group1_leader_store_id = group1_store_ids[0];

    // Move every existing region onto the non-included store group.
    let all_regions = block_on(pd_client.scan_regions(vec![], vec![], 1024)).unwrap();
    for region in all_regions {
        move_region_to_voter_stores(
            &cluster,
            pd_client.as_ref(),
            region.get_region().get_id(),
            &group0_store_ids,
            group0_leader_store_id,
        );
    }

    let mut client = cluster.new_client();
    let keyspace_client = backup_rt.block_on(cluster.new_keyspace_client());

    // Create the first keyspace, split it, and write its initial rows.
    let (keyspace_a_id, table_a_id) =
        create_keyspace_with_one_table(&backup_rt, &cluster, &mut client, "include-only-a");
    backup_rt
        .block_on(keyspace_client.keyspace_put_kv(
            keyspace_a_id,
            table_a_id,
            0..10,
            |i| format!("k{i:08}").into_bytes(),
            |i| format!("value-a-{i:08}").into_bytes(),
        ))
        .unwrap();

    // Move the first keyspace to the include-only store group so it becomes
    // replicable.
    let mut regions_a = scan_keyspace_regions_upstream(&mut client, keyspace_a_id);
    assert_regions_on_store_group(&regions_a, &group0_store_ids);
    move_regions_to_group(
        &cluster,
        pd_client.as_ref(),
        &regions_a,
        &group1_store_ids,
        group1_leader_store_id,
    );
    regions_a = scan_keyspace_regions_upstream(&mut client, keyspace_a_id);
    assert_regions_on_store_group(&regions_a, &group1_store_ids);
    let expected_versions_a = region_versions(&regions_a);
    let expected_region_ids_a = expected_versions_a.keys().copied().collect::<BTreeSet<_>>();

    // Take a backup snapshot before starting the replication worker.
    take_lightweight_backup(&backup_rt, &dfs_config, cluster.get_pure_pd_client());

    // Start the replication worker with the include-only stores as its target.
    let worker_dir = tempfile::Builder::new()
        .prefix("rep-worker-include-only-")
        .tempdir()
        .unwrap();
    let grpc_port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut worker_cfg = ReplicationWorkerConfig {
        enabled: true,
        grpc_addr: format!("127.0.0.1:{grpc_port}"),
        advertise_addr: String::new(),
        sync_interval: ReadableDuration::millis(100),
        report_region_interval: ReadableDuration::millis(100),
        enable_resolve_lock: true,
        include_only_store_addr_keywords: group1_store_addrs,
        ..Default::default()
    };
    worker_cfg.advertise_addr = worker_cfg.grpc_addr.clone();
    worker_cfg.lazy_load.enabled = false;
    worker_cfg.merged_engine.mem_table_size = cluster.get_mem_table_size();

    let dfs = new_dfs_from_config(dfs_config.clone());
    let encryption_key_manager = Arc::new(cloud_encryption::EncryptionKeyManager::new());
    let mut worker = ReplicationWorker::new(
        cluster.get_pure_pd_client(),
        cluster.pd_endpoints().to_vec(),
        dfs,
        worker_dir.path().display().to_string(),
        new_security_config(),
        worker_cfg.clone(),
        runtime,
        encryption_key_manager,
    )
    .unwrap();
    let scheduler = worker.scheduler();
    let rep_kv = worker.test_kv_engine();
    let worker_handle = thread::Builder::new()
        .name("rep-worker-include-only".to_owned())
        .spawn_wrapper(move || tikv_util::init_task_local_sync(|| worker.run()))
        .unwrap();
    tikv_util::defer!({
        scheduler.schedule(CdcMsg::Stop);
        if let Err(err) = worker_handle.join() {
            if !thread::panicking() {
                std::panic::resume_unwind(err);
            }
        }
    });

    // Register the first keyspace and wait for its downstream shards to appear.
    assert_downstream_shards_absent(&rep_kv, &expected_region_ids_a);
    wait_keyspace_shard_metas_ready(&scheduler, keyspace_a_id, &expected_versions_a);
    let keyspace_a_svc = KeyspaceTestService::new(
        keyspace_a_id,
        worker_cfg.merged_engine.merged_store_id,
        worker_cfg.advertise_addr.clone(),
    );
    add_keyspace_via_scheduler(&scheduler, keyspace_a_id, &keyspace_a_svc);
    wait_worker_store_registered(&keyspace_a_svc, worker_cfg.merged_engine.merged_store_id);
    assert_shard_stats_eventually_match(&cluster, &rep_kv, &regions_a);

    // Create a second keyspace and populate it while the worker is already running.
    let (keyspace_b_id, table_b_id) =
        create_keyspace_with_one_table(&backup_rt, &cluster, &mut client, "include-only-b");
    backup_rt
        .block_on(keyspace_client.keyspace_put_kv(
            keyspace_b_id,
            table_b_id,
            0..10,
            |i| format!("k{i:08}").into_bytes(),
            |i| format!("value-b-{i:08}").into_bytes(),
        ))
        .unwrap();

    // Move the second keyspace to the include-only store group so it can be
    // replicated too.
    let mut regions_b = scan_keyspace_regions_upstream(&mut client, keyspace_b_id);
    assert_regions_on_store_group(&regions_b, &group0_store_ids);
    move_regions_to_group(
        &cluster,
        pd_client.as_ref(),
        &regions_b,
        &group1_store_ids,
        group1_leader_store_id,
    );
    regions_b = scan_keyspace_regions_upstream(&mut client, keyspace_b_id);
    assert_regions_on_store_group(&regions_b, &group1_store_ids);
    let expected_versions_b = region_versions(&regions_b);
    let expected_region_ids_b = expected_versions_b.keys().copied().collect::<BTreeSet<_>>();

    // Register the second keyspace and wait for its downstream shards to appear.
    assert_downstream_shards_absent(&rep_kv, &expected_region_ids_b);
    wait_keyspace_shard_metas_ready(&scheduler, keyspace_b_id, &expected_versions_b);
    let keyspace_b_svc = KeyspaceTestService::new(
        keyspace_b_id,
        worker_cfg.merged_engine.merged_store_id,
        worker_cfg.advertise_addr,
    );
    add_keyspace_via_scheduler(&scheduler, keyspace_b_id, &keyspace_b_svc);
    wait_worker_store_registered(&keyspace_b_svc, worker_cfg.merged_engine.merged_store_id);
    assert_shard_stats_eventually_match(&cluster, &rep_kv, &regions_b);

    let _keep_keyspace_a_service_alive = keyspace_a_svc;
    let _keep_keyspace_b_service_alive = keyspace_b_svc;
}
