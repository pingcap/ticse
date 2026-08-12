// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use cloud_worker::native_br::{
    test_utils::NativeBrSvcClient,
    v1x::{
        ClusterDfsWorkerState, ClusterDfsWorkerStatus, SetDfsWorkerRequest, StoreDfsWorkerStatus,
    },
};
use futures::executor::block_on;
use http::StatusCode;
use hyper::{Body, Client, Request};
use pd_client::PdClient;
use security::{SecurityConfig, SecurityManager};
use test_cloud_server::{
    ServerClusterBuilder, TikvWorkerOptions, TryWaiter, alloc_node_id, alloc_node_id_vec,
    oss::prepare_dfs,
};
use test_pd_client::PdWrapper;
use tikv::config::TikvConfig;
use tokio::runtime::Runtime;

#[test]
fn test_cluster_dfs_worker_runtime_api() {
    let runtime = Runtime::new().unwrap();
    let _enter = runtime.enter();

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("cluster_dfs_worker_api");
    let nodes = alloc_node_id_vec(3);
    let pd = PdWrapper::new_test(1, &SecurityConfig::default(), None);
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.rfengine.lightweight_backup = false;
    })
    .pd(pd)
    .build();
    cluster.wait_region_replicated(&[], nodes.len());
    cluster.start_tikv_workers(vec![alloc_node_id()], TikvWorkerOptions::default());
    runtime.block_on(cluster.tikv_workers_must_healthy(Duration::from_secs(10)));

    let cluster_id = cluster.get_pd_client().get_cluster_id().unwrap();
    let mut client = NativeBrSvcClient::new(
        cluster_id,
        cluster.tikv_worker_endpoints(),
        Arc::new(SecurityManager::default()),
    )
    .unwrap();
    client.set_timeout(Duration::from_secs(30), Duration::from_secs(30));

    let assert_store_order = |status: &ClusterDfsWorkerStatus| {
        assert_eq!(status.stores.len(), nodes.len());
        assert!(
            status
                .stores
                .windows(2)
                .all(|stores| stores[0].store_id() < stores[1].store_id())
        );
    };

    let initial = block_on(client.get_dfs_worker_status()).unwrap();
    assert_store_order(&initial);
    assert_eq!(initial.state, ClusterDfsWorkerState::Disabled);
    assert!(!initial.ready);
    assert!(initial.stores.iter().all(|store| matches!(
        store,
        StoreDfsWorkerStatus::Status { status, .. } if !status.enabled
    )));

    let enabling = block_on(client.set_dfs_worker_enabled(true)).unwrap();
    assert_store_order(&enabling);
    assert_eq!(enabling.state, ClusterDfsWorkerState::Enabled);
    assert!(enabling.stores.iter().all(|store| matches!(
        store,
        StoreDfsWorkerStatus::Status { status, .. } if status.enabled
    )));
    TryWaiter::timeout(30).interval(1).must_wait(
        || block_on(client.get_dfs_worker_status()).is_ok_and(|status| status.ready),
        || "DFS workers did not become ready".to_string(),
    );

    let idempotent_enable = block_on(client.set_dfs_worker_enabled(true)).unwrap();
    assert_eq!(idempotent_enable.state, ClusterDfsWorkerState::Enabled);
    assert!(idempotent_enable.ready);

    let disabling = block_on(client.set_dfs_worker_enabled(false)).unwrap();
    assert_store_order(&disabling);
    assert_eq!(disabling.state, ClusterDfsWorkerState::Disabled);
    assert!(!disabling.ready);
    assert!(disabling.stores.iter().all(|store| matches!(
        store,
        StoreDfsWorkerStatus::Status { status, .. } if !status.enabled && !status.running
    )));

    let idempotent_disable = block_on(client.set_dfs_worker_enabled(false)).unwrap();
    assert_eq!(idempotent_disable.state, ClusterDfsWorkerState::Disabled);

    let backup = block_on(client.create_on_demand_backup(Duration::from_secs(30))).unwrap();
    assert!(!backup.backup_name.is_empty());
    let restored = block_on(client.get_dfs_worker_status()).unwrap();
    assert_eq!(restored.state, ClusterDfsWorkerState::Disabled);
    assert!(!restored.ready);

    cluster.stop_node(nodes[0]);
    let partial = block_on(client.get_dfs_worker_status()).unwrap();
    assert_store_order(&partial);
    assert_eq!(partial.state, ClusterDfsWorkerState::Unknown);
    assert!(!partial.ready);
    assert_eq!(
        partial
            .stores
            .iter()
            .filter(|store| matches!(store, StoreDfsWorkerStatus::Error { .. }))
            .count(),
        1
    );

    let endpoint = cluster.tikv_worker_endpoints().into_iter().next().unwrap();
    let request = Request::post(format!("http://{endpoint}/api/v1/x/cluster/dfs_worker"))
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            serde_json::to_vec(&SetDfsWorkerRequest { enabled: true }).unwrap(),
        ))
        .unwrap();
    let response = runtime.block_on(Client::new().request(request)).unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = runtime
        .block_on(hyper::body::to_bytes(response.into_body()))
        .unwrap();
    let partial_enable: ClusterDfsWorkerStatus = serde_json::from_slice(&body).unwrap();
    assert_eq!(partial_enable.state, ClusterDfsWorkerState::Unknown);
    assert_eq!(
        partial_enable
            .stores
            .iter()
            .filter(|store| matches!(
                store,
                StoreDfsWorkerStatus::Status { status, .. } if status.enabled
            ))
            .count(),
        nodes.len() - 1
    );

    cluster.stop();
    oss.shutdown();
}
