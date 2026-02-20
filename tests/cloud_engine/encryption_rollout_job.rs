// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use cloud_encryption::KeyspaceEncryptionConfig;
use http::{Request, StatusCode};
use hyper::{Body, Client};
use kvengine::ENCRYPTION_META_KEY;
use pd_client::PdClient;
use protobuf::Message;
use test_cloud_server::{
    alloc_node_id_vec, keyspace::CreateKeyspaceOptions, oss::prepare_dfs, try_wait,
    ServerClusterBuilder,
};
use tikv::config::TikvConfig;
use tikv_util::info;
use tokio::runtime::Runtime;

use crate::new_security_config;

#[test]
fn test_start_rollout_job_end_to_end() {
    test_util::init_log_for_test();

    let (_base_dir, _oss, dfs_config) = prepare_dfs("test_cmek_rotate_data_key_job_end_to_end");
    let nodes = alloc_node_id_vec(1);
    let dfs_config_clone = dfs_config.clone();

    let cluster = ServerClusterBuilder::new(nodes.clone(), move |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config_clone.clone();
        conf.security = new_security_config();
    })
    .pd_server_cnt(1)
    .build();

    let node_id = nodes[0];
    let status_addr = cluster.status_addr(node_id);
    let pd_client = cluster.get_pd_client();

    let keyspace_id = cluster.keyspace_manager().new_keyspace_id(1);
    cluster.keyspace_manager().create_keyspaces(
        &[keyspace_id],
        vec![format!("ks{}", keyspace_id)],
        &CreateKeyspaceOptions::default(),
        None,
    );

    // Enable keyspace encryption so rotation can proceed.
    let encryption_cfg = KeyspaceEncryptionConfig {
        enabled: true,
        cmek_id: Some("random".into()),
        vendor: Some("test".into()),
        ..Default::default()
    };
    pd_client
        .set_keyspace_encryption(keyspace_id, encryption_cfg)
        .unwrap();

    // Split keyspace and wait for region to be ready.
    let mut client = cluster.new_client();
    client.split_keyspaces(keyspace_id..keyspace_id + 1);
    cluster.wait_pd_region_count(3); // default region + keyspace region + next region

    // Wait for shard to have initial encryption meta.
    let ok = try_wait(
        || {
            let kvengine = cluster.get_kvengine(node_id);
            let ks_start_key = api_version::ApiV2::get_keyspace_prefix_by_id(keyspace_id);
            let encoded_key = txn_types::Key::from_raw(&ks_start_key).into_encoded();
            if let Ok(region) = pd_client.get_region(&encoded_key) {
                if let Some(shard) = kvengine.get_shard(region.get_id()) {
                    return shard.get_property(ENCRYPTION_META_KEY).is_some();
                }
            }
            false
        },
        30,
    );
    assert!(ok, "Shard should have encryption meta");

    let kvengine = cluster.get_kvengine(node_id);
    let ks_start_key = api_version::ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = txn_types::Key::from_raw(&ks_start_key).into_encoded();
    let region = pd_client.get_region(&encoded_key).unwrap();
    let shard = kvengine.get_shard(region.get_id()).unwrap();
    let existing_meta_bytes = shard.get_property(ENCRYPTION_META_KEY).unwrap();
    let mut existing_meta = kvenginepb::EncryptionMeta::default();
    existing_meta
        .merge_from_bytes(&existing_meta_bytes)
        .unwrap();
    let current_file_id = existing_meta.get_current().get_file_id();
    assert!(current_file_id > 0);

    // Generate new encryption meta in S3 and set next_file_id in PD.
    let region_info = pd_client.get_region_info(&encoded_key).unwrap();
    let region_id = region_info.region.get_id();
    let leader = region_info.leader.as_ref().unwrap();
    let store = pd_client.get_store(leader.get_store_id()).unwrap();

    let http_client: Client<hyper::client::HttpConnector> = Client::new();
    let runtime = Runtime::new().unwrap();

    let next_file_id = runtime.block_on(async {
        let url = format!("http://{}/encryption/gen-meta", store.get_status_address());
        info!("Generating encryption meta: {}", url);
        let body = serde_json::to_vec(&serde_json::json!({
            "keyspace_id": keyspace_id,
            "region_id": region_id,
            "mode": "rotate_data_key",
            "max_data_key_age": null,
        }))
        .unwrap();
        let req = Request::post(&url)
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let resp = http_client.request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = hyper::body::to_bytes(resp.into_body()).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        v["file_id"].as_u64().unwrap()
    });
    assert!(next_file_id > current_file_id);

    let mut pd_config = std::collections::HashMap::new();
    pd_config.insert(
        "encryption_meta_current_file_id".to_owned(),
        current_file_id.to_string(),
    );
    pd_config.insert(
        "encryption_meta_next_file_id".to_owned(),
        next_file_id.to_string(),
    );
    pd_config.insert(
        "encryption_meta_job_owner_store_id".to_owned(),
        cluster.get_store_id(node_id).to_string(),
    );
    runtime
        .block_on(pd_client.patch_keyspace_config(keyspace_id, pd_config))
        .unwrap();

    // Start conf-change execution.
    runtime.block_on(async {
        let url = format!("http://{}/encryption/start_rollout_job", status_addr);
        info!("Starting encryption rollout job: {}", url);
        let body = serde_json::to_vec(&serde_json::json!({
            "keyspace_id": keyspace_id,
        }))
        .unwrap();
        let req = Request::post(&url)
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap();
        let resp = http_client.request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    });

    // Wait for PD keyspace config to be finalized.
    let ok = try_wait(
        || {
            let mut metas = pd_client
                .get_all_keyspaces(Some(keyspace_id), Some(1))
                .unwrap();
            let meta = metas.pop().unwrap();
            if meta.get_id() != keyspace_id {
                return false;
            }
            let cfg = meta.get_config();
            let current = cfg
                .get("encryption_meta_current_file_id")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let next = cfg
                .get("encryption_meta_next_file_id")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            let owner = cfg
                .get("encryption_meta_job_owner_store_id")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            current == next_file_id && next == 0 && owner == 0
        },
        30,
    );
    assert!(ok, "PD keyspace config should be finalized");

    // Verify shard encryption meta is synced to next_file_id.
    let ok = try_wait(
        || {
            let kvengine = cluster.get_kvengine(node_id);
            let shard = kvengine.get_shard(region.get_id()).unwrap();
            let meta_bytes = shard.get_property(ENCRYPTION_META_KEY).unwrap();
            let mut meta = kvenginepb::EncryptionMeta::default();
            meta.merge_from_bytes(&meta_bytes).unwrap();
            meta.get_current().get_file_id() == next_file_id
        },
        30,
    );
    assert!(ok, "Shard encryption meta should be synced");
}
