// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use bytes::Bytes;
use cloud_encryption::KeyspaceEncryptionConfig;
use http::{Request, StatusCode};
use hyper::{Body, Client, client::HttpConnector};
use kvengine::dfs::{Dfs, FileType, Options};
use kvenginepb::EncryptionMeta;
use pd_client::PdClient;
use protobuf::Message;
use test_cloud_server::{ServerClusterBuilder, alloc_node_id_vec, oss::prepare_dfs, try_wait};
use tikv::config::TikvConfig;
use tikv_util::info;
use tokio::runtime::Runtime;

use crate::new_security_config;

/// Helper function to get region_id for a keyspace
fn get_region_id_for_keyspace(pd_client: &dyn PdClient, keyspace_id: u32) -> u64 {
    let ks_start_key = api_version::ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = txn_types::Key::from_raw(&ks_start_key).into_encoded();
    pd_client.get_region(&encoded_key).unwrap().get_id()
}

/// Test the `/encryption/gen-meta` API end-to-end with JSON body.
///
/// This test validates:
/// 1. API correctly generates new encryption meta with rotated data key
/// 2. The generated meta is correctly written to S3
/// 3. The meta can be read back from S3 and parsed correctly
#[test]
fn test_encryption_meta_gen_api() {
    test_util::init_log_for_test();

    let keyspace_id = 1u32;

    // Setup: start cluster with S3 mock
    let (_base_dir, mut oss, dfs_config) = prepare_dfs("test_encryption_meta_gen");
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

    // Setup encryption config for the keyspace
    let encryption_cfg = KeyspaceEncryptionConfig {
        enabled: true,
        cmek_id: Some("random".into()),
        vendor: Some("test".into()),
        ..Default::default()
    };
    pd_client
        .set_keyspace_encryption(keyspace_id, encryption_cfg)
        .unwrap();

    // Split keyspace and wait for region to be ready
    let mut client = cluster.new_client();
    client.split_keyspaces(keyspace_id..keyspace_id + 1);
    cluster.wait_pd_region_count(3); // default region + keyspace region + next region

    // Wait for shard to have encryption meta and get region_id
    let region_id = {
        let ok = try_wait(
            || {
                let kvengine = cluster.get_kvengine(node_id);
                let ks_start_key = api_version::ApiV2::get_keyspace_prefix_by_id(keyspace_id);
                let encoded_key = txn_types::Key::from_raw(&ks_start_key).into_encoded();
                if let Ok(region) = pd_client.get_region(&encoded_key) {
                    if let Some(shard) = kvengine.get_shard(region.get_id()) {
                        return shard.get_property(kvengine::ENCRYPTION_META_KEY).is_some();
                    }
                }
                false
            },
            30,
        );
        assert!(ok, "Shard should have encryption meta");
        get_region_id_for_keyspace(pd_client.as_ref(), keyspace_id)
    };

    // Create HTTP client and runtime
    let http_client: Client<HttpConnector> = Client::new();
    let runtime = Runtime::new().unwrap();

    // Call the encryption/gen-meta API with JSON body
    let api_url = format!("http://{}/encryption/gen-meta", status_addr);
    let request_body = serde_json::json!({
        "keyspace_id": keyspace_id,
        "region_id": region_id,
        "mode": "rotate_data_key"
    });
    info!("Calling API: {} with body: {}", api_url, request_body);

    let resp = runtime.block_on(async {
        let req = Request::post(&api_url)
            .header("Content-Type", "application/json")
            .body(Body::from(request_body.to_string()))
            .unwrap();
        http_client.request(req).await.unwrap()
    });

    assert_eq!(resp.status(), StatusCode::OK, "API should return 200 OK");

    // Parse response
    let body_bytes = runtime
        .block_on(hyper::body::to_bytes(resp.into_body()))
        .unwrap();
    let response: serde_json::Value =
        serde_json::from_slice(&body_bytes).expect("Failed to parse API response");

    let file_id = response["file_id"].as_u64().expect("file_id should exist");
    let data_key_id = response["data_key_id"]
        .as_u64()
        .expect("data_key_id should exist");
    let new_data_key_generated = response["new_data_key_generated"]
        .as_bool()
        .expect("new_data_key_generated should exist");
    assert!(
        new_data_key_generated,
        "new_data_key_generated should be true"
    );

    info!(
        "API response: file_id={}, data_key_id={}, new_data_key_generated={}",
        file_id, data_key_id, new_data_key_generated
    );

    // Verify: read the meta from S3
    let s3_fs = kvengine::dfs::S3Fs::new(
        dfs_config.prefix.clone(),
        dfs_config.s3_endpoint.clone(),
        dfs_config.s3_key_id.clone(),
        dfs_config.s3_secret_key.clone(),
        dfs_config.s3_region.clone(),
        dfs_config.s3_bucket.clone(),
        dfs_config.conn_options.clone(),
        dfs_config.read_only,
    );

    let mut opts = Options::default();
    opts.file_type = FileType::EncryptionDict;

    let meta_bytes: Bytes = s3_fs
        .get_runtime()
        .block_on(s3_fs.read_file(file_id, opts))
        .expect("Failed to read encryption meta from S3");

    // Parse and verify the meta
    let mut loaded_meta = EncryptionMeta::default();
    loaded_meta
        .merge_from_bytes(&meta_bytes)
        .expect("Failed to parse encryption meta");

    assert_eq!(
        loaded_meta.keyspace_id, keyspace_id,
        "keyspace_id should match"
    );
    assert_eq!(
        loaded_meta.get_current().file_id,
        file_id,
        "current epoch file_id should match"
    );
    assert_eq!(
        loaded_meta.get_current().data_key_id as u64,
        data_key_id,
        "current epoch data_key_id should match"
    );
    assert!(
        loaded_meta
            .get_data_keys()
            .contains_key(&(data_key_id as u32)),
        "data_keys should contain the new key"
    );
    assert!(
        !loaded_meta.get_history().is_empty(),
        "history should not be empty after rotation"
    );

    info!(
        "Verified encryption meta: keyspace_id={}, file_id={}, data_key_id={}, history_len={}",
        loaded_meta.keyspace_id,
        loaded_meta.get_current().file_id,
        loaded_meta.get_current().data_key_id,
        loaded_meta.get_history().len()
    );

    // Cleanup
    drop(s3_fs);
    drop(cluster);
    oss.graceful_shutdown();

    info!("test_encryption_meta_gen_api completed successfully!");
}
