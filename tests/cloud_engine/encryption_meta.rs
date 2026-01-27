// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use bytes::Bytes;
use cloud_encryption::KeyspaceEncryptionConfig;
use http::{Request, StatusCode};
use hyper::{client::HttpConnector, Body, Client};
use kvengine::dfs::{Dfs, FileType, Options};
use kvenginepb::EncryptionMeta;
use pd_client::PdClient;
use protobuf::Message;
use test_cloud_server::{alloc_node_id_vec, oss::prepare_dfs, try_wait, ServerClusterBuilder};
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

/// Test the `/encryption-meta-gen` API end-to-end with JSON body.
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

    // Call the encryption-meta-gen API with JSON body
    let api_url = format!("http://{}/encryption-meta-gen", status_addr);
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
    let rotated = response["rotated"].as_bool().expect("rotated should exist");
    assert!(rotated, "rotated should be true");

    info!(
        "API response: file_id={}, data_key_id={}, rotated={}",
        file_id, data_key_id, rotated
    );

    // Verify: read the meta from S3
    let s3_fs = kvengine::dfs::S3Fs::new(
        dfs_config.prefix.clone(),
        dfs_config.s3_endpoint.clone(),
        dfs_config.s3_key_id.clone(),
        dfs_config.s3_secret_key.clone(),
        dfs_config.s3_region.clone(),
        dfs_config.s3_bucket.clone(),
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

/// Test the `/encryption-meta-gen` API with max_data_key_age parameter.
///
/// This test validates:
/// 1. When max_data_key_age is large, rotation is skipped (rotated=false)
/// 2. When max_data_key_age is 0, rotation is forced (rotated=true)
#[test]
fn test_encryption_meta_gen_with_max_age() {
    test_util::init_log_for_test();

    let keyspace_id = 2u32;

    // Setup: start cluster with S3 mock
    let (_base_dir, mut oss, dfs_config) = prepare_dfs("test_encryption_meta_gen_max_age");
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
    cluster.wait_pd_region_count(3);

    // Wait for shard to have encryption meta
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

    let http_client: Client<HttpConnector> = Client::new();
    let runtime = Runtime::new().unwrap();
    let api_url = format!("http://{}/encryption-meta-gen", status_addr);

    // Test 1: With large max_data_key_age, rotation should be skipped
    let request_body = serde_json::json!({
        "keyspace_id": keyspace_id,
        "region_id": region_id,
        "mode": "rotate_data_key",
        "max_data_key_age": 999999999_u64  // very large age
    });
    info!(
        "Test 1: Calling API with large max_data_key_age: {}",
        request_body
    );

    let resp = runtime.block_on(async {
        let req = Request::post(&api_url)
            .header("Content-Type", "application/json")
            .body(Body::from(request_body.to_string()))
            .unwrap();
        http_client.request(req).await.unwrap()
    });

    assert_eq!(resp.status(), StatusCode::OK);
    let body_bytes = runtime
        .block_on(hyper::body::to_bytes(resp.into_body()))
        .unwrap();
    let response: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    let rotated = response["rotated"].as_bool().expect("rotated should exist");
    assert!(
        !rotated,
        "rotated should be false when key is not old enough"
    );
    info!("Test 1 passed: rotation skipped as expected");

    // Test 2: With max_data_key_age = 0, rotation should be forced
    let request_body = serde_json::json!({
        "keyspace_id": keyspace_id,
        "region_id": region_id,
        "mode": "rotate_data_key",
        "max_data_key_age": 0_u64  // force rotation
    });
    info!(
        "Test 2: Calling API with max_data_key_age=0: {}",
        request_body
    );

    let resp = runtime.block_on(async {
        let req = Request::post(&api_url)
            .header("Content-Type", "application/json")
            .body(Body::from(request_body.to_string()))
            .unwrap();
        http_client.request(req).await.unwrap()
    });

    assert_eq!(resp.status(), StatusCode::OK);
    let body_bytes = runtime
        .block_on(hyper::body::to_bytes(resp.into_body()))
        .unwrap();
    let response: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
    let rotated = response["rotated"].as_bool().expect("rotated should exist");
    assert!(rotated, "rotated should be true when max_data_key_age=0");
    info!("Test 2 passed: rotation forced as expected");

    // Cleanup
    drop(cluster);
    oss.graceful_shutdown();

    info!("test_encryption_meta_gen_with_max_age completed successfully!");
}

/// Test the `/encryption-meta-gen` API with enable_cmek mode - conflict case.
///
/// This test validates that API returns 409 Conflict when shard already has
/// encryption meta.
#[test]
fn test_encryption_meta_gen_enable_cmek_conflict() {
    test_util::init_log_for_test();

    let keyspace_id = 3u32;

    // Setup: start cluster with S3 mock
    let (_base_dir, mut oss, dfs_config) = prepare_dfs("test_encryption_meta_gen_enable_cmek");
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

    // Setup encryption config for the keyspace (this will create encryption meta)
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
    cluster.wait_pd_region_count(3);

    // Wait for shard to have encryption meta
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

    let http_client: Client<HttpConnector> = Client::new();
    let runtime = Runtime::new().unwrap();
    let api_url = format!("http://{}/encryption-meta-gen", status_addr);

    // Test: enable_cmek should return 409 Conflict when encryption meta already
    // exists
    let request_body = serde_json::json!({
        "keyspace_id": keyspace_id,
        "region_id": region_id,
        "mode": "enable_cmek",
        "cmek_id": "new-key-123",
        "vendor": "test",
        "region": "us-east-1"
    });
    info!(
        "Test: Calling enable_cmek API on shard with existing meta: {}",
        request_body
    );

    let resp = runtime.block_on(async {
        let req = Request::post(&api_url)
            .header("Content-Type", "application/json")
            .body(Body::from(request_body.to_string()))
            .unwrap();
        http_client.request(req).await.unwrap()
    });

    assert_eq!(
        resp.status(),
        StatusCode::CONFLICT,
        "API should return 409 Conflict when encryption meta already exists"
    );
    info!("Test passed: enable_cmek correctly returns 409 Conflict");

    // Cleanup
    drop(cluster);
    oss.graceful_shutdown();

    info!("test_encryption_meta_gen_enable_cmek_conflict completed successfully!");
}

/// Test the `/encryption-meta-gen` API with enable_cmek mode - success case.
///
/// This test validates:
/// 1. API successfully generates encryption meta for a shard without existing
///    meta
/// 2. The generated meta is correctly written to S3
/// 3. The meta can be read back from S3 and parsed correctly
#[test]
fn test_encryption_meta_gen_enable_cmek_success() {
    test_util::init_log_for_test();

    let keyspace_id = 4u32;

    // Setup: start cluster with S3 mock
    let (_base_dir, mut oss, dfs_config) =
        prepare_dfs("test_encryption_meta_gen_enable_cmek_success");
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

    // DO NOT set encryption config - we want a shard without encryption meta
    // Split keyspace and wait for region to be ready
    let mut client = cluster.new_client();
    client.split_keyspaces(keyspace_id..keyspace_id + 1);
    cluster.wait_pd_region_count(3);

    // Wait for shard to be created (but without encryption meta)
    let region_id = {
        let ok = try_wait(
            || {
                let kvengine = cluster.get_kvengine(node_id);
                let ks_start_key = api_version::ApiV2::get_keyspace_prefix_by_id(keyspace_id);
                let encoded_key = txn_types::Key::from_raw(&ks_start_key).into_encoded();
                if let Ok(region) = pd_client.get_region(&encoded_key) {
                    return kvengine.get_shard(region.get_id()).is_some();
                }
                false
            },
            30,
        );
        assert!(ok, "Shard should exist");
        get_region_id_for_keyspace(pd_client.as_ref(), keyspace_id)
    };

    // Verify shard has no encryption meta
    {
        let kvengine = cluster.get_kvengine(node_id);
        let shard = kvengine.get_shard(region_id).unwrap();
        assert!(
            shard.get_property(kvengine::ENCRYPTION_META_KEY).is_none(),
            "Shard should not have encryption meta initially"
        );
    }

    let http_client: Client<HttpConnector> = Client::new();
    let runtime = Runtime::new().unwrap();
    let api_url = format!("http://{}/encryption-meta-gen", status_addr);

    // Call enable_cmek API
    let request_body = serde_json::json!({
        "keyspace_id": keyspace_id,
        "region_id": region_id,
        "mode": "enable_cmek",
        "cmek_id": "test-cmek-key",
        "vendor": "test",
        "region": "us-west-2"
    });
    info!(
        "Test: Calling enable_cmek API on shard without meta: {}",
        request_body
    );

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
    // rotated should be absent for enable_cmek
    assert!(
        response.get("rotated").is_none() || response["rotated"].is_null(),
        "rotated should not be present for enable_cmek"
    );

    info!(
        "API response: file_id={}, data_key_id={}",
        file_id, data_key_id
    );

    // Verify: read the meta from S3
    let s3_fs = kvengine::dfs::S3Fs::new(
        dfs_config.prefix.clone(),
        dfs_config.s3_endpoint.clone(),
        dfs_config.s3_key_id.clone(),
        dfs_config.s3_secret_key.clone(),
        dfs_config.s3_region.clone(),
        dfs_config.s3_bucket.clone(),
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
    // For enable_cmek, history should be empty (new meta)
    assert!(
        loaded_meta.get_history().is_empty(),
        "history should be empty for newly created meta"
    );
    // Verify master key info
    assert_eq!(
        loaded_meta.get_master_key().cmek_id,
        "test-cmek-key",
        "cmek_id should match"
    );
    assert_eq!(
        loaded_meta.get_master_key().vendor,
        "test",
        "vendor should match"
    );
    assert_eq!(
        loaded_meta.get_master_key().region,
        "us-west-2",
        "region should match"
    );

    info!(
        "Verified encryption meta: keyspace_id={}, file_id={}, data_key_id={}, cmek_id={}",
        loaded_meta.keyspace_id,
        loaded_meta.get_current().file_id,
        loaded_meta.get_current().data_key_id,
        loaded_meta.get_master_key().cmek_id
    );

    // Cleanup
    drop(s3_fs);
    drop(cluster);
    oss.graceful_shutdown();

    info!("test_encryption_meta_gen_enable_cmek_success completed successfully!");
}
