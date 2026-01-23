// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::convert::TryInto;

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

/// Test the `/encryption-meta-gen` API end-to-end.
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

    // Wait for shard to have encryption meta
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

    // Create HTTP client and runtime
    let http_client: Client<HttpConnector> = Client::new();
    let runtime = Runtime::new().unwrap();

    // Call the encryption-meta-gen API
    let api_url = format!(
        "http://{}/encryption-meta-gen?keyspace_id={}",
        status_addr, keyspace_id
    );
    info!("Calling API: {}", api_url);

    let resp = runtime.block_on(async {
        let req = Request::post(&api_url).body(Body::empty()).unwrap();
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

/// Test the `/encryption-meta-sync-latest` API end-to-end.
///
/// This test validates:
/// 1. API correctly syncs encryption meta to the specified region
/// 2. The sync triggers PENDING flag to be set on sentinel region
/// 3. The PENDING flag can be cleared with clear_pending=true
#[test]
fn test_encryption_meta_sync_latest_api() {
    test_util::init_log_for_test();

    let keyspace_id = 1u32;

    // Setup: start cluster with S3 mock
    let (_base_dir, mut oss, dfs_config) = prepare_dfs("test_encryption_meta_sync_latest");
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

    // Create HTTP client and runtime
    let http_client: Client<HttpConnector> = Client::new();
    let runtime = Runtime::new().unwrap();

    let gen_url = format!(
        "http://{}/encryption-meta-gen?keyspace_id={}",
        status_addr, keyspace_id
    );
    info!("Calling gen API: {}", gen_url);

    let gen_resp = runtime.block_on(async {
        let req = Request::post(&gen_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(
        gen_resp.status(),
        StatusCode::OK,
        "Gen API should return 200 OK"
    );

    let gen_body_bytes = runtime
        .block_on(hyper::body::to_bytes(gen_resp.into_body()))
        .unwrap();
    let gen_response: serde_json::Value = serde_json::from_slice(&gen_body_bytes).unwrap();
    let file_id = gen_response["file_id"]
        .as_u64()
        .expect("file_id should exist");
    info!("Generated new encryption meta with file_id={}", file_id);

    let ks_start_key = api_version::ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = txn_types::Key::from_raw(&ks_start_key).into_encoded();
    let region = pd_client.get_region(&encoded_key).unwrap();
    let sentinel_region_id = region.get_id();
    info!("Sentinel region_id: {}", sentinel_region_id);

    // Call sync-latest API (this should set PENDING on sentinel)
    let sync_url = format!(
        "http://{}/encryption-meta-sync-latest?region_id={}&file_id={}",
        status_addr, sentinel_region_id, file_id
    );
    info!("Calling sync-latest API: {}", sync_url);

    let sync_resp = runtime.block_on(async {
        let req = Request::post(&sync_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(
        sync_resp.status(),
        StatusCode::OK,
        "Sync API should return 200 OK"
    );

    let sync_body_bytes = runtime
        .block_on(hyper::body::to_bytes(sync_resp.into_body()))
        .unwrap();
    let sync_response: serde_json::Value = serde_json::from_slice(&sync_body_bytes).unwrap();
    assert_eq!(
        sync_response["is_sentinel"], true,
        "Should be sentinel region"
    );
    info!("Sync-latest API response: {:?}", sync_response);

    // Verify encryption meta is updated on the shard
    let ok = try_wait(
        || {
            let kvengine = cluster.get_kvengine(node_id);
            if let Some(shard) = kvengine.get_shard(sentinel_region_id) {
                if let Some(meta_bytes) = shard.get_property(kvengine::ENCRYPTION_META_KEY) {
                    let mut meta = EncryptionMeta::default();
                    if meta.merge_from_bytes(&meta_bytes).is_ok() {
                        return meta.get_current().file_id == file_id;
                    }
                }
            }
            false
        },
        30,
    );
    assert!(
        ok,
        "Shard's encryption meta should be updated with new file_id"
    );

    // Verify PENDING flag is set on sentinel region
    let ok = try_wait(
        || {
            let kvengine = cluster.get_kvengine(node_id);
            if let Some(shard) = kvengine.get_shard(sentinel_region_id) {
                if let Some(pending_bytes) =
                    shard.get_property(kvengine::PENDING_ENCRYPTION_ROTATION_KEY)
                {
                    if pending_bytes.len() >= 8 {
                        let pending_file_id =
                            u64::from_le_bytes(pending_bytes[..8].try_into().unwrap());
                        return pending_file_id == file_id;
                    }
                }
            }
            false
        },
        30,
    );
    assert!(
        ok,
        "PENDING flag should be set on sentinel region with file_id"
    );
    info!("PENDING flag verified on sentinel region");

    // Call sync-latest with clear_pending=true to clear PENDING
    let clear_url = format!(
        "http://{}/encryption-meta-sync-latest?region_id={}&file_id={}&clear_pending=true",
        status_addr, sentinel_region_id, file_id
    );
    info!(
        "Calling sync-latest API with clear_pending=true: {}",
        clear_url
    );

    let clear_resp = runtime.block_on(async {
        let req = Request::post(&clear_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(
        clear_resp.status(),
        StatusCode::OK,
        "Clear API should return 200 OK"
    );

    let clear_body_bytes = runtime
        .block_on(hyper::body::to_bytes(clear_resp.into_body()))
        .unwrap();
    let clear_response: serde_json::Value = serde_json::from_slice(&clear_body_bytes).unwrap();
    assert_eq!(clear_response["clear_pending"], true);
    info!("Clear pending API response: {:?}", clear_response);

    // Verify PENDING flag is cleared
    let ok = try_wait(
        || {
            let kvengine = cluster.get_kvengine(node_id);
            if let Some(shard) = kvengine.get_shard(sentinel_region_id) {
                // PENDING is cleared when the property value is empty or not present
                if let Some(pending_bytes) =
                    shard.get_property(kvengine::PENDING_ENCRYPTION_ROTATION_KEY)
                {
                    return pending_bytes.is_empty();
                } else {
                    return true;
                }
            }
            false
        },
        30,
    );
    assert!(ok, "PENDING flag should be cleared on sentinel region");
    info!("PENDING flag cleared successfully");

    // Cleanup
    drop(cluster);
    oss.graceful_shutdown();

    info!("test_encryption_meta_sync_latest_api completed successfully!");
}

/// Test the `/encryption-meta-sentinel-status` API end-to-end.
///
/// This test validates:
/// 1. API returns correct initial status (no PENDING)
/// 2. After sync, API returns PENDING status with correct file_id
/// 3. After clear, API returns no PENDING status
#[test]
fn test_encryption_meta_sentinel_status_api() {
    test_util::init_log_for_test();

    let keyspace_id = 1u32;

    // Setup: start cluster with S3 mock
    let (_base_dir, mut oss, dfs_config) = prepare_dfs("test_encryption_meta_sentinel_status");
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

    // Create HTTP client and runtime
    let http_client: Client<HttpConnector> = Client::new();
    let runtime = Runtime::new().unwrap();

    // Get sentinel region info
    let ks_start_key = api_version::ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = txn_types::Key::from_raw(&ks_start_key).into_encoded();
    let region = pd_client.get_region(&encoded_key).unwrap();
    let sentinel_region_id = region.get_id();
    info!("Sentinel region_id: {}", sentinel_region_id);

    let status_url = format!(
        "http://{}/encryption-meta-sentinel-status?keyspace_id={}",
        status_addr, keyspace_id
    );
    info!("Calling sentinel-status API: {}", status_url);

    let status_resp = runtime.block_on(async {
        let req = Request::get(&status_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(
        status_resp.status(),
        StatusCode::OK,
        "Status API should return 200 OK"
    );

    let status_body_bytes = runtime
        .block_on(hyper::body::to_bytes(status_resp.into_body()))
        .unwrap();
    let status_response: serde_json::Value = serde_json::from_slice(&status_body_bytes).unwrap();

    assert_eq!(status_response["region_id"], sentinel_region_id);
    assert_eq!(status_response["keyspace_id"], keyspace_id);
    assert_eq!(
        status_response["is_pending"], false,
        "Initially should have no PENDING"
    );
    info!("Initial sentinel status: {:?}", status_response);

    // Generate new encryption meta and sync to set PENDING
    let gen_url = format!(
        "http://{}/encryption-meta-gen?keyspace_id={}",
        status_addr, keyspace_id
    );
    let gen_resp = runtime.block_on(async {
        let req = Request::post(&gen_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    let gen_body_bytes = runtime
        .block_on(hyper::body::to_bytes(gen_resp.into_body()))
        .unwrap();
    let gen_response: serde_json::Value = serde_json::from_slice(&gen_body_bytes).unwrap();
    let file_id = gen_response["file_id"]
        .as_u64()
        .expect("file_id should exist");
    info!("Generated new encryption meta with file_id={}", file_id);

    // Sync to sentinel region (this sets PENDING)
    let sync_url = format!(
        "http://{}/encryption-meta-sync-latest?region_id={}&file_id={}",
        status_addr, sentinel_region_id, file_id
    );
    let sync_resp = runtime.block_on(async {
        let req = Request::post(&sync_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(sync_resp.status(), StatusCode::OK);
    info!("Synced encryption meta to sentinel region");

    // Wait and verify sentinel status shows PENDING
    let ok = try_wait(
        || {
            let status_resp = runtime.block_on(async {
                let req = Request::get(&status_url).body(Body::empty()).unwrap();
                http_client.request(req).await.unwrap()
            });
            let status_body_bytes = runtime
                .block_on(hyper::body::to_bytes(status_resp.into_body()))
                .unwrap();
            let status_response: serde_json::Value =
                serde_json::from_slice(&status_body_bytes).unwrap();

            status_response["is_pending"] == true
                && status_response["pending_file_id"].as_u64() == Some(file_id)
        },
        30,
    );
    assert!(
        ok,
        "Sentinel status should show PENDING with correct file_id"
    );
    info!("Sentinel status shows PENDING with file_id={}", file_id);

    // Clear PENDING flag
    let clear_url = format!(
        "http://{}/encryption-meta-sync-latest?region_id={}&file_id={}&clear_pending=true",
        status_addr, sentinel_region_id, file_id
    );
    let clear_resp = runtime.block_on(async {
        let req = Request::post(&clear_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(clear_resp.status(), StatusCode::OK);
    info!("Cleared PENDING flag");

    // Verify sentinel status shows no PENDING
    let ok = try_wait(
        || {
            let status_resp = runtime.block_on(async {
                let req = Request::get(&status_url).body(Body::empty()).unwrap();
                http_client.request(req).await.unwrap()
            });
            let status_body_bytes = runtime
                .block_on(hyper::body::to_bytes(status_resp.into_body()))
                .unwrap();
            let status_response: serde_json::Value =
                serde_json::from_slice(&status_body_bytes).unwrap();

            status_response["is_pending"] == false
        },
        30,
    );
    assert!(ok, "Sentinel status should show no PENDING after clear");
    info!("Sentinel status shows no PENDING after clear");

    // Cleanup
    drop(cluster);
    oss.graceful_shutdown();

    info!("test_encryption_meta_sentinel_status_api completed successfully!");
}

/// Test that data remains accessible after key rotation.
///
/// This test validates:
/// 1. Data written before rotation can still be read after rotation
/// 2. Data written after rotation uses the new key and can be read correctly
/// 3. Both old and new data coexist and are accessible
#[test]
fn test_key_rotation_data_accessibility() {
    test_util::init_log_for_test();

    let keyspace_id = 1u32;

    // Setup: start cluster with S3 mock
    let (_base_dir, mut oss, dfs_config) = prepare_dfs("test_key_rotation_data_accessibility");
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

    // Get sentinel region info
    let ks_start_key = api_version::ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = txn_types::Key::from_raw(&ks_start_key).into_encoded();
    let region = pd_client.get_region(&encoded_key).unwrap();
    let sentinel_region_id = region.get_id();
    info!("Sentinel region_id: {}", sentinel_region_id);

    // Get initial encryption meta file_id
    let initial_file_id = {
        let kvengine = cluster.get_kvengine(node_id);
        let shard = kvengine.get_shard(sentinel_region_id).unwrap();
        let meta_bytes = shard.get_property(kvengine::ENCRYPTION_META_KEY).unwrap();
        let mut meta = EncryptionMeta::default();
        meta.merge_from_bytes(&meta_bytes).unwrap();
        meta.get_current().file_id
    };
    info!("Initial encryption meta file_id: {}", initial_file_id);

    // Write data with old key (before rotation)
    let old_key_gen = move |i: usize| -> Vec<u8> {
        let mut key = crate::get_keyspace_prefix(keyspace_id);
        key.extend(format!("old_key_{:08}", i).into_bytes());
        key
    };
    let old_val_gen = |i: usize| -> Vec<u8> { format!("old_value_{:08}", i).into_bytes() };

    client.put_kv(0..10, old_key_gen, old_val_gen);
    info!("Written 10 old data entries");

    // Flush memtable to ensure data is written to SST with old key
    cluster.flush_memtable(sentinel_region_id).unwrap();
    let ok =
        cluster.wait_for_memtable_flushed(sentinel_region_id, std::time::Duration::from_secs(10));
    assert!(ok, "Memtable should be flushed");
    info!("Memtable flushed after writing old data");

    // Create HTTP client and runtime
    let http_client: Client<HttpConnector> = Client::new();
    let runtime = Runtime::new().unwrap();

    // Wait a bit to ensure key_age > 0 when checking max_key_age=0
    // Use 2 seconds to avoid flakiness in CI under high load
    std::thread::sleep(std::time::Duration::from_secs(2));

    // Force key rotation using encryption-meta-gen API with max_key_age=0
    let gen_url = format!(
        "http://{}/encryption-meta-gen?keyspace_id={}&max_key_age=0",
        status_addr, keyspace_id
    );
    info!("Calling gen API with max_key_age=0: {}", gen_url);

    let gen_resp = runtime.block_on(async {
        let req = Request::post(&gen_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(
        gen_resp.status(),
        StatusCode::OK,
        "Gen API should return 200 OK"
    );

    let gen_body_bytes = runtime
        .block_on(hyper::body::to_bytes(gen_resp.into_body()))
        .unwrap();
    let gen_response: serde_json::Value = serde_json::from_slice(&gen_body_bytes).unwrap();
    let new_file_id = gen_response["file_id"]
        .as_u64()
        .expect("file_id should exist");
    let new_data_key_id = gen_response["data_key_id"]
        .as_u64()
        .expect("data_key_id should exist");
    let rotated = gen_response["rotated"].as_bool().unwrap_or(false);
    info!(
        "Key rotation result: file_id={}, data_key_id={}, rotated={}",
        new_file_id, new_data_key_id, rotated
    );
    assert!(rotated, "Key should be rotated with max_key_age=0");
    assert_ne!(
        new_file_id, initial_file_id,
        "New file_id should be different from initial"
    );

    // Sync the new encryption meta to sentinel region
    let sync_url = format!(
        "http://{}/encryption-meta-sync-latest?region_id={}&file_id={}",
        status_addr, sentinel_region_id, new_file_id
    );
    info!("Calling sync-latest API: {}", sync_url);

    let sync_resp = runtime.block_on(async {
        let req = Request::post(&sync_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(
        sync_resp.status(),
        StatusCode::OK,
        "Sync API should return 200 OK"
    );

    // Wait for shard to update encryption meta
    let ok = try_wait(
        || {
            let kvengine = cluster.get_kvengine(node_id);
            if let Some(shard) = kvengine.get_shard(sentinel_region_id) {
                if let Some(meta_bytes) = shard.get_property(kvengine::ENCRYPTION_META_KEY) {
                    let mut meta = EncryptionMeta::default();
                    if meta.merge_from_bytes(&meta_bytes).is_ok() {
                        return meta.get_current().file_id == new_file_id;
                    }
                }
            }
            false
        },
        30,
    );
    assert!(
        ok,
        "Shard's encryption meta should be updated with new file_id"
    );
    info!("Shard updated with new encryption meta");

    // Verify shard's encryption_key is updated to new key
    {
        let kvengine = cluster.get_kvengine(node_id);
        let shard = kvengine.get_shard(sentinel_region_id).unwrap();
        let current_key = shard
            .get_encryption_key()
            .expect("should have encryption key");
        assert_eq!(
            current_key.get_key_id() as u64,
            new_data_key_id,
            "Shard's encryption key should be updated to new key"
        );
        info!(
            "Verified shard's encryption_key is updated to new data_key_id={}",
            new_data_key_id
        );
    }

    // Write data with new key (after rotation)
    let new_key_gen = move |i: usize| -> Vec<u8> {
        let mut key = crate::get_keyspace_prefix(keyspace_id);
        key.extend(format!("new_key_{:08}", i).into_bytes());
        key
    };
    let new_val_gen = |i: usize| -> Vec<u8> { format!("new_value_{:08}", i).into_bytes() };

    client.put_kv(0..10, new_key_gen, new_val_gen);
    info!("Written 10 new data entries");

    // Flush memtable to ensure new data is written to SST with new key
    cluster.flush_memtable(sentinel_region_id).unwrap();
    let ok =
        cluster.wait_for_memtable_flushed(sentinel_region_id, std::time::Duration::from_secs(10));
    assert!(ok, "Memtable should be flushed");
    info!("Memtable flushed after writing new data");

    // Verify old data can still be read
    let read_ts = client.get_ts().into_inner();
    for i in 0..10 {
        let mut key = crate::get_keyspace_prefix(keyspace_id);
        key.extend(format!("old_key_{:08}", i).into_bytes());
        let expected_value = format!("old_value_{:08}", i).into_bytes();

        let result = client.get_key_version(&key, read_ts);
        assert!(result.is_ok(), "Should be able to read old key {}", i);
        let value = result.unwrap();
        assert!(value.is_some(), "Old data {} should exist", i);
        assert_eq!(
            value.unwrap(),
            expected_value,
            "Old data value {} should match",
            i
        );
    }
    info!("All 10 old data entries verified");

    // Verify new data can be read
    for i in 0..10 {
        let mut key = crate::get_keyspace_prefix(keyspace_id);
        key.extend(format!("new_key_{:08}", i).into_bytes());
        let expected_value = format!("new_value_{:08}", i).into_bytes();

        let result = client.get_key_version(&key, read_ts);
        assert!(result.is_ok(), "Should be able to read new key {}", i);
        let value = result.unwrap();
        assert!(value.is_some(), "New data {} should exist", i);
        assert_eq!(
            value.unwrap(),
            expected_value,
            "New data value {} should match",
            i
        );
    }
    info!("All 10 new data entries verified");

    // Verify encryption meta structure
    let kvengine = cluster.get_kvengine(node_id);
    let shard = kvengine.get_shard(sentinel_region_id).unwrap();
    let meta_bytes = shard.get_property(kvengine::ENCRYPTION_META_KEY).unwrap();
    let mut final_meta = EncryptionMeta::default();
    final_meta.merge_from_bytes(&meta_bytes).unwrap();

    assert!(
        final_meta.data_keys.len() >= 2,
        "data_keys should contain at least old and new keys, got {}",
        final_meta.data_keys.len()
    );
    assert!(
        !final_meta.history.is_empty(),
        "history should contain old epoch"
    );
    assert_eq!(
        final_meta.get_current().data_key_id as u64,
        new_data_key_id,
        "current epoch should point to new data_key_id"
    );
    info!(
        "Encryption meta verified: data_keys={}, history_len={}",
        final_meta.data_keys.len(),
        final_meta.history.len()
    );

    // Cleanup
    drop(kvengine);
    drop(shard);
    drop(cluster);
    oss.graceful_shutdown();

    info!("test_key_rotation_data_accessibility completed successfully!");
}

/// Test that data remains accessible after multiple key rotations.
///
/// This test validates:
/// 1. Each rotation produces a new data key
/// 2. Data from all epochs (before and after each rotation) remains accessible
/// 3. EncryptionMeta correctly tracks all historical keys
#[test]
fn test_multiple_rotations_data_accessibility() {
    test_util::init_log_for_test();

    let keyspace_id = 1u32;
    let num_rotations = 3;

    // Setup: start cluster with S3 mock
    let (_base_dir, mut oss, dfs_config) = prepare_dfs("test_multiple_rotations_data");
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

    // Get sentinel region info
    let ks_start_key = api_version::ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = txn_types::Key::from_raw(&ks_start_key).into_encoded();
    let region = pd_client.get_region(&encoded_key).unwrap();
    let sentinel_region_id = region.get_id();
    info!("Sentinel region_id: {}", sentinel_region_id);

    // Create HTTP client and runtime
    let http_client: Client<HttpConnector> = Client::new();
    let runtime = Runtime::new().unwrap();

    // Store rotation numbers for later verification
    let mut all_rotations: Vec<usize> = Vec::new();
    let mut data_key_ids: Vec<u64> = Vec::new();

    // Get initial data_key_id
    {
        let kvengine = cluster.get_kvengine(node_id);
        let shard = kvengine.get_shard(sentinel_region_id).unwrap();
        let meta_bytes = shard.get_property(kvengine::ENCRYPTION_META_KEY).unwrap();
        let mut meta = EncryptionMeta::default();
        meta.merge_from_bytes(&meta_bytes).unwrap();
        data_key_ids.push(meta.get_current().data_key_id as u64);
        info!("Initial data_key_id: {}", data_key_ids[0]);
    }

    // Perform multiple rotations, writing data after each one
    for rotation in 0..=num_rotations {
        info!("=== Rotation {} ===", rotation);

        // Write data for this epoch using key/val generators
        let epoch_key_gen = {
            let r = rotation;
            let ks_id = keyspace_id;
            move |i: usize| -> Vec<u8> {
                let mut key = crate::get_keyspace_prefix(ks_id);
                key.extend(format!("epoch{}_key_{:08}", r, i).into_bytes());
                key
            }
        };
        let epoch_val_gen = {
            let r = rotation;
            move |i: usize| -> Vec<u8> { format!("epoch{}_value_{:08}", r, i).into_bytes() }
        };

        client.put_kv(0..5, epoch_key_gen, epoch_val_gen);
        info!("Written 5 data entries for epoch {}", rotation);
        all_rotations.push(rotation);

        // Flush memtable
        cluster.flush_memtable(sentinel_region_id).unwrap();
        let ok = cluster
            .wait_for_memtable_flushed(sentinel_region_id, std::time::Duration::from_secs(10));
        assert!(ok, "Memtable should be flushed");

        // Perform rotation (except for the last iteration)
        if rotation < num_rotations {
            // Wait a bit to ensure key_age > 0 when checking max_key_age=0
            // Use 2 seconds to avoid flakiness in CI under high load
            std::thread::sleep(std::time::Duration::from_secs(2));

            // Force key rotation
            let gen_url = format!(
                "http://{}/encryption-meta-gen?keyspace_id={}&max_key_age=0",
                status_addr, keyspace_id
            );
            let gen_resp = runtime.block_on(async {
                let req = Request::post(&gen_url).body(Body::empty()).unwrap();
                http_client.request(req).await.unwrap()
            });
            assert_eq!(gen_resp.status(), StatusCode::OK);

            let gen_body_bytes = runtime
                .block_on(hyper::body::to_bytes(gen_resp.into_body()))
                .unwrap();
            let gen_response: serde_json::Value = serde_json::from_slice(&gen_body_bytes).unwrap();
            let new_file_id = gen_response["file_id"].as_u64().unwrap();
            let new_data_key_id = gen_response["data_key_id"].as_u64().unwrap();
            let rotated = gen_response["rotated"].as_bool().unwrap_or(false);

            info!(
                "Rotation {}: file_id={}, data_key_id={}, rotated={}",
                rotation + 1,
                new_file_id,
                new_data_key_id,
                rotated
            );
            assert!(rotated, "Key should be rotated");

            // Verify new key is different from all previous keys
            assert!(
                !data_key_ids.contains(&new_data_key_id),
                "New data_key_id should be unique"
            );
            data_key_ids.push(new_data_key_id);

            // Sync to sentinel region
            let sync_url = format!(
                "http://{}/encryption-meta-sync-latest?region_id={}&file_id={}",
                status_addr, sentinel_region_id, new_file_id
            );
            let sync_resp = runtime.block_on(async {
                let req = Request::post(&sync_url).body(Body::empty()).unwrap();
                http_client.request(req).await.unwrap()
            });
            assert_eq!(sync_resp.status(), StatusCode::OK);

            // Wait for shard to update
            let ok = try_wait(
                || {
                    let kvengine = cluster.get_kvengine(node_id);
                    if let Some(shard) = kvengine.get_shard(sentinel_region_id) {
                        if let Some(meta_bytes) = shard.get_property(kvengine::ENCRYPTION_META_KEY)
                        {
                            let mut meta = EncryptionMeta::default();
                            if meta.merge_from_bytes(&meta_bytes).is_ok() {
                                return meta.get_current().file_id == new_file_id;
                            }
                        }
                    }
                    false
                },
                30,
            );
            assert!(ok, "Shard should update with new encryption meta");

            // Verify shard's encryption_key is updated to new key
            {
                let kvengine = cluster.get_kvengine(node_id);
                let shard = kvengine.get_shard(sentinel_region_id).unwrap();
                let current_key = shard
                    .get_encryption_key()
                    .expect("should have encryption key");
                assert_eq!(
                    current_key.get_key_id() as u64,
                    new_data_key_id,
                    "Shard's encryption key should be updated to new key"
                );
                info!(
                    "Verified shard's encryption_key is updated to new data_key_id={}",
                    new_data_key_id
                );
            }

            // Clear the PENDING flag to allow the next rotation.
            // PENDING is auto-set when ENCRYPTION_META_KEY is written to sentinel region.
            // We must clear it before the next rotation to avoid "rotation pending
            // conflict".
            let clear_pending_url = format!(
                "http://{}/encryption-meta-sync-latest?region_id={}&file_id={}&clear_pending=true",
                status_addr, sentinel_region_id, new_file_id
            );
            let clear_resp = runtime.block_on(async {
                let req = Request::post(&clear_pending_url)
                    .body(Body::empty())
                    .unwrap();
                http_client.request(req).await.unwrap()
            });
            assert_eq!(
                clear_resp.status(),
                StatusCode::OK,
                "Failed to clear PENDING flag"
            );
            info!("Cleared PENDING flag for rotation {}", rotation + 1);
        }
    }

    info!(
        "=== Verifying all data across {} epochs ===",
        num_rotations + 1
    );

    // Verify all data from all epochs can still be read
    let read_ts = client.get_ts().into_inner();
    for &rotation in &all_rotations {
        for i in 0..5 {
            let mut key = crate::get_keyspace_prefix(keyspace_id);
            key.extend(format!("epoch{}_key_{:08}", rotation, i).into_bytes());
            let expected_value = format!("epoch{}_value_{:08}", rotation, i).into_bytes();

            let result = client.get_key_version(&key, read_ts);
            assert!(
                result.is_ok(),
                "Should be able to read key from epoch {}",
                rotation
            );
            let value = result.unwrap();
            assert!(value.is_some(), "Data from epoch {} should exist", rotation);
            assert_eq!(
                value.unwrap(),
                expected_value,
                "Data value from epoch {} should match",
                rotation
            );
        }
        info!("Verified 5 data entries from epoch {}", rotation);
    }

    // Verify encryption meta structure
    let kvengine = cluster.get_kvengine(node_id);
    let shard = kvengine.get_shard(sentinel_region_id).unwrap();
    let meta_bytes = shard.get_property(kvengine::ENCRYPTION_META_KEY).unwrap();
    let mut final_meta = EncryptionMeta::default();
    final_meta.merge_from_bytes(&meta_bytes).unwrap();

    assert_eq!(
        final_meta.data_keys.len(),
        num_rotations + 1,
        "data_keys should contain all {} keys",
        num_rotations + 1
    );
    assert_eq!(
        final_meta.history.len(),
        num_rotations,
        "history should contain {} old epochs",
        num_rotations
    );

    // Verify all data_key_ids are present in the meta
    for key_id in &data_key_ids {
        assert!(
            final_meta.data_keys.contains_key(&(*key_id as u32)),
            "data_keys should contain key_id {}",
            key_id
        );
    }

    info!(
        "Final encryption meta: data_keys={}, history_len={}, current_key_id={}",
        final_meta.data_keys.len(),
        final_meta.history.len(),
        final_meta.get_current().data_key_id
    );

    // Cleanup
    drop(kvengine);
    drop(shard);
    drop(cluster);
    oss.graceful_shutdown();

    info!("test_multiple_rotations_data_accessibility completed successfully!");
}

/// Test that clear_pending validates file_id matches the pending rotation.
///
/// This test validates:
/// 1. clear_pending with mismatched file_id returns 409 CONFLICT
/// 2. clear_pending with no pending rotation returns 409 CONFLICT
/// 3. clear_pending with correct file_id succeeds
#[test]
fn test_clear_pending_file_id_validation() {
    test_util::init_log_for_test();

    let keyspace_id = 1u32;

    // Setup: start cluster with S3 mock
    let (_base_dir, mut oss, dfs_config) = prepare_dfs("test_clear_pending_file_id_validation");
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

    // Get sentinel region info
    let ks_start_key = api_version::ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    let encoded_key = txn_types::Key::from_raw(&ks_start_key).into_encoded();
    let region = pd_client.get_region(&encoded_key).unwrap();
    let sentinel_region_id = region.get_id();
    info!("Sentinel region_id: {}", sentinel_region_id);

    // Create HTTP client and runtime
    let http_client: Client<HttpConnector> = Client::new();
    let runtime = Runtime::new().unwrap();

    // Test 1: clear_pending with no pending rotation should return CONFLICT
    info!("Test 1: clear_pending with no pending rotation");
    let clear_url = format!(
        "http://{}/encryption-meta-sync-latest?region_id={}&file_id={}&clear_pending=true",
        status_addr, sentinel_region_id, 99999
    );
    let clear_resp = runtime.block_on(async {
        let req = Request::post(&clear_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(
        clear_resp.status(),
        StatusCode::CONFLICT,
        "clear_pending with no pending should return CONFLICT"
    );
    let body_bytes = runtime
        .block_on(hyper::body::to_bytes(clear_resp.into_body()))
        .unwrap();
    let body_str = String::from_utf8_lossy(&body_bytes);
    assert!(
        body_str.contains("no pending encryption rotation"),
        "Error message should mention no pending: {}",
        body_str
    );
    info!("Test 1 passed: no pending returns CONFLICT");

    // Trigger a key rotation to create a pending state
    std::thread::sleep(std::time::Duration::from_secs(2));
    let gen_url = format!(
        "http://{}/encryption-meta-gen?keyspace_id={}&max_key_age=0",
        status_addr, keyspace_id
    );
    let gen_resp = runtime.block_on(async {
        let req = Request::post(&gen_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(gen_resp.status(), StatusCode::OK);

    let gen_body_bytes = runtime
        .block_on(hyper::body::to_bytes(gen_resp.into_body()))
        .unwrap();
    let gen_response: serde_json::Value = serde_json::from_slice(&gen_body_bytes).unwrap();
    let new_file_id = gen_response["file_id"].as_u64().unwrap();
    info!("Generated new encryption meta with file_id={}", new_file_id);

    // Sync to sentinel region (this sets PENDING)
    let sync_url = format!(
        "http://{}/encryption-meta-sync-latest?region_id={}&file_id={}",
        status_addr, sentinel_region_id, new_file_id
    );
    let sync_resp = runtime.block_on(async {
        let req = Request::post(&sync_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(sync_resp.status(), StatusCode::OK);

    // Wait for PENDING to be set
    let ok = try_wait(
        || {
            let kvengine = cluster.get_kvengine(node_id);
            if let Some(shard) = kvengine.get_shard(sentinel_region_id) {
                return shard
                    .get_property(kvengine::PENDING_ENCRYPTION_ROTATION_KEY)
                    .is_some();
            }
            false
        },
        30,
    );
    assert!(ok, "PENDING should be set after sync");
    info!("PENDING is set");

    // Test 2: clear_pending with mismatched file_id should return CONFLICT
    info!("Test 2: clear_pending with mismatched file_id");
    let wrong_file_id = new_file_id + 1;
    let clear_url = format!(
        "http://{}/encryption-meta-sync-latest?region_id={}&file_id={}&clear_pending=true",
        status_addr, sentinel_region_id, wrong_file_id
    );
    let clear_resp = runtime.block_on(async {
        let req = Request::post(&clear_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(
        clear_resp.status(),
        StatusCode::CONFLICT,
        "clear_pending with wrong file_id should return CONFLICT"
    );
    let body_bytes = runtime
        .block_on(hyper::body::to_bytes(clear_resp.into_body()))
        .unwrap();
    let body_str = String::from_utf8_lossy(&body_bytes);
    assert!(
        body_str.contains("file_id mismatch"),
        "Error message should mention file_id mismatch: {}",
        body_str
    );
    info!("Test 2 passed: mismatched file_id returns CONFLICT");

    // Test 3: clear_pending with correct file_id should succeed
    info!("Test 3: clear_pending with correct file_id");
    let clear_url = format!(
        "http://{}/encryption-meta-sync-latest?region_id={}&file_id={}&clear_pending=true",
        status_addr, sentinel_region_id, new_file_id
    );
    let clear_resp = runtime.block_on(async {
        let req = Request::post(&clear_url).body(Body::empty()).unwrap();
        http_client.request(req).await.unwrap()
    });
    assert_eq!(
        clear_resp.status(),
        StatusCode::OK,
        "clear_pending with correct file_id should succeed"
    );
    info!("Test 3 passed: correct file_id succeeds");

    // Verify PENDING is cleared
    let ok = try_wait(
        || {
            let kvengine = cluster.get_kvengine(node_id);
            if let Some(shard) = kvengine.get_shard(sentinel_region_id) {
                let pending = shard.get_property(kvengine::PENDING_ENCRYPTION_ROTATION_KEY);
                return pending.is_none() || pending.unwrap().is_empty();
            }
            false
        },
        30,
    );
    assert!(ok, "PENDING should be cleared after clear_pending");
    info!("PENDING is cleared");

    // Cleanup
    drop(cluster);
    oss.graceful_shutdown();

    info!("test_clear_pending_file_id_validation completed successfully!");
}
