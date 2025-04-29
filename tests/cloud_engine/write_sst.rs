// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{iter::FromIterator, sync::Arc, time::Duration};

use api_version::api_v2::DEFAULT_KEYSPACE_ID;
use bytes::{BufMut, BytesMut}; 
use cloud_server::status_server::SstMeta;
use cloud_worker::{CloudWorker, Config as WorkerConfig};
use futures::executor::block_on;
use http::{Method, Request, StatusCode};
use hyper::{client::HttpConnector, Body, Client};
use kvengine::dfs::{DFSConfig, Options, S3Fs}; 
use pd_client::PdClient;
use serde_json::{json, Value as JsonValue};
use test_cloud_server::{
    alloc_node_id_vec,
    client::ClusterClient, 
    oss::ObjectStorageService,
    ServerClusterBuilder,
    TikvWorkerOptions,
};
use test_pd_client::{PdWrapper, TestPdClient}; 
use tikv::config::TikvConfig; 
use tikv_client::RawClient; 
use tikv_util::info;

use crate::{alloc_node_id, i_to_key_with_keyspace, i_to_val}; 

const CLUSTER_ID: u64 = 10003; 
const DATA_SIZE: usize = 50;
const NODES_SIZE: usize = 1; 
const WAL_TARGET_SIZE: tikv_util::config::ReadableSize = tikv_util::config::ReadableSize::mb(1);

#[test]
fn test_write_sst() {
    test_util::init_log_for_test();

    let base_dir = tempfile::Builder::new()
        .prefix("test_write_sst")
        .tempdir()
        .unwrap();

    // Start mock S3 service
    let oss_dir = base_dir.path().join("oss");
    let mut oss = ObjectStorageService::new(oss_dir.clone());
    oss.start_server();

    // Configure DFS (used by both TiKV and Worker)
    let dfs_config = DFSConfig {
        prefix: "test_write_sst".to_string(),
        s3_endpoint: format!("http://127.0.0.1:{}", oss.port()),
        s3_key_id: "admin".to_string(),
        s3_secret_key: "admin".to_string(),
        s3_bucket: "test_write_sst".to_string(),
        s3_region: "local".to_string(),
        zstd_compression_level: "3".to_string(),
        ..Default::default()
    };

    // Start TiKV cluster (provides PD)
    let nodes = Vec::from_iter((0..NODES_SIZE).map(|_| alloc_node_id()));
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone(); // Use the same DFS config
        conf.rfengine.target_file_size = WAL_TARGET_SIZE;
    })
    .pd_server_cnt(1)
    .tikv_worker_cnt(1)
    .build();
    let dfs = cluster.get_dfs().unwrap();
    let runtime = dfs.get_runtime();
    cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], NODES_SIZE);
    let mut tikv_client = cluster.new_client(); // Get client for later use if needed
    let pd_client = tikv_client.pd_client.clone();

    // Generate data
    let kvs: Vec<_> = (0..DATA_SIZE)
        .map(|i| (i_to_key_with_keyspace(DEFAULT_KEYSPACE_ID)(i), i_to_val(i)))
        .collect();

    // Encode data
    let mut body_buf = BytesMut::new();
    for (key, val) in &kvs {
        body_buf.put_u16_le(key.len() as u16);
        body_buf.put_slice(key);
        body_buf.put_u32_le(val.len() as u32);
        body_buf.put_slice(val);
    }
    let body_bytes = body_buf.freeze();

    // Send PUT /write_sst request
    // Use the cluster's PD client to get timestamp
    let commit_ts = runtime.block_on(pd_client.get_tso()).unwrap().into_inner();
    let write_url = format!(
        "http://{}/write_sst?cluster_id={}&commit_ts={}",
        cluster.tikv_worker_endpoints()[0],
        CLUSTER_ID,
        commit_ts
    );
    let http_client = Client::new();

    let req = Request::builder()
        .method(Method::PUT)
        .uri(&write_url)
        .header("Content-Type", "application/octet-stream")
        .body(Body::from(body_bytes.clone()))
        .expect("Failed to build request");

    let resp = runtime
        .block_on(http_client.request(req))
        .expect("Failed to send write_sst request");
    assert!(
        resp.status() == StatusCode::OK,
        "write_sst request failed: {:?}",
        resp.status()
    );

    // Read response body into bytes for JSON parsing
    let bytes = runtime
        .block_on(hyper::body::to_bytes(resp.into_body()))
        .expect("Failed to read response body");

    // Parse SstMeta from response
    let resp_body: JsonValue =
        serde_json::from_slice(&bytes).expect("Failed to parse JSON response");
    let sst_meta_json = resp_body
        .get("sst_meta")
        .expect("Response should contain 'sst_meta'");
    let sst_meta: SstMeta =
        serde_json::from_value(sst_meta_json.clone()).expect("Failed to parse SstMeta from JSON");

    // Get region info for ingestion
    let target_key = kvs[0].0.clone();
    // Use the PD client obtained earlier
    let region_result = pd_client.get_region(&target_key);
    let region = region_result.expect("Failed to get region for ingestion");
    let region_id = region.get_id();
    let epoch = region.get_region_epoch().clone();

    // Send /ingest_s3 request to TiKV node
    let node_id = nodes[0];
    let status_addr = cluster.status_addr(node_id);
    let ingest_url = format!(
        "http://{}/ingest_s3?cluster_id={}&region_id={}&epoch_version={}",
        status_addr,
        CLUSTER_ID,
        region_id,
        epoch.get_version()
    );
    let req_body = json!(sst_meta).to_string();

    let ingest_req = Request::builder()
        .method(Method::POST)
        .uri(&ingest_url)
        .header("Content-Type", "application/json")
        .body(Body::from(req_body))
        .expect("Failed to build ingest_s3 request");

    let ingest_resp = runtime
        .block_on(http_client.request(ingest_req))
        .expect("Failed to send ingest_s3 request");
    assert!(
        ingest_resp.status().is_success(),
        "ingest_s3 request failed: {:?}",
        ingest_resp.body()
    );

    // Verify data in TiKV
    std::thread::sleep(Duration::from_secs(3)); // Wait a bit

    for (key, expected_val) in &kvs {
        let (val, _) = tikv_client.must_get_key(&key, tikv_util::time::Instant::now());
        assert_eq!(
            val,
            *expected_val,
            "Value mismatch for key {:?} after ingestion",
            String::from_utf8_lossy(key)
        );
    }

    // Cleanup
    cluster.stop(); // Stop the TiKV cluster
    oss.shutdown();
}
