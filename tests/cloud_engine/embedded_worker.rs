// Copyright 2026 PingCAP, Inc.

//! Integration tests for tikv-server's in-process embedded worker.
//!
//! `cmd/tikv-server` always builds the embedded worker and attaches it via
//! `TikvServer::set_embedded_worker` before `run()`. These tests reproduce
//! the same wiring from inside the test cluster — the `before_run_server`
//! hook constructs the embedded worker and calls the setter — so they
//! exercise the actual code paths that production uses.

use std::{
    iter::FromIterator,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::{BufMut, BytesMut};
use cloud_server::status_server::SstMeta;
use cloud_worker::{
    EmbeddedWorkerConfig, build_embedded_worker, schema_manager, worker_scaler::WorkerScalerConfig,
};
use http::{Method, Request, StatusCode};
use hyper::{Body, Client};
use kvengine::dfs::DFSConfig;
use load_data::task::LoadDataConfig;
use serde_json::Value as JsonValue;
use test_cloud_server::{ServerClusterBuilder, alloc_node_id_vec, oss::ObjectStorageService};
use tikv::config::TikvConfig;

use crate::{alloc_node_id, i_to_key_with_keyspace, i_to_val};

const NODES_SIZE: usize = 1;

/// Boot a 1-node cluster that has no dedicated tikv-worker pod.
/// `with_embedded` controls whether the embedded worker is attached via
/// `before_run_server`.
fn start_cluster(
    base_dir: &tempfile::TempDir,
    with_embedded: bool,
    schema_manager_enabled: bool,
) -> (test_cloud_server::ServerCluster, ObjectStorageService) {
    let oss_dir = base_dir.path().join("oss");
    let mut oss = ObjectStorageService::new(oss_dir);
    oss.start_server();
    let dfs_config = DFSConfig {
        prefix: "test_embedded_worker".to_string(),
        s3_endpoint: format!("http://127.0.0.1:{}", oss.port()),
        s3_key_id: "admin".to_string(),
        s3_secret_key: "admin".to_string(),
        s3_bucket: "test_embedded_worker".to_string(),
        s3_region: "local".to_string(),
        zstd_compression_level: "3".to_string(),
        ..Default::default()
    };
    let nodes = Vec::from_iter((0..NODES_SIZE).map(|_| alloc_node_id()));
    let mut builder = ServerClusterBuilder::new(nodes.clone(), move |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.schema_manager_enabled = schema_manager_enabled;
    })
    .pd_server_cnt(1)
    .tikv_worker_cnt(0);

    if with_embedded {
        // Attach the embedded worker between TikvServer::setup() and run().
        // This mirrors what cmd/tikv-server's main does.
        let captured: Arc<Mutex<Option<cloud_server::EmbeddedWorkerHandle>>> =
            Arc::new(Mutex::new(None));
        let captured_clone = captured.clone();
        builder = builder.before_run_server(move |_node_id, server| {
            let cfg = server.config();
            let cluster_id = server.pd_client().get_cluster_id().expect("get_cluster_id");
            let block_size = server.kv_engine().opts.table_builder_options.block_size;
            let compression_lvl = cfg
                .dfs
                .zstd_compression_level
                .parse()
                .expect("zstd_compression_level");
            let mut sm_cfg = schema_manager::SchemaManagerConfig::default();
            sm_cfg.enabled = cfg.schema_manager_enabled;
            sm_cfg.dir = std::path::Path::new(&cfg.storage.data_dir).join("schema-manager");
            let embedded_cfg = EmbeddedWorkerConfig {
                cluster_id,
                block_size,
                compression_lvl,
                checksum_type: kvengine::table::ChecksumType::default(),
                schema_manager: sm_cfg,
                pd_endpoints: cfg.pd.endpoints.clone(),
                worker_scaler: WorkerScalerConfig::default(),
                load_data: LoadDataConfig::default(),
                data_dir: std::path::PathBuf::from(&cfg.storage.data_dir),
            };
            let handle = build_embedded_worker(
                embedded_cfg,
                server.pd_client().clone(),
                server.dfs().clone(),
                server.kv_engine().get_encryption_key_manager(),
                server.master_key().clone(),
                server.security_mgr().clone(),
                cfg.security.clone(),
                server.kv_engine().columnar_meta_cache(),
                None, // worker_scaler intentionally not built in tests
            );
            *captured_clone.lock().unwrap() = Some(handle.clone());
            server.set_embedded_worker(handle);
        });
    }

    let cluster = builder.build();
    (cluster, oss)
}

/// Same key/value generation as the existing `write_sst` test, kept in sync
/// so the two tests exercise the same chunk-encoding code path.
fn build_write_sst_body(keyspace_id: u32, count: usize) -> bytes::Bytes {
    let i_to_tidb_key = i_to_key_with_keyspace(keyspace_id);
    let mut buf = BytesMut::new();
    for i in 0..count {
        let key = i_to_tidb_key(i);
        let val = i_to_val(i);
        buf.put_u16_le(key.len() as u16);
        buf.put_slice(&key);
        buf.put_u32_le(val.len() as u32);
        buf.put_slice(&val);
    }
    buf.freeze()
}

#[test]
fn test_embedded_worker_routes_return_404_when_not_attached() {
    // When no embedded worker is attached (the legacy mode where a separate
    // tikv-worker pod still exists), the status-server routes must return
    // 404 instead of crashing or returning 500.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_404")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ false, false);
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let client = Client::new();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let resp = runtime.block_on(async {
        for path in [
            "/write_sst?cluster_id=0&commit_ts=0",
            "/txn_chunk?keyspace_id=0",
            "/load_data?cluster_id=0",
        ] {
            let method = if path.starts_with("/write_sst") {
                Method::PUT
            } else {
                Method::POST
            };
            let req = Request::builder()
                .method(method)
                .uri(format!("http://{status_addr}{path}"))
                .body(Body::from("ignored"))
                .unwrap();
            let resp = client.request(req).await.unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::NOT_FOUND,
                "path {path} should be 404 when embedded worker is absent",
            );
        }
        true
    });
    assert!(resp);
}

#[test]
fn test_embedded_worker_load_data_returns_503_when_worker_scaler_disabled() {
    // Embedded worker IS attached, but it was built with `worker_scaler =
    // None`. The /load_data endpoint must return 503 with the operator
    // hint, not silently drop or panic.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_load_data_503")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let client = Client::new();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (status, body_str) = runtime.block_on(async {
        let req = Request::builder()
            .method(Method::POST)
            .uri(format!("http://{status_addr}/load_data?cluster_id=0"))
            .body(Body::from("{}"))
            .unwrap();
        let resp = client.request(req).await.unwrap();
        let status = resp.status();
        let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    });
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        body_str.contains("LOAD DATA INTO is not enabled"),
        "unexpected 503 body: {body_str}"
    );
}

#[test]
fn test_embedded_worker_write_sst_end_to_end() {
    // With the embedded worker attached on tikv-server (no tikv-worker pod),
    // TiDB-style PUT /write_sst goes through the in-process WriteSstManager
    // and produces a real SST in DFS. Same chunk-encoding contract as the
    // existing `tests/cloud_engine/write_sst.rs` test.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_write_sst")
        .tempdir()
        .unwrap();
    let (mut cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let pd_client = cluster.get_pure_pd_client();
    let cluster_id = pd_client.get_cluster_id().unwrap();

    let keyspace_id = 42;
    let cfg = cloud_encryption::KeyspaceEncryptionConfig {
        enabled: true,
        cmek_id: Some("random".into()),
        vendor: Some("test".into()),
        ..Default::default()
    };
    cluster
        .get_pd_client()
        .set_keyspace_encryption(keyspace_id, cfg)
        .unwrap();
    cluster.new_client().split_keyspace(keyspace_id);

    let body_bytes = build_write_sst_body(keyspace_id, 16);
    let dfs = cluster.get_dfs().unwrap();
    let runtime = dfs.get_runtime();
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());

    let commit_ts = runtime.block_on(pd_client.get_tso()).unwrap().into_inner();
    let write_url =
        format!("http://{status_addr}/write_sst?cluster_id={cluster_id}&commit_ts={commit_ts}");
    let http_client = Client::new();
    let req = Request::builder()
        .method(Method::PUT)
        .uri(write_url)
        .body(Body::from(body_bytes))
        .unwrap();
    let resp = runtime
        .block_on(async {
            let resp = http_client.request(req).await?;
            let status = resp.status();
            let body = hyper::body::to_bytes(resp.into_body()).await?;
            Ok::<_, hyper::Error>((status, body))
        })
        .unwrap();
    assert_eq!(resp.0, StatusCode::OK, "body={:?}", resp.1);
    let json: JsonValue = serde_json::from_slice(&resp.1).unwrap();
    let sst_meta_json = json.get("sst_meta").expect("sst_meta key in response");
    let sst_meta: SstMeta = serde_json::from_value(sst_meta_json.clone()).unwrap();
    assert!(sst_meta.id > 0);
    assert!(sst_meta.size > 0);
    assert_eq!(sst_meta.keys, 16);

    // SST should now be readable from DFS at that file_id.
    let opts = kvengine::dfs::Options::default();
    let data = runtime
        .block_on(dfs.read_file(sst_meta.id, opts))
        .expect("DFS read_file");
    assert!(!data.is_empty());

    // give server time to clean up so the OSS server can drop gracefully
    std::thread::sleep(Duration::from_millis(50));
}

#[test]
fn test_embedded_worker_txn_chunk_returns_ok() {
    // PUT /txn_chunk on the embedded path. Test crafts the same
    // (key_len, key, op, val_len, val) chunk format that client-go-cse
    // sends, then verifies the response carries a valid chunk_id and that
    // the file ends up in DFS.
    use kvengine::table::ChecksumType;
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_txn_chunk")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let dfs = cluster.get_dfs().unwrap();
    let runtime = dfs.get_runtime();
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());

    // Compose chunk body: legacy V1 format (no pessimistic_action byte).
    let mut body = BytesMut::new();
    for i in 0..32 {
        let key = format!("k{i:04}");
        let val = format!("v{i:04}");
        body.put_u16_le(key.len() as u16);
        body.put_slice(key.as_bytes());
        body.put_u8(1); // op = put
        body.put_u32_le(val.len() as u32);
        body.put_slice(val.as_bytes());
    }
    let data_only = body.clone().freeze();
    let checksum = ChecksumType::Crc32.checksum(&data_only);
    body.put_u32_le(checksum);
    let body_bytes = body.freeze();

    let url = format!("http://{status_addr}/txn_chunk?keyspace_id=42");
    let req = Request::builder()
        .method(Method::POST)
        .uri(url)
        .body(Body::from(body_bytes))
        .unwrap();
    let http_client = Client::new();
    let (status, resp_body) = runtime
        .block_on(async {
            let resp = http_client.request(req).await?;
            let status = resp.status();
            let body = hyper::body::to_bytes(resp.into_body()).await?;
            Ok::<_, hyper::Error>((status, body))
        })
        .unwrap();
    assert_eq!(status, StatusCode::OK, "body={:?}", resp_body);
    let json: JsonValue = serde_json::from_slice(&resp_body).unwrap();
    let chunk_id = json
        .get("chunk_id")
        .and_then(|v| v.as_u64())
        .expect("chunk_id in response");
    assert!(chunk_id > 0);

    // The chunk file should be readable from DFS as a TxnChunk.
    let opts = kvengine::dfs::Options::default().with_type(kvengine::dfs::FileType::TxnChunk);
    let data = runtime
        .block_on(dfs.read_file(chunk_id, opts))
        .expect("DFS read_file");
    assert!(!data.is_empty());

    std::thread::sleep(Duration::from_millis(50));
}
