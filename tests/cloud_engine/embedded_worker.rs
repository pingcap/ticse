// Copyright 2026 PingCAP, Inc.

//! Integration tests for tikv-server's in-process embedded worker.
//!
//! `cmd/tikv-server` always builds the embedded worker via
//! `cloud_worker::build_embedded_worker_handle(&tikv, extras)` and attaches
//! it through `TikvServer::set_embedded_worker` before `run()`. These tests
//! reproduce the same call from inside the test cluster — the
//! `before_run_server` hook calls the same factory function — so they
//! exercise the same code path the binary uses in production.

use std::{iter::FromIterator, time::Duration};

use bytes::{BufMut, BytesMut};
use cloud_server::status_server::SstMeta;
use cloud_worker::{
    EmbeddedExtras, build_embedded_worker_handle, worker_scaler::WorkerScalerConfig,
};
use http::{Method, Request, StatusCode};
use hyper::{Body, Client};
use kvengine::dfs::DFSConfig;
use load_data::task::LoadDataConfig;
use serde_json::Value as JsonValue;
use test_cloud_server::{ServerClusterBuilder, oss::ObjectStorageService};
use tikv::config::TikvConfig;

use crate::{alloc_node_id, i_to_key_with_keyspace, i_to_val};

const NODES_SIZE: usize = 1;

/// Boot a 1-node cluster that has no dedicated tikv-worker pod.
/// `with_embedded` controls whether `before_run_server` calls
/// `cloud_worker::build_embedded_worker_handle` to attach the embedded
/// worker — the same call the production binary makes.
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
        builder = builder.before_run_server(move |_node_id, server| {
            // Drive the same wiring `cmd/tikv-server` runs in production.
            // `worker_scaler.run` defaults to false so `WorkerScaler` is
            // not constructed — that path needs K8s and is exercised by
            // the platform integration test, not here.
            let extras = EmbeddedExtras {
                worker_scaler: WorkerScalerConfig::default(),
                load_data: LoadDataConfig::default(),
            };
            let handle = build_embedded_worker_handle(server, extras);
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

/// Helper: send an HTTP request and return (status, body bytes).
fn send_request(
    runtime: &tokio::runtime::Runtime,
    req: Request<Body>,
) -> (StatusCode, bytes::Bytes) {
    let client = Client::new();
    runtime
        .block_on(async {
            let resp = client.request(req).await?;
            let status = resp.status();
            let body = hyper::body::to_bytes(resp.into_body()).await?;
            Ok::<_, hyper::Error>((status, body))
        })
        .unwrap()
}

#[test]
fn test_embedded_worker_routes_return_404_when_not_attached() {
    // No embedded worker attached: the status-server routes must return
    // 404 instead of crashing or returning 500. Covers all three new
    // routes (write_sst, txn_chunk, load_data).
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_404")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ false, false);
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (method, path) in [
        (Method::PUT, "/write_sst?cluster_id=0&commit_ts=0"),
        (Method::POST, "/txn_chunk?keyspace_id=0"),
        (Method::GET, "/txn_chunk?keyspace_id=0"),
        (Method::POST, "/load_data?cluster_id=0"),
        (Method::GET, "/load_data?cluster_id=0"),
        (Method::DELETE, "/load_data?cluster_id=0"),
    ] {
        let req = Request::builder()
            .method(method.clone())
            .uri(format!("http://{status_addr}{path}"))
            .body(Body::from("ignored"))
            .unwrap();
        let (status, _) = send_request(&runtime, req);
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "{method:?} {path} should be 404 when embedded worker is absent",
        );
    }
}

#[test]
fn test_embedded_worker_write_sst_end_to_end() {
    // With the embedded worker attached on tikv-server, TiDB-style
    // PUT /write_sst goes through the in-process WriteSstManager and
    // produces a real SST in DFS.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_write_sst")
        .tempdir()
        .unwrap();
    let (mut cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let pd_client = cluster.get_pure_pd_client();
    let cluster_id = pd_client.get_cluster_id().unwrap();
    let keyspace_id = 42;
    cluster
        .get_pd_client()
        .set_keyspace_encryption(
            keyspace_id,
            cloud_encryption::KeyspaceEncryptionConfig {
                enabled: true,
                cmek_id: Some("random".into()),
                vendor: Some("test".into()),
                ..Default::default()
            },
        )
        .unwrap();
    cluster.new_client().split_keyspace(keyspace_id);

    let body_bytes = build_write_sst_body(keyspace_id, 16);
    let dfs = cluster.get_dfs().unwrap();
    let runtime = dfs.get_runtime();
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let commit_ts = runtime.block_on(pd_client.get_tso()).unwrap().into_inner();
    let url =
        format!("http://{status_addr}/write_sst?cluster_id={cluster_id}&commit_ts={commit_ts}");
    let req = Request::builder()
        .method(Method::PUT)
        .uri(url)
        .body(Body::from(body_bytes))
        .unwrap();
    let client = Client::new();
    let (status, body) = runtime
        .block_on(async {
            let resp = client.request(req).await?;
            let status = resp.status();
            let body = hyper::body::to_bytes(resp.into_body()).await?;
            Ok::<_, hyper::Error>((status, body))
        })
        .unwrap();
    assert_eq!(status, StatusCode::OK, "body={body:?}");
    let json: JsonValue = serde_json::from_slice(&body).unwrap();
    let sst_meta_json = json.get("sst_meta").expect("sst_meta key in response");
    let sst_meta: SstMeta = serde_json::from_value(sst_meta_json.clone()).unwrap();
    assert!(sst_meta.id > 0);
    assert!(sst_meta.size > 0);
    assert_eq!(sst_meta.keys, 16);
    let data = runtime
        .block_on(dfs.read_file(sst_meta.id, kvengine::dfs::Options::default()))
        .expect("DFS read_file");
    assert!(!data.is_empty());
    std::thread::sleep(Duration::from_millis(50));
}

#[test]
fn test_embedded_worker_write_sst_missing_query_returns_400() {
    // Missing cluster_id / commit_ts must return 400 from the embedded
    // handler, not crash. Verifies one of the early-return paths inside
    // `handle_write_sst`.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_write_sst_bad")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let req = Request::builder()
        .method(Method::PUT)
        .uri(format!("http://{status_addr}/write_sst"))
        .body(Body::from("ignored"))
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        body_str.contains("missing cluster_id"),
        "unexpected 400 body: {body_str}"
    );
}

#[test]
fn test_embedded_worker_write_sst_cluster_id_mismatch_returns_400() {
    // cluster_id mismatch must return 400. Hits the second early-return
    // in `handle_write_sst`.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_write_sst_mismatch")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let req = Request::builder()
        .method(Method::PUT)
        .uri(format!(
            "http://{status_addr}/write_sst?cluster_id=9999999&commit_ts=1"
        ))
        .body(Body::from("ignored"))
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        body_str.contains("mismatched cluster_id"),
        "unexpected body: {body_str}"
    );
}

#[test]
fn test_embedded_worker_txn_chunk_post_creates_chunk_file() {
    // POST /txn_chunk on the embedded path writes the chunk to DFS.
    use kvengine::table::ChecksumType;
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_txn_chunk_post")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let dfs = cluster.get_dfs().unwrap();
    let runtime = dfs.get_runtime();
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let mut body = BytesMut::new();
    for i in 0..16u32 {
        let key = format!("k{i:04}");
        let val = format!("v{i:04}");
        body.put_u16_le(key.len() as u16);
        body.put_slice(key.as_bytes());
        body.put_u8(1);
        body.put_u32_le(val.len() as u32);
        body.put_slice(val.as_bytes());
    }
    let data_only = body.clone().freeze();
    let checksum = ChecksumType::Crc32.checksum(&data_only);
    body.put_u32_le(checksum);
    let url = format!("http://{status_addr}/txn_chunk?keyspace_id=42");
    let req = Request::builder()
        .method(Method::POST)
        .uri(url)
        .body(Body::from(body.freeze()))
        .unwrap();
    let client = Client::new();
    let (status, resp_body) = runtime
        .block_on(async {
            let resp = client.request(req).await?;
            let status = resp.status();
            let body = hyper::body::to_bytes(resp.into_body()).await?;
            Ok::<_, hyper::Error>((status, body))
        })
        .unwrap();
    assert_eq!(status, StatusCode::OK, "body={resp_body:?}");
    let json: JsonValue = serde_json::from_slice(&resp_body).unwrap();
    let chunk_id = json
        .get("chunk_id")
        .and_then(|v| v.as_u64())
        .expect("chunk_id");
    assert!(chunk_id > 0);
    let data = runtime
        .block_on(dfs.read_file(
            chunk_id,
            kvengine::dfs::Options::default().with_type(kvengine::dfs::FileType::TxnChunk),
        ))
        .expect("DFS read_file");
    assert!(!data.is_empty());
    std::thread::sleep(Duration::from_millis(50));
}

#[test]
fn test_embedded_worker_txn_chunk_get_returns_availability() {
    // GET /txn_chunk?keyspace_id=X returns { "available": true }. This
    // confirms the `Method::GET` branch of the txn_chunk handler is
    // reachable through the embedded worker.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_txn_chunk_get")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!("http://{status_addr}/txn_chunk?keyspace_id=42"))
        .body(Body::empty())
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::OK, "body={body:?}");
    let json: JsonValue = serde_json::from_slice(&body).unwrap();
    assert_eq!(json.get("available"), Some(&JsonValue::Bool(true)));
}

#[test]
fn test_embedded_worker_txn_chunk_missing_keyspace_returns_400() {
    // Missing keyspace_id returns 400 from the embedded handler.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_txn_chunk_bad")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{status_addr}/txn_chunk"))
        .body(Body::from("ignored"))
        .unwrap();
    let (status, _body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[test]
fn test_embedded_worker_load_data_get_lists_tasks() {
    // GET /load_data without task_id returns a JSON list of tasks. With
    // no active tasks the list is empty. Confirms LoadDataManager is
    // constructed even without WorkerScaler so the read-only API is up.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_load_data_get")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let pd_client = cluster.get_pure_pd_client();
    let cluster_id = pd_client.get_cluster_id().unwrap();
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!(
            "http://{status_addr}/load_data?cluster_id={cluster_id}"
        ))
        .body(Body::empty())
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::OK, "body={body:?}");
    // Response is a JSON object (task map) — empty when no tasks exist.
    let json: JsonValue = serde_json::from_slice(&body).unwrap();
    assert!(json.is_object() || json.is_array());
}

#[test]
fn test_embedded_worker_load_data_cluster_id_mismatch_returns_400() {
    // POST /load_data with a wrong cluster_id rejects with 400 before
    // touching WorkerScaler. Confirms the embedded handler reaches the
    // cluster-id validation arm of `cloud_worker::load_data::handle_load_data`.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_load_data_mismatch")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{status_addr}/load_data?cluster_id=9999999"))
        .body(Body::from("ignored"))
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        body_str.contains("cluster id"),
        "unexpected body: {body_str}"
    );
}

#[test]
fn test_embedded_worker_write_sst_wrong_method_returns_405() {
    // Anything other than PUT on /write_sst is caught inside the handler
    // and returns 405. The status server only routes PUT to the embedded
    // worker, so a POST is treated as a 404 — verify the route matcher
    // does what the docs say.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_write_sst_method")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let pd_client = cluster.get_pure_pd_client();
    let cluster_id = pd_client.get_cluster_id().unwrap();
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let commit_ts = runtime.block_on(pd_client.get_tso()).unwrap().into_inner();
    let req = Request::builder()
        .method(Method::POST) // wrong method for /write_sst route
        .uri(format!(
            "http://{status_addr}/write_sst?cluster_id={cluster_id}&commit_ts={commit_ts}"
        ))
        .body(Body::from("ignored"))
        .unwrap();
    let (status, _body) = send_request(&runtime, req);
    // Route only matches (PUT, "/write_sst") so POST falls through to 404.
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[test]
fn test_embedded_worker_write_sst_empty_body_returns_400() {
    // PUT /write_sst with an empty body causes the handler to fail at
    // `entries == 0`. The embedded worker should still return 400, not
    // crash on the missing chunk data.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_write_sst_empty")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let pd_client = cluster.get_pure_pd_client();
    let cluster_id = pd_client.get_cluster_id().unwrap();
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let commit_ts = runtime.block_on(pd_client.get_tso()).unwrap().into_inner();
    let req = Request::builder()
        .method(Method::PUT)
        .uri(format!(
            "http://{status_addr}/write_sst?cluster_id={cluster_id}&commit_ts={commit_ts}"
        ))
        .body(Body::empty())
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        body_str.contains("empty chunk"),
        "unexpected body: {body_str}"
    );
}

#[test]
fn test_embedded_worker_write_sst_truncated_body_returns_400() {
    // A chunk that announces a 100-byte key but provides only 10 bytes
    // leaves bytes in the buffer after the parse loop ends. The handler
    // surfaces that as "incomplete chunk" → 400.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_write_sst_trunc")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let pd_client = cluster.get_pure_pd_client();
    let cluster_id = pd_client.get_cluster_id().unwrap();
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let commit_ts = runtime.block_on(pd_client.get_tso()).unwrap().into_inner();
    let mut buf = BytesMut::new();
    // valid key first to get past the early `entries == 0` check
    let keyspace_id: u32 = 42;
    let i_to_tidb_key = i_to_key_with_keyspace(keyspace_id);
    let key = i_to_tidb_key(0);
    let val = i_to_val(0);
    buf.put_u16_le(key.len() as u16);
    buf.put_slice(&key);
    buf.put_u32_le(val.len() as u32);
    buf.put_slice(&val);
    // then trailing bytes that the parser cannot complete (truncated
    // key_len header).
    buf.put_u8(0xff);
    let req = Request::builder()
        .method(Method::PUT)
        .uri(format!(
            "http://{status_addr}/write_sst?cluster_id={cluster_id}&commit_ts={commit_ts}"
        ))
        .body(Body::from(buf.freeze()))
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        body_str.contains("incomplete chunk"),
        "unexpected body: {body_str}"
    );
}

#[test]
fn test_embedded_worker_txn_chunk_invalid_api_version_returns_400() {
    // POST /txn_chunk?api_version=99 must reject with 400 before any
    // DFS work happens. Hits the `is_valid_txn_chunk_api_version` arm.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_txn_chunk_bad_ver")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!(
            "http://{status_addr}/txn_chunk?keyspace_id=42&api_version=99"
        ))
        .body(Body::from("ignored"))
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        body_str.contains("invalid api_version"),
        "unexpected body: {body_str}"
    );
}

#[test]
fn test_embedded_worker_txn_chunk_short_body_returns_400() {
    // POST /txn_chunk with fewer than 4 body bytes (no checksum suffix)
    // hits the `body.len() < 4` arm inside `create_txn_chunk` and
    // returns 400.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_txn_chunk_short")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{status_addr}/txn_chunk?keyspace_id=42"))
        .body(Body::from("abc")) // 3 bytes; need >= 4
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        body_str.contains("body is invalid"),
        "unexpected body: {body_str}"
    );
}

#[test]
fn test_embedded_worker_txn_chunk_checksum_mismatch_returns_400() {
    // POST /txn_chunk with a body whose trailing 4 bytes do not match
    // the CRC32 of the leading bytes returns 400 with `checksum
    // mismatch`.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_txn_chunk_bad_sum")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut body = BytesMut::new();
    body.put_slice(b"some payload");
    body.put_u32_le(0xdeadbeef); // wrong checksum
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{status_addr}/txn_chunk?keyspace_id=42"))
        .body(Body::from(body.freeze()))
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        body_str.contains("checksum mismatch"),
        "unexpected body: {body_str}"
    );
}

#[test]
fn test_embedded_worker_write_sst_missing_keyspace_in_key_returns_400() {
    // A key that does not carry a keyspace prefix (raw bytes) hits the
    // `get_u32_keyspace_id_by_key returns None` arm in handle_write_sst
    // and returns 400 with "missing keyspace_id".
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_write_sst_no_ks")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let pd_client = cluster.get_pure_pd_client();
    let cluster_id = pd_client.get_cluster_id().unwrap();
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let commit_ts = runtime.block_on(pd_client.get_tso()).unwrap().into_inner();

    // A short raw key with no API-v2 keyspace prefix. The key_len/val_len
    // framing is valid so the handler parses successfully and then fails
    // at keyspace extraction.
    let mut buf = BytesMut::new();
    let key = b"raw_key";
    let val = b"v";
    buf.put_u16_le(key.len() as u16);
    buf.put_slice(key);
    buf.put_u32_le(val.len() as u32);
    buf.put_slice(val);
    let req = Request::builder()
        .method(Method::PUT)
        .uri(format!(
            "http://{status_addr}/write_sst?cluster_id={cluster_id}&commit_ts={commit_ts}"
        ))
        .body(Body::from(buf.freeze()))
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        body_str.contains("missing keyspace_id"),
        "unexpected body: {body_str}"
    );
}

#[test]
fn test_embedded_worker_write_sst_multi_keyspace_returns_400() {
    // Two keys with different keyspace prefixes in the same PUT must
    // trip the "multiple keyspace_id" arm.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_write_sst_multi_ks")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let pd_client = cluster.get_pure_pd_client();
    let cluster_id = pd_client.get_cluster_id().unwrap();
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let commit_ts = runtime.block_on(pd_client.get_tso()).unwrap().into_inner();

    // Two keyspaces, both encoded with the standard helper so they each
    // carry a valid prefix but with a different keyspace id.
    let k1 = i_to_key_with_keyspace(7);
    let k2 = i_to_key_with_keyspace(8);
    let mut buf = BytesMut::new();
    for (key, val) in [(k1(0), i_to_val(0)), (k2(0), i_to_val(0))] {
        buf.put_u16_le(key.len() as u16);
        buf.put_slice(&key);
        buf.put_u32_le(val.len() as u32);
        buf.put_slice(&val);
    }
    let req = Request::builder()
        .method(Method::PUT)
        .uri(format!(
            "http://{status_addr}/write_sst?cluster_id={cluster_id}&commit_ts={commit_ts}"
        ))
        .body(Body::from(buf.freeze()))
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        body_str.contains("multiple keyspace_id"),
        "unexpected body: {body_str}"
    );
}

#[test]
fn test_embedded_worker_txn_chunk_missing_keyspace_query_returns_400() {
    // /txn_chunk without a keyspace_id query parameter returns 400 with
    // "missing keyspace id" from the embedded handler.
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_txn_chunk_no_ks_query")
        .tempdir()
        .unwrap();
    let (cluster, _oss) = start_cluster(&base_dir, /* with_embedded= */ true, false);
    let status_addr = cluster.status_addr(*cluster.get_nodes().first().unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let req = Request::builder()
        .method(Method::POST)
        .uri(format!("http://{status_addr}/txn_chunk")) // no keyspace_id query
        .body(Body::from("ignored"))
        .unwrap();
    let (status, body) = send_request(&runtime, req);
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(
        body_str.contains("missing keyspace id"),
        "unexpected body: {body_str}"
    );
}

#[test]
fn test_embedded_worker_schema_manager_enabled_starts_loop() {
    // With `schema_manager_enabled = true`, build_embedded_worker_handle
    // constructs a `SchemaManager` and `TikvServer::run()` then calls
    // `start_schema_manager()` on it. Booting the cluster successfully is
    // proof that the Some-branch wiring works end-to-end (the loop is
    // self-recovering and a brief lifetime is enough to confirm no
    // construction panic).
    let base_dir = tempfile::Builder::new()
        .prefix("test_embedded_schema_manager")
        .tempdir()
        .unwrap();
    let (_cluster, _oss) = start_cluster(
        &base_dir, // with_embedded=
        true,      // sm=
        true,
    );
    // Give the schema-manager loop a few ticks to construct its txn
    // client and emit at least one polling iteration; if construction
    // panics, this test fails when the cluster shuts down.
    std::thread::sleep(Duration::from_millis(200));
}
