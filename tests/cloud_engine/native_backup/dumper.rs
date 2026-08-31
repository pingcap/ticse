// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{convert::TryInto, io, path::Path, sync::Arc, time::Duration};

use api_version::ApiV2;
use cloud_encryption::MasterKey;
use cse_ctl::dumper::DumperService;
use hyper::{Body, Request, StatusCode, body::HttpBody};
use kvengine::dfs::new_dfs_from_config;
use native_br::{
    backup::{self, BackupType},
    packed_reader::{PackedBackupReader, PackedScanPool},
    packing::{PackContext, PackEnv, offline_pd::OfflinePd},
};
use pd_client::pd_control::KeyspaceMeta;
use tempfile::TempDir;
use test_cloud_server::{ServerCluster, alloc_node_id_vec, oss::prepare_dfs};
use tokio::{net::UnixStream, runtime::Runtime};

use crate::{create_keyspace_meta, native_backup::DummyStepReporter};

const KEYSPACE_ID: u32 = 1;
const ROW_COUNT: usize = 16;
const SCAN_STATUS_TRAILER: &str = "x-cse-scan-status";

#[test]
fn test_dump_real_packed_backup_over_http2_unix_socket() {
    let runtime = Runtime::new().unwrap();
    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("test_packed_dumper_");

    // Create a keyspace with deterministic data in two regions.
    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, config| {
        config.dfs = dfs_config.clone();
        config.rfengine.lightweight_backup = true;
        config.raft_store.enable_inner_key_offset = true;
    });
    cluster.wait_region_replicated(&[], 1);
    create_keyspace_meta(&cluster, KEYSPACE_ID, &runtime);

    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);
    cluster.wait_pd_region_count(3);
    client.split(&keyspace_key(ROW_COUNT / 2));
    cluster.wait_pd_region_count(4);
    client.put_kv(0..ROW_COUNT, keyspace_key, row_value);

    // Create a real lightweight backup and pack it with the production path.
    let backup_ts = client.get_ts().into_inner();
    let (backup_path, backup_meta) = backup::backup_cluster_with_ts(
        backup::BackupConfig {
            dfs: dfs_config.clone(),
            skip_keyspace_meta: true,
            ..Default::default()
        },
        BackupType::Lightweight,
        String::new(),
        cluster.get_pd_client().as_ref(),
        backup_ts,
        None,
    )
    .unwrap();
    drop(client);
    cluster.stop();

    let content_dfs = new_dfs_from_config(dfs_config.clone());
    let mut tmpfs_config = dfs_config;
    tmpfs_config.prefix = format!("{}/packed_dumper_tmp", tmpfs_config.prefix);
    let tmpfs = new_dfs_from_config(tmpfs_config);
    let offline_pd = Arc::new(
        runtime
            .block_on(OfflinePd::new(
                backup_meta.cluster_id,
                backup_meta.keyspace_meta.clone(),
            ))
            .unwrap(),
    );
    let mut keyspace_meta = KeyspaceMeta::default();
    keyspace_meta.id = KEYSPACE_ID;
    keyspace_meta.name = format!("ks{KEYSPACE_ID}");
    let work_dir = TempDir::new().unwrap();
    let mut pack = PackContext::create_from_env(
        PackEnv {
            pd_client: offline_pd,
            dfs: content_dfs.clone(),
            tmpfs,
            offline: true,
            work_path: work_dir.path().to_owned(),
            _temp_dir: None,
            restore_conf: Default::default(),
            reporter: Arc::new(DummyStepReporter::default()),
        },
        backup_meta,
        None,
        keyspace_meta,
    )
    .unwrap();
    let (_, packed) = runtime.block_on(pack.execute(&backup_path)).unwrap();

    // Serve the packed backup through the same Unix socket service as cse-ctl.
    let reader = PackedBackupReader::new(&packed, content_dfs, MasterKey::new(&[])).unwrap();
    let service = Arc::new(DumperService::new(reader, PackedScanPool::new(2).unwrap()));
    let socket_dir = TempDir::new().unwrap();
    let socket_path = socket_dir.path().join("packed.sock");
    runtime.block_on(run_scan(service.clone(), socket_path.clone()));

    assert!(!socket_path.exists());
    drop(service);
    drop(pack);
    oss.shutdown();
}

async fn run_scan(service: Arc<DumperService>, socket_path: std::path::PathBuf) {
    let server = tokio::spawn(service.serve_unix_socket(socket_path.clone()));
    let stream = connect_when_ready(&socket_path).await;
    let (mut sender, connection) = hyper::client::conn::Builder::new()
        .http2_only(true)
        .handshake(stream)
        .await
        .unwrap();
    let connection = tokio::spawn(connection);

    let request = serde_json::json!({
        "start_key_hex": hex::encode(inner_key(0)),
        "end_key_hex": hex::encode(inner_key(ROW_COUNT)),
    });
    let response = sender
        .send_request(
            Request::post("/scan")
                .body(Body::from(request.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let mut body = response.into_body();
    let mut encoded_rows = Vec::new();
    while let Some(chunk) = body.data().await {
        encoded_rows.extend_from_slice(&chunk.unwrap());
    }
    let trailers = body.trailers().await.unwrap().unwrap();
    assert_eq!(trailers[SCAN_STATUS_TRAILER], "complete");
    assert!(trailers.get("x-cse-scan-error").is_none());

    let expected = (0..ROW_COUNT)
        .map(|index| (inner_key(index), row_value(index)))
        .collect::<Vec<_>>();
    assert_eq!(decode_rows(&encoded_rows), expected);

    drop(sender);
    connection.await.unwrap().unwrap();
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
}

async fn connect_when_ready(socket_path: &Path) -> UnixStream {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match UnixStream::connect(socket_path).await {
                Ok(stream) => return stream,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                    ) =>
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("connect to packed dumper failed: {}", error),
            }
        }
    })
    .await
    .expect("packed dumper did not start in time")
}

fn decode_rows(mut input: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut rows = Vec::new();
    while !input.is_empty() {
        let key_len = take_u32(&mut input);
        let value_len = take_u32(&mut input);
        let key = take_bytes(&mut input, key_len);
        let value = take_bytes(&mut input, value_len);
        rows.push((key, value));
    }
    rows
}

fn take_u32(input: &mut &[u8]) -> usize {
    let bytes = take_bytes(input, size_of::<u32>());
    u32::from_le_bytes(bytes.try_into().unwrap()) as usize
}

fn take_bytes(input: &mut &[u8], len: usize) -> Vec<u8> {
    assert!(input.len() >= len, "truncated packed scan frame");
    let (value, remaining) = input.split_at(len);
    *input = remaining;
    value.to_vec()
}

fn keyspace_key(index: usize) -> Vec<u8> {
    let mut key = ApiV2::get_keyspace_prefix_by_id(KEYSPACE_ID);
    key.extend(inner_key(index));
    key
}

fn inner_key(index: usize) -> Vec<u8> {
    format!("tkey_{index:08}").into_bytes()
}

fn row_value(index: usize) -> Vec<u8> {
    format!("value_{index:08}").into_bytes()
}
