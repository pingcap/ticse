// Copyright 2026 PingCAP, Inc.

//! Contract tests for the remote compaction service. The `/compact` endpoint
//! must keep serving old-format requests, answer a failing IA request with an
//! error instead of dying, and reject malformed bodies — whatever the worker's
//! IA config says.

use std::{iter::FromIterator, sync::Arc, time::Duration};

use bytes::Bytes;
use http::{Method, StatusCode};
use hyper::{Body, Client, Request};
use kvengine::{
    CompactionRequest, FileMeta, WRITE_CF,
    dfs::{DFSConfig, Dfs, FileType, Options as DfsOptions},
    ia::util::IaMode,
    l1_plus_compaction_for_test,
    table::{ChecksumType, InnerKey, NO_COMPRESSION, Value, sstable::Builder},
};
use test_cloud_server::{
    ServerClusterBuilder, TikvWorkerOptions, alloc_node_id_vec, oss::ObjectStorageService,
};
use tikv::config::TikvConfig;
use tikv_util::config::ReadableSize;

use crate::alloc_node_id;

/// Builds one WRITE_CF SST on the DFS and returns its IA metadata.
async fn build_sst(
    dfs: &Arc<dyn Dfs>,
    file_id: u64,
    level: u8,
    key_base: usize,
) -> (FileMeta, u64) {
    let mut builder = Builder::new(file_id, 4096, NO_COMPRESSION, 0, ChecksumType::Crc32c, None);
    for i in 0..2000 {
        let key = format!("{:08}", i * 2 + key_base);
        let value_buf = Value::encode_buf(0u8, &[0], 1, key.as_bytes());
        let value = Value::decode(value_buf.as_slice());
        builder
            .add(InnerKey::from_inner_buf(key.as_bytes()), &value, None)
            .unwrap();
    }
    let mut buf = Vec::with_capacity(builder.estimated_size());
    let res = builder.finish(0, &mut buf).unwrap();
    let size = buf.len() as u64;
    dfs.create(file_id, Bytes::from(buf), DfsOptions::default())
        .await
        .unwrap();
    let meta = FileMeta {
        cf: WRITE_CF as i8,
        level,
        file_type: FileType::Sst,
        smallest: Bytes::copy_from_slice(&res.smallest),
        biggest: Bytes::copy_from_slice(&res.biggest),
        l0_size: 0,
        table_meta_off: res.meta_offset,
        snap_version: None,
    };
    (meta, size)
}

fn l1_plus_request(
    upper: (u64, &FileMeta),
    lower: (u64, &FileMeta),
    input_size: u64,
    output_ids: std::ops::Range<u64>,
) -> CompactionRequest {
    let mut req = CompactionRequest {
        engine_id: 1,
        shard_id: 1,
        shard_ver: 1,
        compactor_version: kvengine::CURRENT_COMPACTOR_VERSION,
        outer_end: kvengine::GLOBAL_SHARD_END_KEY.to_vec(),
        file_ids: output_ids.collect(),
        compaction_tp: l1_plus_compaction_for_test(vec![upper.0], vec![lower.0], 2),
        input_size,
        ..Default::default()
    };
    req.add_input_file(upper.0, upper.1.clone());
    req.add_input_file(lower.0, lower.1.clone());
    req
}

async fn post_compact(url: &str, body: String) -> (StatusCode, Vec<u8>) {
    let client = Client::new();
    let req = Request::builder()
        .method(Method::POST)
        .uri(url)
        .body(Body::from(body))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    let status = resp.status();
    let body = hyper::body::to_bytes(resp.into_body()).await.unwrap();
    (status, body.to_vec())
}

fn assert_ok_change_set(status: StatusCode, body: &[u8]) -> kvenginepb::ChangeSet {
    assert_eq!(
        status,
        StatusCode::OK,
        "body: {}",
        String::from_utf8_lossy(body)
    );
    let mut cs = kvenginepb::ChangeSet::new();
    protobuf::Message::merge_from_bytes(&mut cs, body).unwrap();
    assert!(
        !cs.get_compaction().get_table_creates().is_empty(),
        "compaction produced no output"
    );
    cs
}

#[test]
fn test_remote_compaction_service_contract() {
    let base_dir = tempfile::Builder::new()
        .prefix("test_remote_compaction_service")
        .tempdir()
        .unwrap();
    let oss_dir = base_dir.path().join("oss");
    let mut oss = ObjectStorageService::new(oss_dir);
    oss.start_server();
    let dfs_config = DFSConfig {
        prefix: "test_remote_compaction_service".to_string(),
        s3_endpoint: format!("http://127.0.0.1:{}", oss.port()),
        s3_key_id: "admin".to_string(),
        s3_secret_key: "admin".to_string(),
        s3_bucket: "test_remote_compaction_service".to_string(),
        s3_region: "local".to_string(),
        zstd_compression_level: "3".to_string(),
        ..Default::default()
    };

    let nodes = Vec::from_iter((0..1).map(|_| alloc_node_id()));
    let mut cluster = ServerClusterBuilder::new(nodes, |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
    })
    .pd_server_cnt(1)
    .tikv_worker_cnt(1)
    .build();
    let dfs = cluster.get_dfs().unwrap();
    let runtime = dfs.get_runtime();

    // A no-cache worker with no IA input-size floor: every eligible input
    // goes through IA.
    let mut opts = TikvWorkerOptions::default();
    opts.disable_ia();
    opts.ia_mode = IaMode::NoCache;
    opts.ia_min_input_size = ReadableSize(0);
    cluster.start_tikv_workers(alloc_node_id_vec(1), opts);
    runtime.block_on(cluster.tikv_workers_must_healthy(Duration::from_secs(10)));
    let url = format!("http://{}/compact", cluster.tikv_worker_endpoints()[0]);

    runtime.block_on(async {
        let (upper_meta, upper_size) = build_sst(&dfs, 9001, 1, 0).await;
        let (lower_meta, lower_size) = build_sst(&dfs, 9002, 2, 1).await;
        let input_size = upper_size + lower_size;

        // A malformed body is rejected up front.
        let (status, _) = post_compact(&url, "not json".to_string()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // An old-format request (no input_files) is served whole-file.
        let old_req = l1_plus_request(
            (9001, &upper_meta),
            (9002, &lower_meta),
            input_size,
            9100..9116,
        );
        let mut old_json = serde_json::to_value(&old_req).unwrap();
        old_json.as_object_mut().unwrap().remove("input-files");
        let (status, body) = post_compact(&url, old_json.to_string()).await;
        let old_cs = assert_ok_change_set(status, &body);

        // The same inputs sent with IA metadata succeed too, and
        // produce the same shape of result.
        let ia_req = l1_plus_request(
            (9001, &upper_meta),
            (9002, &lower_meta),
            input_size,
            9200..9216,
        );
        let (status, body) = post_compact(&url, serde_json::to_string(&ia_req).unwrap()).await;
        let ia_cs = assert_ok_change_set(status, &body);
        assert_eq!(
            old_cs.get_compaction().get_table_creates().len(),
            ia_cs.get_compaction().get_table_creates().len()
        );

        // An IA request whose metadata lies (meta offset past the end of
        // the file) fails with an error response instead of killing the
        // service...
        let mut bad_meta = upper_meta.clone();
        bad_meta.table_meta_off = u32::MAX;
        let bad_req = l1_plus_request(
            (9001, &bad_meta),
            (9002, &lower_meta),
            input_size,
            9300..9316,
        );
        let (status, body) = post_compact(&url, serde_json::to_string(&bad_req).unwrap()).await;
        assert!(
            !status.is_success(),
            "a lying meta offset must fail: {}",
            String::from_utf8_lossy(&body)
        );

        // ...and the very next well-formed request is served normally.
        let retry_req = l1_plus_request(
            (9001, &upper_meta),
            (9002, &lower_meta),
            input_size,
            9400..9416,
        );
        let (status, body) = post_compact(&url, serde_json::to_string(&retry_req).unwrap()).await;
        assert_ok_change_set(status, &body);
    });
    cluster.stop();
}
