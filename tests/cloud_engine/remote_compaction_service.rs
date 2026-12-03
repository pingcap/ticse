// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{ops::Range, sync::Arc, time::Duration};

use bytes::Bytes;
use http::{Method, StatusCode};
use hyper::{Body, Client, Request};
use kvengine::{
    CURRENT_COMPACTOR_VERSION, CompactionRequest, FileMeta, GLOBAL_SHARD_END_KEY, WRITE_CF,
    dfs::{Dfs, FileType, Options as DfsOptions},
    l1_plus_compaction_for_test,
    table::{ChecksumType, InnerKey, NO_COMPRESSION, Value, sstable::Builder},
};
use kvenginepb::ChangeSet;
use protobuf::Message;
use test_cloud_server::{
    ServerClusterBuilder, TikvWorkerOptions, alloc_node_id_vec, oss::prepare_dfs,
};
use tikv::config::TikvConfig;
use tikv_util::config::ReadableSize;

/// Builds one WRITE_CF SST on the DFS and returns its input metadata.
async fn build_sst(
    dfs: &Arc<dyn Dfs>,
    file_id: u64,
    level: u8,
    key_base: usize,
) -> (FileMeta, u64) {
    // 2000 keys in 4 KiB blocks make an SST larger than one 32 KiB test segment.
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
    output_ids: Range<u64>,
) -> CompactionRequest {
    let mut req = CompactionRequest {
        engine_id: 1,
        shard_id: 1,
        shard_ver: 1,
        compactor_version: CURRENT_COMPACTOR_VERSION,
        outer_end: GLOBAL_SHARD_END_KEY.to_vec(),
        file_ids: output_ids.collect(),
        compaction_tp: l1_plus_compaction_for_test(vec![upper.0], vec![lower.0], 1),
        input_size,
        ..Default::default()
    };
    req.input_files.insert(upper.0, upper.1.clone());
    req.input_files.insert(lower.0, lower.1.clone());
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

fn assert_ok_change_set(status: StatusCode, body: &[u8]) -> ChangeSet {
    assert_eq!(
        status,
        StatusCode::OK,
        "body: {}",
        String::from_utf8_lossy(body)
    );
    let mut cs = ChangeSet::new();
    cs.merge_from_bytes(body).unwrap();
    assert!(
        !cs.get_compaction().get_table_creates().is_empty(),
        "compaction produced no output"
    );
    cs
}

#[test]
fn test_remote_compaction_service_contract() {
    let (_base_dir, _oss, dfs_config) = prepare_dfs("test_remote_compaction_service");

    let nodes = alloc_node_id_vec(1);
    let mut cluster = ServerClusterBuilder::new(nodes, |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
    })
    .pd_server_cnt(1)
    .tikv_worker_cnt(1)
    .build();
    let dfs = cluster.get_dfs().unwrap();
    let runtime = dfs.get_runtime();

    // Streaming on, with no input-size floor: every eligible input
    // goes through the segment fetcher.
    let mut opts = TikvWorkerOptions::default();
    opts.disable_ia();
    opts.streaming_enabled = true;
    opts.streaming_min_streamed_input_size = ReadableSize(0);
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

        // An old-format v3 request (no input_files) is served whole-file.
        let old_req = l1_plus_request(
            (9001, &upper_meta),
            (9002, &lower_meta),
            input_size,
            9100..9116,
        );
        let mut old_json = serde_json::to_value(&old_req).unwrap();
        old_json.as_object_mut().unwrap().remove("input-files");
        old_json["compactor-version"] = 3.into();
        let (status, body) = post_compact(&url, old_json.to_string()).await;
        let old_cs = assert_ok_change_set(status, &body);

        // A metadata-only move needs no DFS inputs or allocated output IDs.
        let mut movement = ChangeSet::new();
        movement.set_shard_id(1);
        movement.set_shard_ver(1);
        let compaction = movement.mut_compaction();
        compaction.cf = WRITE_CF as i32;
        compaction.level = 1;
        compaction.mut_top_deletes().push(9001);
        let mut table = kvenginepb::TableCreate::new();
        table.set_id(9001);
        table.set_level(2);
        compaction.mut_table_creates().push(table);
        let move_req = CompactionRequest {
            shard_id: 1,
            shard_ver: 1,
            compactor_version: CURRENT_COMPACTOR_VERSION,
            metadata_change: Some(movement.write_to_bytes().unwrap()),
            ..Default::default()
        };
        let (status, body) = post_compact(&url, serde_json::to_string(&move_req).unwrap()).await;
        assert_eq!(assert_ok_change_set(status, &body), movement);

        // The same inputs sent with input metadata succeed too, and
        // produce the same shape of result.
        let streamed_req = l1_plus_request(
            (9001, &upper_meta),
            (9002, &lower_meta),
            input_size,
            9200..9216,
        );
        let fetched_before =
            kvengine::metrics::ENGINE_COMPACTION_STREAMING_FETCHED_BYTES_TOTAL.get();
        let (status, body) =
            post_compact(&url, serde_json::to_string(&streamed_req).unwrap()).await;
        let streamed_cs = assert_ok_change_set(status, &body);
        assert_eq!(
            old_cs.get_compaction().get_table_creates().len(),
            streamed_cs.get_compaction().get_table_creates().len()
        );
        // The worker runs in this process, so its prefetch counter says whether
        // the request really read by segment. Without this the case passes just as well
        // with `[compaction-streaming] enabled` set to false.
        assert!(
            kvengine::metrics::ENGINE_COMPACTION_STREAMING_FETCHED_BYTES_TOTAL.get()
                > fetched_before,
            "the streaming request fetched no segments"
        );

        // A streaming request whose metadata lies (meta offset past the end of
        // the file) fails with an error response instead of killing the
        // service.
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
