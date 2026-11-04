// Copyright 2023 PingCAP, Inc.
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

use std::{collections::HashMap, fs, sync::Arc, time::Duration};

use api_version::ApiV2;
use bytes::Bytes;
use futures::executor::block_on;
use http::StatusCode;
use hyper::{Body, Client, Request};
use kvengine::{
    WRITE_CF, WRITE_CF_BOTTOM_LEVEL,
    dfs::DFSConfig,
    table::{ChecksumType, ZSTD_COMPRESSION},
    util::new_table_create_pb,
};
use kvenginepb::ChangeSet;
use load_data::task::{LoadDataConfig, LoadDataContext};
use log_wrappers::hex;
use pd_client::PdClient;
use protobuf::Message;
use rstest::rstest;
use test_cloud_server::{
    ServerCluster,
    client::RequestOptions,
    load_data::{build, cleanup, init_task, put_chunks},
    oss::ObjectStorageService,
    util::request_major_compact_on_store,
};
use tidb_query_datatype::codec::table;
use tikv::config::TikvConfig;
use tikv_util::{AsyncSafeRuntime, codec::bytes::encode_bytes, info};

use crate::{TestEncryptionMode, alloc_node_id_vec};

const KEYSPACE_ID: u32 = 123;
const DATA_COUNT: usize = 2000;
const WRITER_COUNT: usize = 5;
const DATA_BATCH_SIZE: usize = 10;
const COMPRESSION_TYPE: u8 = ZSTD_COMPRESSION;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

#[test]
fn test_load_data_http_statistics_and_frozen_input() {
    test_util::init_log_for_test();
    let mut cluster = test_cloud_server::cluster::ServerClusterBuilder::new(
        alloc_node_id_vec(1),
        |_, _: &mut TikvConfig| {},
    )
    .pd_server_cnt(1)
    .build_ext();
    cluster.generate_tikv_worker_configs(
        alloc_node_id_vec(1),
        test_cloud_server::cluster::TikvWorkerOptions::default(),
    );
    let checkpoint_dir = &cluster
        .tikv_worker_configs()
        .values()
        .next()
        .unwrap()
        .data_dir;
    // Recover older tasks and unsupported modes through the actual worker startup.
    for version in [0, 1, 9] {
        let task_id = format!("http-existing-{version}");
        let checkpoint = serde_json::json!({
            "task_id": task_id, "integrity_check_version": version,
            "state": "IngestedSst", "building_worker_count": 0,
            "kvpairs_workers_ctx": {"0": {"flushed_chunk_ids": {"7":1}}}
        });
        let filename =
            load_data::checkpoint::LocalFileCheckpointStorage::get_file_name_by_taskid(task_id);
        fs::write(
            std::path::Path::new(checkpoint_dir).join(filename),
            serde_json::to_vec(&checkpoint).unwrap(),
        )
        .unwrap();
    }
    cluster.start_tikv_workers_on_existed_configs(2);
    let endpoint = cluster.tikv_worker_endpoints().pop().unwrap();
    let cluster_id = cluster.get_pd_client().get_cluster_id().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let request = |method: http::Method, query: &str, body: &'static str| {
        let req = Request::builder()
            .method(method)
            .uri(format!(
                "http://{endpoint}/load_data?cluster_id={cluster_id}&{query}"
            ))
            .body(Body::from(body))
            .unwrap();
        runtime.block_on(async {
            let response = Client::new().request(req).await.unwrap();
            let status = response.status();
            let body = hyper::body::to_bytes(response.into_body()).await.unwrap();
            (status, body)
        })
    };
    let query = "task_id=http-statistics";
    for version in [0, 1, 9] {
        let task_query = format!("task_id=http-existing-{version}");
        let (status, body) = request(
            http::Method::GET,
            &format!("{task_query}&kv_statistics=true"),
            "",
        );
        assert_eq!(status, StatusCode::OK);
        let statistics: load_data::task::LoadDataKvStatistics =
            serde_json::from_slice(&body).unwrap();
        assert_eq!(statistics.version, 0);
        assert_eq!(statistics.integrity_check_version, version);
        assert_eq!(statistics.senders[&7].received_kvs, None);
        assert_eq!(statistics.integrity_verified, version == 1);
        let (_, body) = request(http::Method::GET, &task_query, "");
        let progress: load_data::task::LoadTaskStates = serde_json::from_slice(&body).unwrap();
        assert_eq!(progress.finished, version != 9);
        if version == 9 {
            assert!(progress.error.contains("unsupported"));
        }
    }
    assert_eq!(request(http::Method::POST, query, "").0, StatusCode::OK);
    let statistics_query = format!("{query}&kv_statistics=true");
    let (status, body) = request(http::Method::GET, &statistics_query, "");
    assert_eq!(status, StatusCode::OK);
    let initial: load_data::task::LoadDataKvStatistics = serde_json::from_slice(&body).unwrap();
    assert_eq!(initial.task_id, "http-statistics");
    assert_eq!(initial.version, 1);
    assert_eq!(initial.integrity_check_version, 2);
    assert_eq!(initial.supported_integrity_check_version, 2);
    assert!(!initial.receiving_frozen);
    assert!(!initial.integrity_verified);
    assert!(initial.senders.is_empty());
    let (_, progress) = request(http::Method::GET, query, "");
    assert!(
        serde_json::from_slice::<serde_json::Value>(&progress)
            .unwrap()
            .get("senders")
            .is_none()
    );

    // An empty task freezes and verifies known zero counts through the HTTP API.
    assert_eq!(
        request(http::Method::POST, &format!("{query}&build=true"), "").0,
        StatusCode::OK
    );
    let deadline = std::time::Instant::now() + DEFAULT_TIMEOUT;
    loop {
        let (_, body) = request(http::Method::GET, &statistics_query, "");
        let statistics: load_data::task::LoadDataKvStatistics =
            serde_json::from_slice(&body).unwrap();
        if statistics.integrity_verified {
            assert!(statistics.receiving_frozen);
            assert!(statistics.sort_dropped_kvs.values().all(|n| *n == Some(0)));
            break;
        }
        assert!(std::time::Instant::now() < deadline, "task did not finish");
        std::thread::sleep(Duration::from_millis(10));
    }
    let put_query = format!("{query}&writer_id=7&chunk_id=1");
    let (status, body) = request(http::Method::PUT, &put_query, "late");
    assert_eq!(status, StatusCode::CONFLICT);
    let late: load_data::task::PutChunkResult = serde_json::from_slice(&body).unwrap();
    assert!(late.error.contains("frozen"));
    assert!(late.rejected_after_freeze);
    assert_eq!(late.handled_chunk_id, 0);
    let (status, body) = request(http::Method::PUT, &put_query, "");
    assert_eq!(status, StatusCode::OK);
    let probe: load_data::task::PutChunkResult = serde_json::from_slice(&body).unwrap();
    assert!(probe.error.is_empty());
    let (_, body) = request(
        http::Method::POST,
        &format!("{query}&flush=true&writer_id=7"),
        "",
    );
    let flush: load_data::task::FlushResult = serde_json::from_slice(&body).unwrap();
    assert!(flush.error.is_empty());
    assert!(flush.flushed_chunk_ids.is_empty());
    assert_eq!(
        request(http::Method::GET, "task_id=missing&kv_statistics=true", "").0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        request(http::Method::GET, "kv_statistics=true", "").0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        request(http::Method::POST, &format!("{query}&build=true"), "").0,
        StatusCode::OK
    );
    request(http::Method::DELETE, query, "");
    // Cleanup preserves completion but must not make a late upload look accepted.
    let (status, body) = request(http::Method::PUT, &put_query, "late-after-cleanup");
    assert_eq!(status, StatusCode::CONFLICT);
    let late: load_data::task::PutChunkResult = serde_json::from_slice(&body).unwrap();
    assert!(late.finished);
    assert!(late.canceled);
    assert!(late.rejected_after_freeze);
    cluster.stop_tikv_workers();
    cluster.stop();
}

#[rstest]
#[case(TestEncryptionMode::Legacy)]
#[case(TestEncryptionMode::Metadata)]
fn test_load_data(#[case] encryption_mode: TestEncryptionMode) {
    test_util::init_log_for_test();
    let base_dir = tempfile::Builder::new()
        .prefix("test_load_data")
        .tempdir()
        .unwrap();

    let oss_dir = base_dir.path().join("oss");
    let mut oss = ObjectStorageService::new(oss_dir);
    oss.start_server();
    let dfs_conf = DFSConfig {
        prefix: "load_data".to_string(),
        s3_endpoint: format!("http://127.0.0.1:{}", oss.port()),
        s3_key_id: "admin".to_string(),
        s3_secret_key: "admin".to_string(),
        s3_bucket: "load_data".to_string(),
        s3_region: "local".to_string(),
        zstd_compression_level: "3".to_string(),
        ..Default::default()
    };

    let runtime = Arc::new(AsyncSafeRuntime::new(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .thread_name("load_data_worker")
            .enable_all()
            .build()
            .unwrap(),
    ));
    let node_ids = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(node_ids.clone(), |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_conf.clone();
    });
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();

    match pd_client
        .set_keyspace_encryption(KEYSPACE_ID, encryption_mode.keyspace_encryption_config())
    {
        Ok(_) => {}
        Err(err) if pd_client::grpc_error_is_unimplemented(&err) => {
            info!("set_keyspace_encryption is not supported, skip");
        }
        Err(err) => {
            panic!("set_keyspace_encryption failed: {:?}", err)
        }
    }
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    // Init task.
    // Total data size is about 1.3MB = 10000 * (23 + 120)
    let load_data_config = LoadDataConfig {
        kvpairs_worker_num: 2,
        building_worker_num: 2,
        max_in_mem_size: 1024, // 1KB
        flush_batch_size: 512,
        block_size: 1024,
        sst_file_size: 4 * 1024,
        region_size: 16 * 1024,
        coarse_split_size: 128 * 1024,
        enable_checkpoint: false,
        rg_config: None,
        checksum_type: ChecksumType::Crc32,
        ..Default::default()
    };

    let dfs = kvengine::dfs::new_dfs_from_config(dfs_conf);
    let master_key = cluster.get_kvengine(node_ids[0]).get_master_key();
    let load_data_dir = base_dir.path().join("load_data");
    fs::create_dir_all(&load_data_dir).unwrap();
    let start_ts = block_on(pd_client.get_tso()).unwrap().into_inner();
    let commit_ts = block_on(pd_client.get_tso()).unwrap().into_inner();
    let load_data_ctx = LoadDataContext {
        dir: load_data_dir,
        dfs,
        pd: pd_client,
        runtime: runtime.clone(),
        master_key,
        encryption_key_manager: cluster
            .get_kvengine(node_ids[0])
            .get_encryption_key_manager(),
    };

    // write table 1 and table 11, then trigger major compaction to build L3 file.
    for i in (0..100).step_by(10) {
        let key_prefix_1 = table_key_prefix(1);
        let key_prefix_11 = table_key_prefix(11);
        client.put_kv(
            i..i + 10,
            |i| i_to_key_with_prefix(&key_prefix_1, i),
            i_to_val,
        );
        client.put_kv(
            i..i + 10,
            |i| i_to_key_with_prefix(&key_prefix_11, i),
            i_to_val,
        );
    }
    let stores = client.pd_client().get_all_stores(true).unwrap();
    for store in &stores {
        let query = format!("major_compact=true&keyspace_id={}", KEYSPACE_ID);
        load_data_ctx
            .runtime
            .block_on(request_major_compact_on_store(store, query.as_str(), false))
    }

    let (scheduler, worker_handle) = init_task(
        load_data_config.clone(),
        load_data_ctx.clone(),
        start_ts,
        commit_ts,
    );

    // Put chunks.
    let keyspace_prefix = table_key_prefix(5);
    let i_to_key = move |i: usize| -> Vec<u8> { i_to_key_with_prefix(&keyspace_prefix, i) };
    let i_to_row_id = move |i: usize| -> Vec<u8> { i.to_be_bytes().to_vec() };
    let dup_count_fn = |i| {
        if i % DATA_BATCH_SIZE == 0 {
            i % 3 + 1
        } else {
            0
        }
    };
    let ref_store = put_chunks(
        &scheduler,
        WRITER_COUNT,
        DATA_COUNT,
        DATA_BATCH_SIZE,
        i_to_key,
        i_to_val,
        i_to_row_id,
        DEFAULT_TIMEOUT,
        dup_count_fn,
    );
    let raw_kvs = DATA_COUNT + 2 * (0..DATA_COUNT).map(dup_count_fn).sum::<usize>();
    let uploaded = scheduler.kv_statistics().unwrap();
    assert_eq!(uploaded.version, 1);
    assert_eq!(uploaded.senders.len(), WRITER_COUNT);
    assert_eq!(
        uploaded
            .senders
            .values()
            .map(|s| s.received_kvs.unwrap())
            .sum::<usize>(),
        raw_kvs
    );

    // Build.
    build(&scheduler, COMPRESSION_TYPE, DEFAULT_TIMEOUT).unwrap();
    let statistics = scheduler.kv_statistics().unwrap();
    let sort_dropped: usize = statistics
        .sort_dropped_kvs
        .values()
        .map(|n| n.unwrap())
        .sum();
    let build_dropped: usize = statistics
        .build_dropped_kvs
        .values()
        .map(|n| n.unwrap())
        .sum();
    assert_eq!(raw_kvs, DATA_COUNT + sort_dropped + build_dropped);
    assert_eq!(statistics.senders, uploaded.senders);
    let states = scheduler.states();
    assert_eq!(states.total_kvs, DATA_COUNT);
    let checkpoint = scheduler
        .checkpoint_store
        .lock()
        .unwrap()
        .load_checkpoint_ctx();
    assert!(checkpoint.integrity_check_enabled());
    checkpoint.verify_integrity(states.total_kvs).unwrap();
    assert_eq!(
        states.duplicated_entries.len(),
        DATA_COUNT / DATA_BATCH_SIZE
    );
    let dup_key_prefix = hex::hex_encode(ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID));
    for (i, dup_entry) in states.duplicated_entries.iter().enumerate() {
        assert!(dup_entry.key.starts_with(dup_key_prefix.as_str()));

        let idx = DATA_BATCH_SIZE * i;
        let dup_count = dup_count_fn(idx);
        for j in 0..=dup_count {
            assert_eq!(
                dup_entry.values[j],
                hex::hex_encode(i_to_val(idx + j)),
                "i={} j={}",
                i,
                j
            );
        }
    }

    // Cleanup.
    cleanup(&scheduler, worker_handle);

    // Verify data consistency.
    let verified_count = client
        .verify_data_with_given_ref_store(&ref_store, None, &RequestOptions::default())
        .expect("verify_data_with_given_ref_store");
    assert_eq!(verified_count, (DATA_COUNT, 0));

    // Verify that a `table create` contains only one table id
    verify_table_creates(&cluster);

    // Empty tasks and a single KV leave builders unused in the real dispatcher.
    for data_count in [0, 1] {
        let start_ts = block_on(load_data_ctx.pd.get_tso()).unwrap().into_inner();
        let commit_ts = block_on(load_data_ctx.pd.get_tso()).unwrap().into_inner();
        let (scheduler, worker_handle) = init_task(
            LoadDataConfig {
                kvpairs_worker_num: 1,
                ..load_data_config.clone()
            },
            load_data_ctx.clone(),
            start_ts,
            commit_ts,
        );
        assert_eq!(
            scheduler.kv_statistics().unwrap().build_dropped_kvs,
            HashMap::new()
        );
        if data_count > 0 {
            put_chunks(
                &scheduler,
                1,
                data_count,
                1,
                |i| i_to_key_with_prefix(&table_key_prefix(6), i),
                i_to_val,
                |i| i.to_be_bytes().to_vec(),
                DEFAULT_TIMEOUT,
                |_| 0,
            );
        }
        build(&scheduler, COMPRESSION_TYPE, DEFAULT_TIMEOUT).unwrap();
        let statistics = scheduler.kv_statistics().unwrap();
        assert_eq!(
            statistics.build_dropped_kvs,
            if data_count == 0 {
                HashMap::new()
            } else {
                HashMap::from([(0, Some(0))])
            }
        );
        assert_eq!(scheduler.states().total_kvs, data_count);
        let recovered = scheduler
            .checkpoint_store
            .lock()
            .unwrap()
            .load_checkpoint_ctx();
        assert_eq!(recovered.kv_statistics(), statistics);
        cleanup(&scheduler, worker_handle);
    }

    cluster.stop();
}

#[test]
fn test_ingest_files_key_not_in_region() {
    let node_ids = alloc_node_id_vec(1);
    let mut cluster = ServerCluster::new(node_ids, |_, _conf: &mut TikvConfig| {});
    cluster.wait_region_replicated(&[], 1);
    let pd_client = cluster.get_pd_client();
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    let keyspace_prefix = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
    let mut split_key = keyspace_prefix.to_vec();
    split_key.extend(table::encode_row_key(11, 100));
    client.split(&split_key);
    cluster.wait_region_replicated(&split_key, 1);

    let mut region_key = keyspace_prefix.to_vec();
    region_key.extend(table::encode_row_key(11, 200));
    client.put_kv(0..1, |_| region_key.clone(), |_| b"ready".to_vec());
    client.clear_region_cache();
    let region_info = pd_client
        .get_region_info(&encode_bytes(&region_key))
        .unwrap();
    let region = &region_info.region;
    let leader = region_info.leader.as_ref().unwrap();
    assert_eq!(region.get_start_key(), encode_bytes(&split_key).as_slice());

    let mut cs = ChangeSet::default();
    cs.set_shard_id(region.get_id());
    cs.set_shard_ver(region.get_region_epoch().get_version());
    cs.mut_ingest_files().set_max_ts(1);
    cs.mut_ingest_files()
        .mut_table_creates()
        .push(new_table_create_pb(
            1,
            WRITE_CF_BOTTOM_LEVEL,
            WRITE_CF as i32,
            table::encode_row_key(11, 1),
            table::encode_row_key(11, 2),
            0,
        ));

    let leader_store = pd_client.get_store(leader.get_store_id()).unwrap();
    let req = Request::post(format!(
        "http://{}/ingest_files?cluster_id={}",
        leader_store.get_status_address(),
        pd_client.get_cluster_id().unwrap()
    ))
    .body(Body::from(cs.write_to_bytes().unwrap()))
    .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let resp = rt.block_on(Client::new().request(req)).unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);

    let mut errpb = kvproto::errorpb::Error::default();
    errpb
        .merge_from_bytes(
            &rt.block_on(hyper::body::to_bytes(resp.into_body()))
                .unwrap(),
        )
        .unwrap();
    assert!(errpb.has_key_not_in_region(), "error: {:?}", errpb);
    cluster.stop();
}

// 120 bytes
fn i_to_val(i: usize) -> Vec<u8> {
    format!("val_{:08}", i).repeat(10).into_bytes()
}

fn i_to_key_with_prefix(prefix: &[u8], i: usize) -> Vec<u8> {
    let mut key = prefix.to_vec();
    // load_data will parse table id from key
    key.extend(table::encode_row_key((i / 100 + 1) as i64, i as i64));
    key
}

fn table_key_prefix(table_id: u64) -> Vec<u8> {
    let mut key = vec![];
    key.extend(ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID));
    key.extend(table::TABLE_PREFIX);
    key.extend_from_slice(&table_id.to_be_bytes());
    key.extend(table::RECORD_PREFIX_SEP);
    key
}

// verify_table_creats will verify that a `table create` contains only one table
// id.
fn verify_table_creates(cluster: &ServerCluster) {
    let pd_client = cluster.get_pd_client();
    let nodes = cluster.get_nodes();
    let mut store_ids: HashMap<u64, u16> = HashMap::new();
    for node in nodes {
        let store_id = cluster.get_store_id(node);
        store_ids.insert(store_id, node);
    }

    let keyspace_prefix = ApiV2::get_txn_keyspace_prefix(KEYSPACE_ID);
    let start_key = i_to_key_with_prefix(&keyspace_prefix, 0);
    let end_key = i_to_key_with_prefix(&keyspace_prefix, DATA_COUNT);
    let encoded_start_key = encode_bytes(&start_key);
    let encoded_end_key = encode_bytes(&end_key);
    let regions = block_on(pd_client.scan_regions(encoded_start_key, encoded_end_key, 0)).unwrap();
    for region in regions {
        let node = store_ids.get(&region.get_leader().get_store_id()).unwrap();
        let kvengine = cluster.get_kvengine(*node);
        let snap = kvengine
            .get_snap_access(region.get_region().get_id())
            .unwrap();
        let (_, cs_bin) = snap.marshal(
            &[(Bytes::from(start_key.clone()), Bytes::from(end_key.clone()))],
            false,
            false,
        );
        let mut cs = ChangeSet::default();
        cs.merge_from_bytes(&cs_bin).unwrap();
        let cs_snap = cs.get_snapshot();
        let table_creates = cs_snap.get_table_creates();
        for table_create in table_creates {
            let smallest = table_create.get_smallest();
            let biggest = table_create.get_biggest();
            let (smallest_table_id, biggest_table_id) = (
                table::decode_table_id(smallest).unwrap(),
                table::decode_table_id(biggest).unwrap(),
            );
            assert_eq!(smallest_table_id, biggest_table_id);
        }
    }
}
