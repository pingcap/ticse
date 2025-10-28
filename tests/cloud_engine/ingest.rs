// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{thread, time::Duration};

use bytes::{BufMut, BytesMut};
use cloud_server::status_server::SstMeta;
use fail::FailScenario;
use http::{Method, Request, StatusCode};
use hyper::{Body, Client};
use kvengine::{dfs::DFSConfig, Engine, WRITE_CF, WRITE_CF_BOTTOM_LEVEL};
use kvproto::metapb;
use pd_client::PdClient;
use serde_json::{json, Value as JsonValue};
use tempfile::TempDir;
use test_cloud_server::{
    alloc_node_id_vec, oss::ObjectStorageService, util::request_major_compact_on_store,
    ServerCluster, ServerClusterBuilder, TikvWorkerOptions,
};
use tikv::config::TikvConfig;

use crate::{alloc_node_id, i_to_tidb_key, i_to_val};

const NODES_SIZE: usize = 1;

/// Test cluster context that owns all necessary resources.
/// Fields are ordered to ensure correct destruction order - later fields drop
/// first.
struct TestCluster {
    // Must be kept alive for the entire test
    _base_dir: TempDir,
    _oss: ObjectStorageService,

    // Cluster and its metadata (public for direct access)
    pub cluster: ServerCluster,
    pub nodes: Vec<u16>,
}

/// Setup a basic test cluster
fn setup_test_cluster(test_name: &str) -> TestCluster {
    let base_dir = tempfile::Builder::new()
        .prefix(test_name)
        .tempdir()
        .unwrap();

    // Start mock S3 service
    let oss_dir = base_dir.path().join("oss");
    let mut oss = ObjectStorageService::new(oss_dir.clone());
    oss.start_server();

    // Configure DFS
    let dfs_config = DFSConfig {
        prefix: test_name.to_string(),
        s3_endpoint: format!("http://127.0.0.1:{}", oss.port()),
        s3_key_id: "admin".to_string(),
        s3_secret_key: "admin".to_string(),
        s3_bucket: test_name.to_string(),
        s3_region: "local".to_string(),
        zstd_compression_level: "3".to_string(),
        ..Default::default()
    };

    // Start TiKV cluster
    let nodes: Vec<_> = (0..NODES_SIZE).map(|_| alloc_node_id()).collect();
    let mut cluster = ServerClusterBuilder::new(nodes.clone(), |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
    })
    .pd_server_cnt(1)
    .tikv_worker_cnt(1)
    .build();

    cluster.start_tikv_workers(alloc_node_id_vec(1), TikvWorkerOptions::default());
    cluster.wait_region_replicated(&[], NODES_SIZE);

    TestCluster {
        _base_dir: base_dir,
        _oss: oss,
        cluster,
        nodes,
    }
}

/// Prepare SST data for a key range.
fn prepare_sst_data(start: usize, end: usize, value_offset: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    (start..end)
        .map(|i| (i_to_tidb_key(i), i_to_val(i + value_offset)))
        .collect()
}

/// Verify data correctness by reading and comparing values.
fn verify_data(tikv_client: &mut crate::ClusterClient, kvs: &[(Vec<u8>, Vec<u8>)]) {
    for (key, expected_val) in kvs {
        let (val, _) = tikv_client.must_get_key(key, tikv_util::time::Instant::now());
        assert_eq!(val, *expected_val);
    }
}

/// Build ingest HTTP request URL.
fn build_ingest_url(
    cluster: &ServerCluster,
    nodes: &[u16],
    region_id: u64,
    epoch_version: u64,
) -> String {
    let pd_client = cluster.get_pd_client();
    let cluster_id = pd_client.get_cluster_id().unwrap();
    let status_addr = cluster.status_addr(nodes[0]);
    format!(
        "http://{}/ingest_s3?cluster_id={}&region_id={}&epoch_version={}",
        status_addr, cluster_id, region_id, epoch_version
    )
}

/// Trigger major compaction on all stores.
fn trigger_major_compaction(
    runtime: &tokio::runtime::Runtime,
    stores: &[metapb::Store],
    region_id: u64,
) {
    for store in stores {
        runtime.block_on(request_major_compact_on_store(
            store,
            &format!("major_compact=true&region_id={}", region_id),
            false,
        ));
    }
}

/// Check for same-level overlap and assert no overlap exists.
fn check_and_assert_no_overlap(engine: &Engine, region_id: u64) {
    let target_level = WRITE_CF_BOTTOM_LEVEL as usize;
    let all_levels = engine.get_cf_levels_files(region_id, WRITE_CF);

    // Check if the target level exists and has files
    if target_level >= all_levels.len() || all_levels[target_level].is_empty() {
        return; // No files at this level, nothing to check
    }

    let files = &all_levels[target_level];

    // Check for overlapping files at the same level
    // Two ranges overlap if: start1 <= end2 && start2 <= end1
    for i in 0..files.len() {
        for j in (i + 1)..files.len() {
            let (id1, start1, end1) = &files[i];
            let (id2, start2, end2) = &files[j];

            let has_overlap = start1.as_ref() <= end2.as_ref() && start2.as_ref() <= end1.as_ref();

            assert!(
                !has_overlap,
                "Same-level overlap detected in L{}: File {} [{:?}..{:?}] overlaps with File {} [{:?}..{:?}], violates LSM invariants.\nAll L{} files: {:?}",
                target_level,
                id1,
                start1.as_ref(),
                end1.as_ref(),
                id2,
                start2.as_ref(),
                end2.as_ref(),
                target_level,
                files
                    .iter()
                    .map(|(id, s, b)| (id, s.as_ref(), b.as_ref()))
                    .collect::<Vec<_>>()
            );
        }
    }
}

// Helper: write SST via tikv-worker /write_sst endpoint
fn write_sst(
    cluster: &test_cloud_server::ServerCluster,
    kvs: &[(Vec<u8>, Vec<u8>)],
    commit_ts: u64,
) -> SstMeta {
    let pd_client = cluster.get_pd_client();
    let dfs = cluster.get_dfs().unwrap();
    let runtime = dfs.get_runtime();
    let cluster_id = pd_client.get_cluster_id().unwrap();

    // Encode data in write_sst format
    let mut body_buf = BytesMut::new();
    for (key, val) in kvs {
        body_buf.put_u16_le(key.len() as u16);
        body_buf.put_slice(key);
        body_buf.put_u32_le(val.len() as u32);
        body_buf.put_slice(val);
    }
    let body_bytes = body_buf.freeze();

    // Send write_sst request
    let write_url = format!(
        "http://{}/write_sst?cluster_id={}&commit_ts={}",
        cluster.tikv_worker_endpoints()[0],
        cluster_id,
        commit_ts
    );

    let http_client = Client::new();
    let req = Request::builder()
        .method(Method::PUT)
        .uri(&write_url)
        .header("Content-Type", "application/octet-stream")
        .body(Body::from(body_bytes))
        .unwrap();

    let resp = runtime.block_on(http_client.request(req)).unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let bytes = runtime
        .block_on(hyper::body::to_bytes(resp.into_body()))
        .unwrap();

    let resp_body: JsonValue = serde_json::from_slice(&bytes).unwrap();
    let sst_meta_json = resp_body.get("sst_meta").unwrap();
    serde_json::from_value(sst_meta_json.clone()).unwrap()
}

// Helper: ingest SST via TiKV status server /ingest_s3 endpoint
fn ingest_sst(
    cluster: &test_cloud_server::ServerCluster,
    nodes: &[u16],
    sst_meta: &SstMeta,
    target_key: &[u8],
) {
    let pd_client = cluster.get_pd_client();
    let dfs = cluster.get_dfs().unwrap();
    let runtime = dfs.get_runtime();
    let cluster_id = pd_client.get_cluster_id().unwrap();

    let region = pd_client.get_region(target_key).unwrap();
    let region_id = region.get_id();
    let epoch = region.get_region_epoch().clone();

    let node_id = nodes[0];
    let status_addr = cluster.status_addr(node_id);
    let ingest_url = format!(
        "http://{}/ingest_s3?cluster_id={}&region_id={}&epoch_version={}",
        status_addr,
        cluster_id,
        region_id,
        epoch.get_version()
    );

    let req_body = json!(sst_meta).to_string();
    let http_client = Client::new();

    let ingest_req = Request::builder()
        .method(Method::POST)
        .uri(&ingest_url)
        .header("Content-Type", "application/json")
        .body(Body::from(req_body))
        .unwrap();

    let ingest_resp = runtime.block_on(http_client.request(ingest_req)).unwrap();
    assert_eq!(ingest_resp.status(), StatusCode::OK);
}

// =============================================================================
// Ingest-Compaction Race Tests
// Includes:
//   - test_ingest_compaction_race_when_compaction_apply_first
//   - test_ingest_compaction_race_when_ingest_apply_first
//
// When ingest and compaction race on the same region, there are two
// theoretical scenarios that could lead to same-level file overlap in the
// KvEngine LSM-tree:
//   - Scenario 1: Ingest picks level → Compaction applies → Ingest propose +
//     applies. Timeline:
//       1. Ingest picks target level L3 based on current LSM state
//       2. Before ingest propose, compaction runs and applies its changeset
//          - Compaction merges files, potentially changing L3's structure
//       3. Ingest propose + applies to L3 with outdated level choice
//          - Result: Could create overlap if compaction's output overlaps
//            ingest's range
//     Why this CANNOT happen in current implementation:
//       - Ingest's pick and propose are atomic in single-threaded peer_fsm
//       - Once ingest enters FSM, it picks level and proposes in same execution
//       - Compaction can not propose changeset until ingest completes
//       - Actual order: Ingest (pick + propose) atomically → Compaction propose
//       - Therefore, compaction applies after ingest, so this scenario reduces
//         to Scenario 2 where compaction applies after ingest
//   - Scenario 2: Compaction picks inputs → Ingest propose + applies →
//     Compaction applies. Timeline:
//       1. Compaction picks input files based on current LSM state
//       2. Before compaction applies, ingest runs and applies to L3
//          - A new file appears in L3
//       3. Compaction propose + applies using its old input selection,
//          outputting to L3
//          - Result: Compaction's output could overlap with the newly ingested
//            file
//     Why this CAN happen in CSE:
//       - Compaction's pick happens in background worker (outside peer_fsm)
//       - Before compaction proposes changeset, ingest can enter FSM and
//         complete
//       - Compaction then proposes with outdated input selection
//       - Possible order: Compaction pick → Ingest (pick + propose + apply) →
//         Compaction propose + apply
// =============================================================================

/// Test attempting to simulate Scenario 1: Ingest picks level before compaction
/// applies.
///
/// Setup: Create gap [50, 100) in L3 with files [0, 50) and [100, 150)
///
/// Execution:
/// T1: Start ingest [50, 100), pause at ingest_after_level_chosen failpoint
/// T2: Trigger major compaction while ingest is paused
/// T3: Resume ingest
///
/// Actual result:
/// Due to peer_fsm's single-threaded nature, when ingest pauses at the failpoint,
/// it's still occupying peer_fsm. Trigger compaction's raft log (setting
/// MANUAL_MAJOR_COMPACTION property) cannot be proposed until ingest finishes.
/// So compaction's trigger log, execution, and changeset all happen AFTER ingest
/// completes, no overlap occurs.
/// If peer_fsm becomes multi-threaded in future, this test could verify overlap
/// detection for Scenario 1.
/// In current implementation, this case reduces to the same scenario as
/// test_ingest_compaction_race_when_ingest_apply_first.
#[test]
fn test_ingest_compaction_race_when_compaction_apply_first() {
    test_util::init_log_for_test();

    let test_ctx = setup_test_cluster("test_ingest_compaction_race");
    let cluster = &test_ctx.cluster;
    let nodes = &test_ctx.nodes;
    let mut tikv_client = cluster.new_client();
    let pd_client = cluster.get_pd_client();
    let dfs = cluster.get_dfs().unwrap();
    let runtime = dfs.get_runtime();

    // 1. Prepare SST data: [0, 50), [50, 100), [100, 150)
    let data_0_50 = prepare_sst_data(0, 50, 0);
    let data_50_100 = prepare_sst_data(50, 100, 1000);
    let data_100_150 = prepare_sst_data(100, 150, 0);

    // 2. Write SST files
    let sst_0_50 = write_sst(cluster, &data_0_50, 100);
    let sst_50_100 = write_sst(cluster, &data_50_100, 200);
    let sst_100_150 = write_sst(cluster, &data_100_150, 101);

    // 3. Ingest [0, 50) and [100, 150) → L3 has gap [50, 100)
    ingest_sst(cluster, nodes, &sst_0_50, &data_0_50[0].0);
    ingest_sst(cluster, nodes, &sst_100_150, &data_100_150[0].0);
    verify_data(&mut tikv_client, &data_0_50);
    verify_data(&mut tikv_client, &data_100_150);

    let region = pd_client.get_region(&data_0_50[0].0).unwrap();
    let region_id = region.get_id();
    let stores = pd_client.get_all_stores(true).unwrap();
    let engine = cluster.get_kvengine(nodes[0]);

    // 4. Setup failpoint to delay ingest after level selection
    // Note: Using sleep(1500) instead of pause to avoid thread deadlock
    // The delay must be long enough for compaction to complete before ingest
    // proposes
    let _scenario = FailScenario::setup();
    fail::cfg("ingest_after_level_chosen", "sleep(1500)").unwrap();

    // 5. Start ingest [50, 100) in background (will be delayed at failpoint)
    let ingest_url = build_ingest_url(
        cluster,
        nodes,
        region_id,
        region.get_region_epoch().get_version(),
    );
    let ingest_body = json!(sst_50_100).to_string();
    let ingest_task = runtime.spawn(async move {
        let client = Client::new();
        let req = Request::builder()
            .method(Method::POST)
            .uri(&ingest_url)
            .header("Content-Type", "application/json")
            .body(Body::from(ingest_body))
            .unwrap();
        let resp = client.request(req).await.expect("ingest failed");
        assert_eq!(resp.status(), StatusCode::OK);
    });
    // Wait for ingest to reach failpoint
    thread::sleep(Duration::from_millis(100));

    // 6. Trigger compaction while ingest is delayed Compaction must complete BEFORE
    //    ingest proposes Compaction merges L3 [0, 50) + [100, 150) → [0, 150)
    trigger_major_compaction(runtime, &stores, region_id);
    // Wait for compaction to complete (must finish before ingest's 3s delay
    // expires)
    thread::sleep(Duration::from_secs(2));

    // 7. Wait for delayed ingest [50, 100) to complete Now L3 has both [0, 150) and
    //    [50, 100) → OVERLAP!
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), ingest_task)
            .await
            .expect("ingest timed out")
            .expect("ingest failed");
    });
    // Wait for ingest to be fully applied to shard meta
    thread::sleep(Duration::from_secs(1));

    // 8. Assert no overlap exists - the detection mechanism should have prevented
    //    it
    check_and_assert_no_overlap(&engine, region_id);
}

/// Test simulating Scenario 2: Compaction picks inputs before ingest applies.
///
/// Setup: Create gap [50, 100) in L3 with files [0, 50) and [100, 150)
///
/// Execution:
/// 1. T1: Start major compaction, pause at major_compaction_after_input_determined
///    (after input selection)
/// 2. T2: While compaction is paused, ingest [50, 100) starts and completes
/// 3. T3: Resume compaction, which proposes using outdated input selection
///
/// Result:
/// This scenario CAN happen. Overlap detection prevents the race.
#[test]
fn test_ingest_compaction_race_when_ingest_apply_first() {
    test_util::init_log_for_test();

    let test_ctx = setup_test_cluster("test_ingest_compaction_race_ingest_first");
    let cluster = &test_ctx.cluster;
    let nodes = &test_ctx.nodes;
    let mut tikv_client = cluster.new_client();
    let pd_client = cluster.get_pd_client();
    let dfs = cluster.get_dfs().unwrap();
    let runtime = dfs.get_runtime();

    // 1. Prepare SST data: [0, 50), [50, 100), [100, 150)
    let data_0_50 = prepare_sst_data(0, 50, 0);
    let data_50_100 = prepare_sst_data(50, 100, 1000);
    let data_100_150 = prepare_sst_data(100, 150, 0);

    // 2. Write SST files
    let sst_0_50 = write_sst(cluster, &data_0_50, 100);
    let sst_50_100 = write_sst(cluster, &data_50_100, 200);
    let sst_100_150 = write_sst(cluster, &data_100_150, 101);

    // 3. Ingest [0, 50) and [100, 150) → L3 has gap [50, 100)
    ingest_sst(cluster, nodes, &sst_0_50, &data_0_50[0].0);
    ingest_sst(cluster, nodes, &sst_100_150, &data_100_150[0].0);
    verify_data(&mut tikv_client, &data_0_50);
    verify_data(&mut tikv_client, &data_100_150);

    let region = pd_client.get_region(&data_0_50[0].0).unwrap();
    let region_id = region.get_id();
    let stores = pd_client.get_all_stores(true).unwrap();
    let engine = cluster.get_kvengine(nodes[0]);

    // 4. Setup failpoint to pause compaction after input determination
    let _scenario = FailScenario::setup();
    fail::cfg("major_compaction_after_input_determined", "pause").unwrap();

    // 5. Trigger compaction in background (will pause after selecting input files)
    let compaction_task = {
        let stores = stores.clone();
        runtime.spawn(async move {
            for store in stores.iter() {
                request_major_compact_on_store(
                    store,
                    &format!("major_compact=true&region_id={}", region_id),
                    false,
                )
                .await;
            }
        })
    };
    // Wait for compaction to reach failpoint (paused after input selection)
    thread::sleep(Duration::from_millis(500));

    // 6. Ingest [50, 100) while compaction is paused L3 now has: [0, 50), [50,
    //    100), [100, 150)
    ingest_sst(cluster, nodes, &sst_50_100, &data_50_100[0].0);

    // 7. Resume compaction, merges [0, 50) + [100, 150) → [0, 150) L3 now has: [0,
    //    150) and [50, 100) → OVERLAP!
    fail::remove("major_compaction_after_input_determined");
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), compaction_task)
            .await
            .expect("compaction timed out")
            .expect("compaction failed");
    });
    // Wait for compaction to be fully applied to shard meta
    thread::sleep(Duration::from_secs(1));

    // 8. Assert no overlap exists - the detection mechanism should have prevented
    //    it
    check_and_assert_no_overlap(&engine, region_id);
}
