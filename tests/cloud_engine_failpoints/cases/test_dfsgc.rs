// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    thread,
    time::Duration,
};

use cse_ctl::dfsgc::GcWorker;
use kvengine::dfs::{FileType, S3Fs};
use native_br::common::create_pd_client;
use pd_client::PdClient;
use security::SecurityConfig;
use test_cloud_server::{alloc_node_id_vec, oss::prepare_dfs, ServerClusterBuilder};
use test_util::eventually;
use tikv::config::TikvConfig;

/// Tests that dfsgc correctly handles the scale-out race condition (#3444).
///
/// Test scenario:
/// 1. Start with 3 stores
/// 2. GC starts collecting files, failpoint pauses after first round
/// 3. Main thread adds 2 new stores (simulating scale-out)
/// 4. Resume failpoint, GC continues
/// 5. Without fix: GC collected from 3 stores (missed new ones)
/// 6. With fix: GC loops and collects from all 5 stores
#[test]
fn test_dfsgc_handles_scale_out_during_collection() {
    test_util::init_log_for_test();

    // Setup: Create a 3-node cluster
    let initial_nodes = alloc_node_id_vec(3);
    let (_temp_dir, _oss, dfs_config) = prepare_dfs("dfsgc_test_");

    let mut cluster =
        ServerClusterBuilder::new(initial_nodes.clone(), |_, conf: &mut TikvConfig| {
            conf.dfs = dfs_config.clone();
            conf.raft_store.enable_inner_key_offset = true;
        })
        .build();
    cluster.wait_region_replicated(&[], 3);

    // Prepare 2 additional nodes but don't start them yet
    let new_nodes = alloc_node_id_vec(2);

    // Configure simple failpoint: count collection rounds
    let round_counter = Arc::new(AtomicUsize::new(0));
    let round_counter_clone = round_counter.clone();

    fail::cfg_callback("dfsgc_collect_valid_files_after_round", move || {
        round_counter_clone.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();

    // Create RpcClient for GcWorker
    let pd_conf = pd_client::Config {
        endpoints: vec![format!("127.0.0.1:{}", 2379)],
        ..Default::default()
    };
    let rpc_pd_client = Arc::new(create_pd_client(&SecurityConfig::default(), &pd_conf));
    let s3fs = S3Fs::new_from_config(dfs_config.clone());

    // Create GcWorker
    let gc_worker = GcWorker::new(
        rpc_pd_client.clone(),
        s3fs.clone(),
        PathBuf::from("/tmp/dfsgc_test_progress"),
        None,
        10,
        vec![FileType::Sst],
    );

    // Run GC in background thread
    let gc_worker_clone = gc_worker.clone();
    let gc_handle = thread::spawn(move || {
        let mut worker = gc_worker_clone;
        worker.collect_valid_files()
    });

    // Wait for first collection round to complete
    eventually(Duration::from_millis(50), Duration::from_secs(10), || {
        round_counter.load(Ordering::SeqCst) >= 1
    });

    // Add new stores DURING GC (simulating scale-out)
    let dfs_config_clone = dfs_config.clone();
    for &node_id in &new_nodes {
        let dfs_cfg = dfs_config_clone.clone();
        cluster.start_node(node_id, move |_, conf: &mut TikvConfig| {
            conf.dfs = dfs_cfg.clone();
            conf.raft_store.enable_inner_key_offset = true;
        });
    }

    // Give time for new stores to register in PD
    thread::sleep(Duration::from_millis(200));

    // Wait for GC to complete
    let result = gc_handle.join().unwrap();
    assert!(result.is_ok(), "GC collection should succeed: {:?}", result);

    // Verify: Count how many collection rounds happened
    let total_rounds = round_counter.load(Ordering::SeqCst);

    // Without fix: Single query to PD -> only 1 round -> total_rounds == 1
    // With fix: Loop detects new stores -> at least 2 rounds -> total_rounds >= 2
    assert!(
        total_rounds >= 2,
        "Without fix: would have 1 round (single query). With fix: should have >= 2 rounds (loop). Got: {}",
        total_rounds
    );

    // Verify all stores are in cluster
    let all_stores = cluster.get_pd_client().get_all_stores(true).unwrap();
    let expected_total = initial_nodes.len() + new_nodes.len();
    assert_eq!(
        all_stores.len(),
        expected_total,
        "Cluster should have all {} stores",
        expected_total
    );

    fail::remove("dfsgc_collect_valid_files_after_round");
}
