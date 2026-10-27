// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::time::{Duration, Instant};

use pd_client::PdClient;
use rfstore::store::{load_engine_meta, load_witness_apply_state, rlog::CustomBuilder};
use test_raftstore::{new_peer, new_request, sleep_ms};
use test_rfstore::*;
use tikv_util::{config::ReadableDuration, store::new_witness_peer};

use super::FailpointGuard;

#[test]
fn test_witness_gc_waits_for_metadata_io_before_truncating() {
    // Establish the initial pressure session below the pre-flush band. A new
    // witness starts fail-closed until it reports one normal sample.
    let setup_watermark =
        FailpointGuard::new().cfg("mock_disk_space_stats", "return(107374182400,17179869184)");
    let mut cluster = new_node_cluster(0, 3);
    // This test validates real sampling semantics through the scoped failpoint
    // instead of the healthy-disk default used by unrelated test clusters.
    cluster.cfg.raft_store.witness_disk_stats_for_test = None;
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(20);
    let pd = cluster.pd_client.clone();
    pd.disable_default_operator();
    let region_id = cluster.run_conf_change();
    pd.must_add_peer(region_id, new_peer(3, 3));
    pd.must_add_peer(region_id, new_witness_peer(2, 2));
    for i in 0..16 {
        cluster.must_put(format!("key-{i}").as_bytes(), b"before-flush");
    }
    drop(setup_watermark);
    // Keep absolute free space above the control-entry reserve so this test
    // isolates percentage-based retention. The mocked device is 100 GiB with
    // 11 GiB free, or 89% used.
    let low_watermark =
        FailpointGuard::new().cfg("mock_disk_space_stats", "return(107374182400,11811160064)");
    let committed = cluster.raft_state(1, 1).unwrap().get_commit();
    let started = Instant::now();
    while load_witness_apply_state(&cluster.get_raft_engine(2), 2)
        .unwrap()
        .is_none_or(|state| state.get_applied_index() < committed)
    {
        assert!(started.elapsed() < Duration::from_secs(10));
        sleep_ms(10);
    }
    let previous_truncated = cluster.truncated_state(2, 2).unwrap().get_index();
    let guard = FailpointGuard::new().cfg("rfstore_before_save_metadata_on_store_2", "pause");

    // The Full leader persists DFS files; W preprocesses the ChangeSet but
    // cannot persist the Ready carrying the new recoverable metadata yet.
    let region = pd.get_region(b"key-0").unwrap();
    let mut flush = new_request(region_id, region.get_region_epoch().clone(), vec![], false);
    flush.mut_header().set_peer(new_peer(1, 1));
    let mut builder = CustomBuilder::new();
    builder.set_switch_mem_table(1);
    flush.set_custom_request(builder.build());
    let response = cluster.call_command(flush, Duration::from_secs(5)).unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
    let started = Instant::now();
    while load_engine_meta(&cluster.get_raft_engine(2), 2, 2)
        .unwrap()
        .data_sequence
        < committed
    {
        assert!(started.elapsed() < Duration::from_secs(10));
        sleep_ms(10);
    }
    // Several GC ticks execute while IO is blocked. In-memory metadata alone
    // must not authorize removal of the only recoverable log prefix.
    sleep_ms(200);
    assert_eq!(
        cluster.truncated_state(2, 2).unwrap().get_index(),
        previous_truncated
    );
    assert!(rfstore::store::file_refs::legacy_dfs_gc_fenced(
        &cluster.get_raft_engine(2)
    ));
    drop(guard);
    // A durable checkpoint is permission, not an eager-GC command. Keep the
    // optional old prefix while the Raft device remains below 90% used.
    sleep_ms(200);
    assert_eq!(
        cluster.truncated_state(2, 2).unwrap().get_index(),
        previous_truncated
    );
    drop(low_watermark);
    let _high_watermark =
        FailpointGuard::new().cfg("mock_disk_space_stats", "return(107374182400,10737418240)");
    cluster.wait_log_truncated(2, 2, committed);
    let truncated = cluster.truncated_state(2, 2).unwrap().get_index();
    cluster.stop_node(2);
    cluster.run_node(2).unwrap();
    assert_eq!(
        cluster.truncated_state(2, 2).unwrap().get_index(),
        truncated
    );
    assert!(cluster.get_raft_engine(2).get_term(2, truncated).is_none());
    shard_must_not_exist(&cluster.get_engine(2), region_id);
}
