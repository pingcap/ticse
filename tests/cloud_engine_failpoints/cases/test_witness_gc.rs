// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use kvengine::dfs::{self, FileType, new_dfs_from_config, try_parse_all_file_id};
use pd_client::PdClient;
use rfstore::store::{load_engine_meta, load_witness_apply_state, rlog::CustomBuilder};
use test_cloud_server::oss::prepare_dfs;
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

#[test]
fn test_witness_gc_inventory_sees_references_before_raft_persist() {
    struct ResumeIo(Arc<AtomicBool>);

    impl Drop for ResumeIo {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    fn inventory_ids(cluster: &Cluster<NodeCluster>, store: u64) -> HashSet<u64> {
        rfstore::store::file_refs::collect_gc_file_references(
            &cluster.get_engine(store),
            &cluster.get_raft_engine(store),
        )
        .unwrap()
        .files
        .into_iter()
        .flat_map(|(_, ids)| ids)
        .collect()
    }

    fn flush_memtable(cluster: &Cluster<NodeCluster>, region_id: u64) {
        let region = cluster.pd_client.get_region(b"gc-key-0").unwrap();
        let mut request = new_request(region_id, region.get_region_epoch().clone(), vec![], false);
        request.mut_header().set_peer(new_peer(1, 1));
        let mut builder = CustomBuilder::new();
        builder.set_switch_mem_table(1);
        request.set_custom_request(builder.build());
        let response = cluster
            .call_command(request, Duration::from_secs(5))
            .unwrap();
        assert!(!response.get_header().has_error(), "{:?}", response);
    }

    let (_dir, _oss, mut dfs_config) = prepare_dfs("witness-gc-ready-window");
    dfs_config.immutable_gc = true;
    let dfs = new_dfs_from_config(dfs_config.clone());
    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.dfs = dfs_config;
    cluster.set_dfs(dfs.clone());
    let pd = cluster.pd_client.clone();
    pd.disable_default_operator();
    let region_id = cluster.run_conf_change();
    pd.must_add_peer(region_id, new_peer(3, 3));
    pd.must_add_peer(region_id, new_witness_peer(2, 2));

    // Establish a baseline before pausing the next metadata Ready. The new W
    // may still be installing its first snapshot when PD adds it.
    let raft = cluster.get_raft_engine(2);
    let original_sequence = load_engine_meta(&raft, 2, 2).map_or(0, |meta| meta.data_sequence);
    for i in 0..10 {
        cluster.must_put(format!("gc-key-{i:08}").as_bytes(), b"baseline");
    }
    flush_memtable(&cluster, region_id);
    let started = Instant::now();
    while load_engine_meta(&raft, 2, 2).is_none_or(|meta| meta.data_sequence <= original_sequence) {
        assert!(started.elapsed() < Duration::from_secs(15));
        sleep_ms(10);
    }
    let baseline_ids = inventory_ids(&cluster, 2);
    let baseline_sequence = load_engine_meta(&raft, 2, 2).unwrap().data_sequence;

    let runtime = dfs.get_runtime();
    let garbage_id = pd.alloc_id().unwrap();
    runtime
        .block_on(dfs.create(
            garbage_id,
            Bytes::from_static(b"garbage"),
            dfs::Options::default(),
        ))
        .unwrap();

    // The IO worker has copied the new SST by this failpoint, but its Raft
    // batch is still unpersisted. The status inventory must see the earlier
    // in-memory RfEngine::apply and protect that copied object from GC.
    let entered = Arc::new(AtomicBool::new(false));
    let resume = Arc::new(AtomicBool::new(false));
    let callback_raft = raft.clone();
    let callback_entered = entered.clone();
    let callback_resume = resume.clone();
    let _failpoint =
        FailpointGuard::new().cfg_callback("rfstore_before_save_metadata_on_store_2", move || {
            if load_engine_meta(&callback_raft, 2, 2)
                .unwrap()
                .data_sequence
                <= baseline_sequence
            {
                return;
            }
            callback_entered.store(true, Ordering::Release);
            while !callback_resume.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
            }
        });
    let _resume_io = ResumeIo(resume);
    for i in 10..20 {
        cluster.must_put(format!("gc-key-{i:08}").as_bytes(), b"new-data");
    }
    flush_memtable(&cluster, region_id);
    let started = Instant::now();
    while !entered.load(Ordering::Acquire) {
        assert!(started.elapsed() < Duration::from_secs(15));
        sleep_ms(10);
    }

    // Follow GC's list-before-inventory order and exercise its exact-key mark
    // decision on the new SST copies and an unreferenced control object.
    let mut cursor = String::new();
    let mut candidates = Vec::new();
    loop {
        let (objects, _, next) = runtime.block_on(dfs.list(&cursor, None, None)).unwrap();
        candidates.extend(objects);
        match next {
            Some(next) => cursor = next,
            None => break,
        }
    }
    let live_ids = inventory_ids(&cluster, 2);
    let new_ids: HashSet<_> = live_ids.difference(&baseline_ids).copied().collect();
    assert!(!new_ids.is_empty(), "the paused Ready added no DFS files");
    let recovery_keys: Vec<_> = candidates
        .iter()
        .filter_map(|object| {
            let (id, kind) = try_parse_all_file_id(&object.key)?;
            (kind == FileType::Sst && new_ids.contains(&id) && object.key.contains("/recovery/"))
                .then_some(object.key.clone())
        })
        .collect();
    assert!(
        !recovery_keys.is_empty(),
        "the paused Ready created no recovery copy"
    );
    for object in candidates {
        let Some((id, kind)) = try_parse_all_file_id(&object.key) else {
            continue;
        };
        if kind != FileType::Sst || (id != garbage_id && !new_ids.contains(&id)) {
            continue;
        }
        if !live_ids.contains(&id) {
            runtime
                .block_on(dfs.mark_gc_object(&object.key, object.size))
                .unwrap();
        }
    }
    let garbage_key = dfs.file_key(garbage_id, FileType::Sst);
    assert!(runtime.block_on(dfs.is_removed(&garbage_key)).unwrap());
    for key in recovery_keys {
        assert!(!runtime.block_on(dfs.is_removed(&key)).unwrap(), "{}", key);
    }
}
