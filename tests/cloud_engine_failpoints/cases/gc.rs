// Copyright 2026 PingCAP, Inc.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use futures::executor::block_on;
use more_asserts::assert_le;
use pd_client::PdClient;
use test_cloud_server::{
    ServerCluster, ServerClusterBuilder, alloc_node_id_vec, keyspace::CreateKeyspaceOptions,
    must_wait, util::request_major_compaction,
};
use tikv_util::config::ReadableDuration;
use txn_types::{Key, NULL_KEYSPACE_ID};

#[test]
fn test_gc_safe_point_passing_to_compaction() {
    let node_ids = alloc_node_id_vec(3);
    fail::cfg(
        "rfstore_config_from_old_force_short_update_gc_safe_point_interval",
        "return",
    )
    .unwrap();
    let cluster = ServerClusterBuilder::new(node_ids.clone(), |_, conf| {
        conf.raft_store.enable_inner_key_offset = true;
    })
    .build();
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();
    pd_client.disable_default_operator();

    fail::remove("rfstore_config_from_old_force_short_update_gc_safe_point_interval");

    let keyspace_ids = &[
        block_on(cluster.create_keyspace(&Default::default(), Duration::from_secs(10))),
        block_on(cluster.create_keyspace(
            &CreateKeyspaceOptions {
                table_count: 1,
                ..Default::default()
            },
            Duration::from_secs(10),
        )),
        block_on(cluster.create_keyspace(
            &CreateKeyspaceOptions {
                table_count: 2,
                ..Default::default()
            },
            Duration::from_secs(10),
        )),
    ];

    // Simulate some modification to GC states.
    // Note that GC safe point can't be advanced before advancing txn safe point, as
    // there's a constraint that GC safe point never exceeds txn safe point.
    // Pass different GC safe point and txn safe point so that we can determine if
    // they are correctly set.
    for (keyspace_id, txn_safe_point, gc_safe_point) in [
        (NULL_KEYSPACE_ID, 10002u64, 10001u64),
        (keyspace_ids[0], 10004, 10003),
        (keyspace_ids[1], 10006, 10005),
        (keyspace_ids[2], 10008, 10007),
    ] {
        block_on(pd_client.advance_txn_safe_point(keyspace_id, txn_safe_point.into())).unwrap();
        block_on(pd_client.advance_gc_safe_point(keyspace_id, gc_safe_point.into())).unwrap();
    }

    // Check the current GC states
    let cluster_gc_states = block_on(pd_client.get_all_keyspaces_gc_states()).unwrap();
    assert_eq!(cluster_gc_states.keyspace_gc_states.len(), 4);

    for (keyspace_id, txn_safe_point, gc_safe_point) in [
        (NULL_KEYSPACE_ID, 10002u64, 10001u64),
        (keyspace_ids[0], 10004, 10003),
        (keyspace_ids[1], 10006, 10005),
        (keyspace_ids[2], 10008, 10007),
    ] {
        let gc_state = cluster_gc_states
            .keyspace_gc_states
            .get(&keyspace_id)
            .unwrap();
        assert_eq!(gc_state.txn_safe_point, txn_safe_point.into());
        assert_eq!(gc_state.gc_safe_point, gc_safe_point.into());
    }

    // Wait for store tick to update the GC safe poitns.
    std::thread::sleep(
        cluster
            .get_node_config(node_ids[0])
            .raft_store
            .raft_base_tick_interval
            .0
            * 2,
    );

    fail::cfg("trigger_major_compaction_no_skip_on_empty", "return").unwrap();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    request_major_compaction(&runtime, &pd_client, NULL_KEYSPACE_ID);
    for &keyspace_id in keyspace_ids {
        request_major_compaction(&runtime, &pd_client, keyspace_id);
    }

    // TODO: The `major-compact` HTTP API, which is used in
    //   `request_major_compaction`, doesn't handle the null keyspace properly.
    //   Therefore the check on the null keyspace cannot pass as expected. we
    //   may enable this check when the API is fixed, or there's found to be some
    //   other ways to trigger the compaction.
    // let null_ks_region = pd_client.get_region(b"t").unwrap().id;
    // wait_max_used_gc_safe_point(
    //     &cluster,
    //     &node_ids,
    //     null_ks_region,
    //     10001,
    //     Duration::from_secs(5),
    // );
    let ks1_region = pd_client
        .get_region(Key::from_raw(&ApiV2::get_txn_keyspace_prefix(keyspace_ids[0])).as_encoded())
        .unwrap()
        .id;
    wait_max_used_gc_safe_point(
        &cluster,
        &node_ids,
        ks1_region,
        10003,
        Duration::from_secs(5),
    );
    let ks2_region = pd_client
        .get_region(Key::from_raw(&ApiV2::get_txn_keyspace_prefix(keyspace_ids[1])).as_encoded())
        .unwrap()
        .id;
    wait_max_used_gc_safe_point(
        &cluster,
        &node_ids,
        ks2_region,
        10005,
        Duration::from_secs(5),
    );
    let ks3_region = pd_client
        .get_region(Key::from_raw(&ApiV2::get_txn_keyspace_prefix(keyspace_ids[2])).as_encoded())
        .unwrap()
        .id;
    wait_max_used_gc_safe_point(
        &cluster,
        &node_ids,
        ks3_region,
        10007,
        Duration::from_secs(5),
    );

    fail::remove("trigger_major_compaction_no_skip_on_empty");
}

fn wait_max_used_gc_safe_point(
    cluster: &ServerCluster,
    node_ids: &[u16],
    region_id: u64,
    expected_gc_safe_point: u64,
    timeout: Duration,
) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        let satisfied = node_ids.iter().any(|&node_id| {
            let max_used_gc_safe_point = cluster
                .get_kvengine(node_id)
                .get_max_used_gc_safe_point(region_id);
            assert_le!(max_used_gc_safe_point, expected_gc_safe_point.into());
            max_used_gc_safe_point == expected_gc_safe_point.into()
        });
        if satisfied {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!(
        "wait_max_used_gc_safe_point timeout, node_ids: {:?}, region_id: {}",
        node_ids, region_id
    );
}

#[test]
fn test_tombstone_check_tick_triggers_tombstone_l0_compaction() {
    let node_ids = alloc_node_id_vec(1);
    let node_id = node_ids[0];
    // The tick's disk guard reads the host's real disk stats; force it open
    // so the test passes on nearly-full development machines.
    fail::cfg("engine_is_critical_low_space", "return(false)").unwrap();
    let mut cluster = ServerCluster::new(vec![node_id], |_, conf| {
        // Fire the leader-only tombstone tick fast enough for the test. Must
        // stay >= raft_base_tick_interval (50ms in tests).
        conf.raft_store.tombstone_compaction_check_tick_interval = ReadableDuration::millis(100);
    });
    cluster.wait_pd_region_count(1);
    let mut client = cluster.new_client();
    // Put then delete the same keys within one mem-table generation, then
    // flush once: the single L0 holds both versions (~50% WRITE_CF
    // tombstones), and a single L0 table never trips the size-driven L0
    // trigger, so only the tombstone tick can compact it.
    client.put_kv(0..100, tomb_test_key, tomb_test_val);
    client.del_kv(0..100, tomb_test_key);
    let region_id = client.get_region_id(&tomb_test_key(0));
    cluster.flush_memtable(region_id).unwrap();
    assert!(cluster.wait_for_memtable_flushed(region_id, Duration::from_secs(10)));
    let kv = cluster.get_kvengine(node_id);
    must_wait(
        || kv.get_shard_stat(region_id).l0_table_count > 0,
        10,
        || "flushed L0 table not visible".to_string(),
    );

    let l0_tombstone_triggers = || {
        kvengine::metrics::ENGINE_COMPACTION_TRIGGER_COUNTER
            .with_label_values(&["tombstone_l0"])
            .get()
    };
    let triggers_before = l0_tombstone_triggers();

    // Advance the GC safe point past the delete versions so the tombstone
    // gates pass. The default region's keyspace is not registered in the
    // test PD, so inject the gc-states cache directly into the engine.
    let keyspace_id = kv.get_shard(region_id).unwrap().range.keyspace_id;
    let gc_safe_point = client.get_ts().into_inner();
    let now = tikv_util::time::Instant::now();
    let mut gc_states = txn_types::ClusterGcStates::new(HashMap::default(), now);
    gc_states.keyspace_gc_states.insert(
        keyspace_id,
        txn_types::GcState::new(
            keyspace_id,
            true,
            gc_safe_point.into(),
            gc_safe_point.into(),
            vec![],
            now,
        ),
    );
    kv.update_cluster_gc_states_cache(gc_states);

    // The tombstone tick finds the tombstone-dense L0 seed and fires a
    // tombstone-driven L0 compaction; with the safe point past the deletes
    // the rewrite drops both the deleted puts and the tombstones.
    must_wait(
        || l0_tombstone_triggers() > triggers_before,
        10,
        || "tombstone tick did not fire an L0 tombstone compaction".to_string(),
    );
    must_wait(
        || kv.get_shard_stat(region_id).l0_table_count == 0,
        10,
        || {
            format!(
                "tombstone-dense L0 not cleared, l0_table_count={}",
                kv.get_shard_stat(region_id).l0_table_count
            )
        },
    );

    // With a priority parked on the shard, the next tick must yield with a
    // `priority_busy` skip instead of stacking another trigger.
    let busy_skips = || {
        kvengine::metrics::ENGINE_TOMBSTONE_COMPACTION_TRIGGER_SKIP_COUNTER
            .with_label_values(&["priority_busy"])
            .get()
    };
    let busy_before = busy_skips();
    let shard = kv.get_shard(region_id).unwrap();
    assert!(shard.try_set_tombstone_priority(kvengine::TombstoneKind::L0, -1, 1.0));
    must_wait(
        || busy_skips() > busy_before,
        10,
        || "tick did not record a priority_busy skip".to_string(),
    );
    fail::remove("engine_is_critical_low_space");
    cluster.stop();
}

fn tomb_test_key(i: usize) -> Vec<u8> {
    format!("xkey_{:08}", i).into_bytes()
}

fn tomb_test_val(i: usize) -> Vec<u8> {
    format!("val_{:08}", i).into_bytes()
}
