// Copyright 2026 PingCAP, Inc.

use std::{
    sync::{Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

use api_version::ApiV2;
use futures::executor::block_on;
use kvengine::test_engine::new_test_engine;
use more_asserts::assert_le;
use pd_client::PdClient;
use test_cloud_server::{
    ServerCluster, ServerClusterBuilder, alloc_node_id_vec, keyspace::CreateKeyspaceOptions,
    util::request_major_compaction,
};
use txn_types::{
    ClusterGcStates, DEFAULT_KEYSPACE_ID, GcState,
    GcStateChange::{Removed, Upsert},
    Key, NULL_KEYSPACE_ID,
};

use super::FailpointGuard;

fn gc_state(keyspace_id: u32, gc_safe_point: u64) -> GcState {
    GcState::new(
        keyspace_id,
        keyspace_id != NULL_KEYSPACE_ID,
        gc_safe_point.into(),
        gc_safe_point.into(),
        vec![],
        tikv_util::time::Instant::now(),
    )
}

fn pause_gc_watch_after_chunk() -> (mpsc::Receiver<()>, mpsc::SyncSender<()>, FailpointGuard) {
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (resume_tx, resume_rx) = mpsc::sync_channel(1);
    let resume_rx = Mutex::new(Some(resume_rx));
    let guard = FailpointGuard::new().cfg_callback("kvengine_gc_states_after_chunk", move || {
        let Some(resume_rx) = resume_rx.lock().unwrap().take() else {
            return;
        };
        if entered_tx.send(()).is_ok() {
            // Dropping the sender also releases the writer on test failure.
            match resume_rx.recv_timeout(Duration::from_secs(30)) {
                Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {}
                Err(mpsc::RecvTimeoutError::Timeout) => panic!("GC state writer was not resumed"),
            }
        }
    });
    (entered_rx, resume_tx, guard)
}

#[test]
fn test_gc_watch_chunked_reset_keeps_intermediate_reads_safe() {
    let (engine, _apply_tx) = new_test_engine();

    // A complete snapshot permits default to use null's safe point.
    engine.update_cluster_gc_states_cache(ClusterGcStates::new(
        vec![
            (NULL_KEYSPACE_ID, gc_state(NULL_KEYSPACE_ID, 90)),
            (1000, gc_state(1000, 30)),
        ]
        .into_iter()
        .collect(),
        tikv_util::time::Instant::now(),
    ));
    let generation = engine.new_gc_states_generation();
    assert_eq!(
        engine.get_gc_safe_point(DEFAULT_KEYSPACE_ID).into_inner(),
        90
    );

    // Null arrives in the first chunk; default's independent boundary and
    // ordered changes to earlier scopes arrive in the second chunk.
    let mut changes = vec![Upsert(gc_state(NULL_KEYSPACE_ID, 100))];
    changes.extend((1..=255).map(|id| Upsert(gc_state(id, 20))));
    changes.extend([
        Upsert(gc_state(DEFAULT_KEYSPACE_ID, 10)),
        Upsert(gc_state(256, 30)),
        Removed(1),
        Upsert(gc_state(2, 40)),
    ]);
    let (entered_rx, resume_tx, _guard) = pause_gc_watch_after_chunk();
    let writer_engine = engine.engine.clone();
    let writer =
        thread::spawn(move || writer_engine.apply_gc_states_changes(generation, true, changes));
    entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("GC state writer did not release its first chunk");

    // Readers can acquire the lock while the batch is incomplete. Missing
    // scopes, including default, must not inherit null or the previous view.
    assert_eq!(engine.gc_states_cache_len(), 256);
    for (id, expected) in [
        (NULL_KEYSPACE_ID, 100),
        (DEFAULT_KEYSPACE_ID, 0),
        (1, 20),
        (2, 20),
        (255, 20),
        (256, 0),
        (1000, 0),
    ] {
        assert_eq!(engine.get_gc_safe_point(id).into_inner(), expected, "{id}");
    }

    // Finishing the same call preserves the first chunk and applies the tail
    // in order without resetting the cache again.
    resume_tx.send(()).unwrap();
    assert!(writer.join().unwrap());
    assert_eq!(engine.gc_states_cache_len(), 257);
    for (id, expected) in [
        (NULL_KEYSPACE_ID, 100),
        (DEFAULT_KEYSPACE_ID, 10),
        (1, 0),
        (2, 40),
        (3, 20),
        (255, 20),
        (256, 30),
        (1000, 0),
    ] {
        assert_eq!(engine.get_gc_safe_point(id).into_inner(), expected, "{id}");
    }
}

#[test]
fn test_gc_watch_chunked_updates_reject_stale_remainder() {
    let (engine, _apply_tx) = new_test_engine();
    for reset in [false, true] {
        // Fence both a live incremental batch and a subscription's initial
        // batch after their first chunk has already become readable.
        let generation = engine.new_gc_states_generation();
        let mut changes: Vec<_> = (1..=256).map(|id| Upsert(gc_state(id, 40))).collect();
        changes.extend([
            Upsert(gc_state(1, 50)),
            Removed(2),
            Upsert(gc_state(257, 50)),
        ]);
        let (entered_rx, resume_tx, _guard) = pause_gc_watch_after_chunk();
        let writer_engine = engine.engine.clone();
        let writer = thread::spawn(move || {
            writer_engine.apply_gc_states_changes(generation, reset, changes)
        });
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("GC state writer did not release its first chunk");
        assert_eq!(engine.get_gc_safe_point(256).into_inner(), 40);

        // Reserving a generation retains the published prefix. A new owner
        // then replaces it with a complete snapshot and its read policy.
        let next = engine.new_gc_states_generation();
        assert_eq!(engine.get_gc_safe_point(1).into_inner(), 40);
        assert!(
            engine.replace_gc_states_cache(
                next,
                ClusterGcStates::new(
                    vec![
                        (NULL_KEYSPACE_ID, gc_state(NULL_KEYSPACE_ID, 100)),
                        (1, gc_state(1, 100)),
                        (2, gc_state(2, 200)),
                    ]
                    .into_iter()
                    .collect(),
                    tikv_util::time::Instant::now(),
                ),
            )
        );

        // The stale tail must neither overwrite, delete, nor insert a scope,
        // and must not switch the new snapshot's default fallback to Watch.
        resume_tx.send(()).unwrap();
        assert!(!writer.join().unwrap());
        assert_eq!(engine.gc_states_cache_len(), 3);
        for (id, expected) in [
            (NULL_KEYSPACE_ID, 100),
            (DEFAULT_KEYSPACE_ID, 100),
            (1, 100),
            (2, 200),
            (256, 0),
            (257, 0),
        ] {
            assert_eq!(engine.get_gc_safe_point(id).into_inner(), expected, "{id}");
        }
    }
}

#[test]
fn test_gc_safe_point_passing_to_compaction() {
    gc_safe_point_passing_to_compaction(false);
}

#[test]
fn test_gc_watch_safe_point_passing_to_compaction() {
    gc_safe_point_passing_to_compaction(true);
}

fn gc_safe_point_passing_to_compaction(watch: bool) {
    let node_ids = alloc_node_id_vec(3);
    fail::cfg(
        "rfstore_config_from_old_force_short_update_gc_safe_point_interval",
        "return",
    )
    .unwrap();
    let cluster = ServerClusterBuilder::new(node_ids.clone(), |_, conf| {
        conf.raft_store.enable_inner_key_offset = true;
        conf.raft_store.enable_watch_gc_states = watch;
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

    // Wait for the background source to publish the effective boundaries.
    let deadline = Instant::now() + Duration::from_secs(10);
    for &node in &node_ids {
        for (&keyspace_id, expected) in keyspace_ids.iter().zip([10003u64, 10005, 10007]) {
            while cluster
                .get_kvengine(node)
                .get_gc_safe_point(keyspace_id)
                .into_inner()
                != expected
            {
                assert!(Instant::now() < deadline, "GC state did not reach engine");
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    // Advance again after observing the first boundaries, so Watch must deliver
    // live events even when its initial scan raced with the earlier advances.
    for (&keyspace_id, point) in keyspace_ids.iter().zip([10013u64, 10015, 10017]) {
        block_on(pd_client.advance_txn_safe_point(keyspace_id, (point + 1).into())).unwrap();
        block_on(pd_client.advance_gc_safe_point(keyspace_id, point.into())).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        for &node in &node_ids {
            while cluster
                .get_kvengine(node)
                .get_gc_safe_point(keyspace_id)
                .into_inner()
                != point
            {
                assert!(
                    Instant::now() < deadline,
                    "live GC update did not reach engine"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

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
        10013,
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
        10015,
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
        10017,
        Duration::from_secs(5),
    );

    // Advance after the first compaction completes, then compact the same region
    // again to verify it uses the new boundary delivered by the background source.
    let keyspace_id = keyspace_ids[0];
    block_on(pd_client.advance_txn_safe_point(keyspace_id, 10024.into())).unwrap();
    block_on(pd_client.advance_gc_safe_point(keyspace_id, 10023.into())).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    for &node in &node_ids {
        while cluster
            .get_kvengine(node)
            .get_gc_safe_point(keyspace_id)
            .into_inner()
            != 10023
        {
            assert!(
                Instant::now() < deadline,
                "GC update after the first compaction did not reach engine"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    request_major_compaction(&runtime, &pd_client, keyspace_id);
    wait_max_used_gc_safe_point(
        &cluster,
        &node_ids,
        ks1_region,
        10023,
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
            let engine = cluster.get_kvengine(node_id);
            let max_used_gc_safe_point = engine.get_max_used_gc_safe_point(region_id);
            assert_le!(max_used_gc_safe_point, expected_gc_safe_point.into());
            // The boundary is recorded before compaction runs. Wait for its
            // result to apply before allowing another manual compaction request.
            max_used_gc_safe_point == expected_gc_safe_point.into()
                && engine.get_shard(region_id).is_some_and(|shard| {
                    !shard.has_pending_manual_major_compaction() && !shard.is_compacting()
                })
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
