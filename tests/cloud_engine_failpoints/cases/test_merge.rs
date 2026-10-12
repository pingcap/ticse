// Copyright 2023 PingCAP, Inc.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

use futures::executor::block_on;
use kvproto::raft_serverpb::PeerState;
use pd_client::PdClient;
use rfstore::store::load_last_peer_state;
use test_cloud_server::{ServerCluster, client::ClusterClient, try_wait};
use tikv_util::{info, store::find_peer, time::Instant};
use txn_types::TimeStamp;

use crate::cases::{alloc_node_id_vec, i_to_key, i_to_val};

// Test for the scenario that prepare merge & rollback merge have write conflict
// on pending merge state.
// See https://github.com/tidbcloud/cloud-storage-engine/issues/664
#[test]
fn test_merge_pending_state_conflict() {
    const TEST_DURATION: Duration = Duration::from_secs(3);
    const APPLY_DELAY: &str = "sleep(100)";

    let schedule_merge_error_fp = "on_schedule_merge_error";
    let on_follower_exec_rollback_merge_fp = "on_follower_exec_rollback_merge";

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, _| {});
    cluster.wait_region_replicated(&[], 3);
    cluster.get_pd_client().disable_default_operator();

    let mut client = cluster.new_client();
    let prev_keyspace = i_to_key(0);
    client.split(&prev_keyspace);

    let split_key = i_to_key(5);
    client.split(&split_key);
    cluster.wait_pd_region_count(3);

    client.put_kv(0..10, i_to_key, i_to_val);

    // `schedule_merge` returns error to make merges rollback.
    fail::cfg(schedule_merge_error_fp, "return").unwrap();

    let merge_thread = spawn_merge(
        cluster.new_client(),
        i_to_key(0),
        i_to_key(10),
        TEST_DURATION,
    );

    // Delay the apply of rollback merge.
    // The delay is applied to followers only, as this issue would not happen on
    // leader (when there is a pending merge, leader will reject other merge
    // proposals).
    fail::cfg(on_follower_exec_rollback_merge_fp, APPLY_DELAY).unwrap();

    merge_thread.join().unwrap();

    fail::remove(schedule_merge_error_fp);
    fail::remove(on_follower_exec_rollback_merge_fp);

    // `try_merge` may be rollback by target region changed.
    for _ in 0..10 {
        client.try_merge(&i_to_key(0), &i_to_key(10));
        if cluster.get_pd_client_ext().get_regions_number() == 2 {
            break;
        }
        std::thread::sleep(Duration::from_secs(1));
    }

    client.verify_data_with_ref_store();
    cluster.stop();
}

fn spawn_merge(
    mut client: ClusterClient,
    mut source_key: Vec<u8>,
    mut target_key: Vec<u8>,
    duration: Duration,
) -> JoinHandle<()> {
    let merge_counter = AtomicUsize::new(0);
    std::thread::spawn(move || {
        let start_time = Instant::now();
        while start_time.saturating_elapsed() < duration {
            let req_sent = client.try_merge(&source_key, &target_key);
            assert!(req_sent);
            merge_counter.fetch_add(1, Ordering::SeqCst);

            // Swap keys to propose more merges, and make issue reproduction more easily.
            std::mem::swap(&mut source_key, &mut target_key);
        }
        info!(
            "merge thread exit, merge counter {}",
            merge_counter.load(Ordering::Relaxed)
        );
    })
}

#[test]
fn test_async_io_apply_before_leader_persist_merge() {
    let nodes = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(nodes.clone(), |_, _| {});
    cluster.wait_region_replicated(&[], nodes.len());
    cluster.get_pd_client().disable_default_operator();

    let node_store_ids: Vec<(u16, u64)> = nodes
        .iter()
        .map(|&node_id| (node_id, cluster.get_store_id(node_id)))
        .collect();
    let mut client = cluster.new_client();

    let prev_keyspace = i_to_key(0);
    client.split(&prev_keyspace);
    let split_key = i_to_key(5);
    client.split(&split_key);
    cluster.wait_pd_region_count(3);
    client.put_kv(0..10, i_to_key, i_to_val);

    let source_region = client.get_region_by_key(&i_to_key(0));
    let target_region = client.get_region_by_key(&i_to_key(10));
    assert_ne!(source_region.id, target_region.id);
    let source_peers = source_region
        .peers
        .iter()
        .map(|peer| (peer.get_store_id(), peer.get_id()))
        .collect::<Vec<_>>();

    fail::cfg("on_schedule_merge_error", "return").unwrap();
    for _ in 0..5 {
        client.try_merge(&i_to_key(0), &i_to_key(10));
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(cluster.get_pd_client_ext().get_regions_number(), 3);

    let source_leader_store_id = source_region.get_leader().get_store_id();
    let restart_node_id = node_store_ids
        .iter()
        .find_map(|&(node_id, store_id)| (store_id != source_leader_store_id).then_some(node_id))
        .unwrap();
    cluster.stop_node(restart_node_id);
    std::thread::sleep(Duration::from_millis(100));
    cluster.start_node(restart_node_id, |_, _| {});
    cluster.wait_region_replicated(&i_to_key(0), nodes.len());

    fail::remove("on_schedule_merge_error");

    assert!(client.try_merge_and_wait(&i_to_key(0), &i_to_key(10), 10));
    cluster.wait_pd_region_count(2);
    client.verify_data_with_ref_store();

    for (store_id, peer_id) in source_peers {
        let node_id = node_store_ids
            .iter()
            .find_map(|&(node_id, id)| (id == store_id).then_some(node_id))
            .unwrap();
        let state = load_last_peer_state(&cluster.get_rfengine(node_id), peer_id).unwrap();
        assert_eq!(state.get_state(), PeerState::Tombstone, "{:?}", state);
    }

    cluster.stop();
}

/// Async-commit and 1PC on the merged region must wait for the max ts re-sync
/// started by commit merge. A become-leader sync that started before the merge
/// must not mark the merged region synced when it finishes late.
#[test]
fn test_one_pc_after_merge_waits_for_max_ts_resync() {
    test_util::init_log_for_test();
    let pause_before_get_tso_fp = "pause_update_max_ts_before_get_tso";
    let pause_after_get_tso_fp = "pause_update_max_ts_after_get_tso";
    let sync_finished_fp = "update_max_ts_finished";

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        // A long election timeout keeps the leaders stable during the merge.
        cfg.raft_store.raft_election_timeout_ticks = 50;
    });
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();
    pd_client.disable_default_operator();
    let mut client = cluster.new_client();
    client.split(&i_to_key(0));
    client.split(&i_to_key(5));
    cluster.wait_pd_region_count(3);

    let key = i_to_key(1);
    let first_id = client.get_region_id(&[]);
    let source_id = client.get_region_id(&key);
    let target_id = client.get_region_id(&i_to_key(10));
    let source = block_on(pd_client.get_region_by_id(source_id))
        .unwrap()
        .unwrap();
    let target = block_on(pd_client.get_region_by_id(target_id))
        .unwrap()
        .unwrap();

    // Choose a new store for the target leader, so that moving the leader there
    // starts a become-leader sync, and put the source leader on another store.
    let old_target_store = cluster.leader_of_region(target_id).unwrap().get_store_id();
    let stores = cluster.get_stores();
    let target_store = *stores.iter().find(|&&s| s != old_target_store).unwrap();
    let source_store = *stores.iter().find(|&&s| s != target_store).unwrap();
    cluster.transfer_leader(source_id, find_peer(&source, source_store).unwrap().clone());
    // Wait for all running max ts syncs, so the syncs below are the only ones.
    for region_id in [first_id, source_id, target_id] {
        assert!(
            cluster.wait_max_ts_synced(region_id, Duration::from_secs(5)),
            "max ts sync of region {} not finished",
            region_id
        );
    }

    // Move the target leader, and hold its become-leader sync after it gets a
    // TSO.
    fail::cfg(pause_after_get_tso_fp, "return").unwrap();
    cluster.transfer_leader(target_id, find_peer(&target, target_store).unwrap().clone());
    let txn_ext = cluster.get_txn_ext(target_id).unwrap();
    assert!(!txn_ext.is_max_ts_synced());

    let start_ts = client.get_ts();
    let read_ts = client.get_ts();
    // Read the key on the source leader.
    let (value, ctx) = client
        .get_key_version_from_leader(&key, read_ts.into_inner())
        .unwrap();
    assert_eq!(
        ctx.get_peer().get_store_id(),
        source_store,
        "leader changed"
    );
    assert_eq!(value, None);

    // Hold the syncs started by commit merge before they get a TSO.
    fail::cfg(pause_before_get_tso_fp, "return").unwrap();
    client.merge(&key, &i_to_key(10));
    pd_client.check_merged_timeout(source_id, Duration::from_secs(30));

    // Let the become-leader sync finish. It is the only sync that can finish
    // now. It started before the merge, so it must not mark the merged region
    // synced, and 1PC must be rejected.
    let finished_syncs = Arc::new(AtomicUsize::new(0));
    let finished_syncs_clone = finished_syncs.clone();
    fail::cfg_callback(sync_finished_fp, move || {
        finished_syncs_clone.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
    fail::remove(pause_after_get_tso_fp);
    assert!(
        try_wait(|| finished_syncs.load(Ordering::SeqCst) >= 1, 5),
        "become-leader max ts sync not finished"
    );
    assert_eq!(
        finished_syncs.load(Ordering::SeqCst),
        1,
        "unexpected max ts sync, a leader may have changed"
    );
    assert!(!txn_ext.is_max_ts_synced());
    let (resp, ctx) = client
        .kv_one_pc_prewrite(&key, b"v", start_ts, start_ts.next())
        .unwrap();
    assert_eq!(
        ctx.get_peer().get_store_id(),
        target_store,
        "leader changed"
    );
    assert!(
        resp.get_region_error().has_max_timestamp_not_synced(),
        "resp {:?}",
        resp
    );

    // Let the commit merge syncs finish. 1PC now commits above `read_ts`.
    fail::remove(pause_before_get_tso_fp);
    assert!(
        cluster.wait_max_ts_synced(target_id, Duration::from_secs(5)),
        "commit merge max ts sync not finished"
    );
    fail::remove(sync_finished_fp);
    let (resp, ctx) = client
        .kv_one_pc_prewrite(&key, b"v", start_ts, start_ts.next())
        .unwrap();
    assert_eq!(
        ctx.get_peer().get_store_id(),
        target_store,
        "leader changed"
    );
    assert!(
        !resp.has_region_error() && resp.get_errors().is_empty(),
        "resp {:?}",
        resp
    );
    let commit_ts = TimeStamp::from(resp.get_one_pc_commit_ts());
    let (value, _) = client
        .get_key_version_from_leader(&key, read_ts.into_inner())
        .unwrap();
    assert!(
        commit_ts > read_ts && value.is_none(),
        "1PC commit ts {} is not greater than read ts {}, read at {} after merge returns {:?}",
        commit_ts,
        read_ts,
        read_ts,
        value
    );
    cluster.stop();
}
