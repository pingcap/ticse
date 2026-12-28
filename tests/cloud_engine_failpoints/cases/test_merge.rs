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

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use futures::executor::block_on;
use kvproto::{
    kvrpcpb,
    raft_serverpb::{PeerState, RaftMessage},
};
use pd_client::PdClient;
use raft::eraftpb::MessageType;
use rfstore::store::load_last_peer_state;
use test_cloud_server::{
    ServerCluster,
    client::{ClusterClient, RequestOptions},
    try_wait,
};
use test_rfstore::{Filter, configure_for_merge, must_get_equal, new_node_cluster};
use tikv_util::{info, store::find_peer, time::Instant};
use txn_types::{Key, TimeStamp};

use crate::cases::{alloc_node_id_vec, i_to_key, i_to_val};

#[test]
fn test_merge_flush_commit_without_heartbeat() {
    // Preserve heartbeat liveness but prevent the target leader's local source
    // peer from learning the commit index through a periodic heartbeat.
    struct HideHeartbeatCommit(u64);
    impl Filter for HideHeartbeatCommit {
        fn before(&self, msgs: &mut Vec<RaftMessage>) -> rfstore::Result<()> {
            for msg in msgs {
                if msg.region_id == self.0
                    && msg.get_message().msg_type == MessageType::MsgHeartbeat
                {
                    msg.mut_message().commit = 0;
                }
            }
            Ok(())
        }
    }

    let mut cluster = new_node_cluster(0, 3);
    configure_for_merge(&mut cluster);
    cluster.pd_client.disable_default_operator();
    cluster.run();
    cluster.must_put(b"k1", b"before");
    let region = cluster.get_region(b"k1");
    cluster.must_split(&region, Key::from_raw(b"k2").as_encoded());
    let source = cluster.get_region(b"k1");
    let target = cluster.get_region(b"k3");
    cluster.must_transfer_leader(source.id, find_peer(&source, 1).unwrap().clone());
    cluster.must_transfer_leader(target.id, find_peer(&target, 2).unwrap().clone());
    cluster.must_put(b"k1", b"merged");

    cluster.add_recv_filter_on_node(2, Box::new(HideHeartbeatCommit(source.id)));
    cluster.must_try_merge(source.id, target.id);
    cluster
        .pd_client
        .check_merged_timeout(source.id, Duration::from_secs(5));
    for store_id in 1..=3 {
        must_get_equal(&cluster.get_engine(store_id), target.id, b"k1", b"merged");
    }
}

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
#[rstest::rstest]
#[case::one_pc(CommitMode::OnePc)]
#[case::async_commit(CommitMode::AsyncCommit)]
fn test_prewrite_after_merge_waits_for_max_ts_resync(#[case] mode: CommitMode) {
    test_util::init_log_for_test();
    let pause_before_get_tso_fp = "pause_update_max_ts_before_get_tso";
    let pause_after_get_tso_fp = "pause_update_max_ts_after_get_tso";
    let sync_paused_fp = "update_max_ts_paused";
    let sync_finished_fp = "update_max_ts_finished";

    let mut cluster = ServerCluster::new(alloc_node_id_vec(3), |_, cfg| {
        // A long election timeout keeps the leaders stable during the merge.
        cfg.raft_store.raft_election_timeout_ticks = 50;
    });
    cluster.wait_region_replicated(&[], 3);
    let pd_client = cluster.get_pd_client();
    pd_client.disable_default_operator();
    let mut client = cluster.new_client();
    // `split` gives up after 1s, which can be too short for a new region to be
    // ready for the next split.
    client.try_split(&i_to_key(0), 10).unwrap();
    client.try_split(&i_to_key(5), 10).unwrap();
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
            wait_max_ts_synced(&cluster, region_id),
            "max ts sync of region {} not finished",
            region_id
        );
    }

    // Move the target leader, and hold its become-leader sync after it gets a
    // TSO. Wait until the sync arrives there, so its TSO is older than the
    // timestamps below.
    let paused_syncs = count_failpoint(sync_paused_fp);
    fail::cfg(pause_after_get_tso_fp, "return").unwrap();
    cluster.transfer_leader(target_id, find_peer(&target, target_store).unwrap().clone());
    assert!(
        try_wait(|| paused_syncs.load(Ordering::SeqCst) >= 1, 5),
        "become-leader max ts sync not paused"
    );
    assert_eq!(
        paused_syncs.load(Ordering::SeqCst),
        1,
        "unexpected max ts sync, a leader may have changed"
    );
    fail::remove(sync_paused_fp);
    let txn_ext = cluster.get_txn_ext(target_id).unwrap();
    assert!(!txn_ext.is_max_ts_synced());

    let start_ts = client.get_ts();
    let read_ts = client.get_ts();
    // Read the key on the source leader.
    let (value, ctx) = client
        .get_key_version_opt(
            &key,
            read_ts.into_inner(),
            Instant::now(),
            &RequestOptions::default(),
        )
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
    // synced, and the prewrite must be rejected.
    let finished_syncs = count_failpoint(sync_finished_fp);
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
    let (resp, store_id) = prewrite_on_leader(&mut client, target_id, &key, start_ts, mode);
    assert_eq!(store_id, target_store, "leader changed");
    assert!(
        resp.get_region_error().has_max_timestamp_not_synced(),
        "resp {:?}",
        resp
    );

    // Let the commit merge syncs finish. The prewrite now gets a commit ts
    // above `read_ts`.
    fail::remove(pause_before_get_tso_fp);
    assert!(
        wait_max_ts_synced(&cluster, target_id),
        "commit merge max ts sync not finished"
    );
    fail::remove(sync_finished_fp);
    let (resp, store_id) = prewrite_on_leader(&mut client, target_id, &key, start_ts, mode);
    assert_eq!(store_id, target_store, "leader changed");
    assert!(
        !resp.has_region_error() && resp.get_errors().is_empty(),
        "resp {:?}",
        resp
    );
    let commit_ts = TimeStamp::from(match mode {
        CommitMode::OnePc => resp.get_one_pc_commit_ts(),
        CommitMode::AsyncCommit => resp.get_min_commit_ts(),
    });
    assert!(
        commit_ts > read_ts,
        "{:?} commit ts {} is not greater than read ts {}",
        mode,
        commit_ts,
        read_ts
    );
    cluster.stop();
}

#[derive(Clone, Copy, Debug)]
enum CommitMode {
    OnePc,
    AsyncCommit,
}

/// Counts the evaluations of the failpoint `name` from now on.
fn count_failpoint(name: &str) -> Arc<AtomicUsize> {
    let count = Arc::new(AtomicUsize::new(0));
    let count_clone = count.clone();
    fail::cfg_callback(name, move || {
        count_clone.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
    count
}

fn wait_max_ts_synced(cluster: &ServerCluster, region_id: u64) -> bool {
    try_wait(
        || {
            cluster
                .get_txn_ext(region_id)
                .is_some_and(|txn_ext| txn_ext.is_max_ts_synced())
        },
        5,
    )
}

/// Prewrites `key` on the region leader known by PD, retrying region errors
/// other than `MaxTimestampNotSynced`. Returns the response and the store that
/// handled it.
fn prewrite_on_leader(
    client: &mut ClusterClient,
    region_id: u64,
    key: &[u8],
    start_ts: TimeStamp,
    mode: CommitMode,
) -> (kvrpcpb::PrewriteResponse, u64) {
    for _ in 0..50 {
        // Refresh the region cache, so the context carries the leader from PD.
        client.clear_region_cache();
        let ctx = client.new_rpc_ctx(region_id, key).unwrap();
        let store_id = ctx.get_peer().get_store_id();
        let mut mutation = kvrpcpb::Mutation::default();
        mutation.set_op(kvrpcpb::Op::Put);
        mutation.set_key(key.to_vec());
        mutation.set_value(b"v".to_vec());
        let mut req = kvrpcpb::PrewriteRequest::default();
        req.set_context(ctx);
        req.set_mutations(vec![mutation].into());
        req.set_primary_lock(key.to_vec());
        req.set_start_version(start_ts.into_inner());
        req.set_lock_ttl(3000);
        req.set_txn_size(1);
        req.set_min_commit_ts(start_ts.into_inner() + 1);
        match mode {
            CommitMode::OnePc => req.set_try_one_pc(true),
            // A single-key async-commit transaction has no secondaries.
            CommitMode::AsyncCommit => req.set_use_async_commit(true),
        }
        let resp = client.get_kv_client(store_id).kv_prewrite(&req).unwrap();
        if resp.has_region_error() && !resp.get_region_error().has_max_timestamp_not_synced() {
            thread::sleep(Duration::from_millis(100));
            continue;
        }
        return (resp, store_id);
    }
    panic!("failed to prewrite key {:?} in region {}", key, region_id);
}
