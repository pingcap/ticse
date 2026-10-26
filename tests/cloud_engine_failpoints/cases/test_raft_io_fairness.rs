// Copyright 2026 PingCAP, Inc.

use std::{
    fs,
    path::Path,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use api_version::ApiV2;
use kvproto::{
    metapb,
    raft_cmdpb::{AdminCmdType, AdminRequest, BatchSplitRequest, SplitRequest},
    raft_serverpb::{PeerState, RaftMessage},
};
use pd_client::PdClient;
use raft::eraftpb::{MessageType, Snapshot};
use rfstore::{
    RaftRouter, RaftStoreRouter,
    store::{
        StoreMsg, encode_snap_data, load_last_peer_state, load_last_raft_state,
        load_raft_engine_meta,
    },
};
use security::SecurityManager;
use tempfile::TempDir;
use test_rfstore::{
    Cluster, NodeCluster, Simulator, create_test_engine, must_get_equal, new_node_cluster,
};
use tikv_util::{
    HandyRwLock,
    config::{ReadableDuration, ReadableSize},
};
use txn_types::Key;

use super::FailpointGuard;

const STORE_ID: u64 = 1;
const CHILD_ID: u64 = 4200;
const CHILD_PEER_ID: u64 = 4201;
const PARENT_ID: u64 = 4400;
const PARENT_PEER_ID: u64 = 4401;
const TIMEOUT: Duration = Duration::from_secs(20);

#[derive(Default)]
struct Pause {
    released: Mutex<bool>,
    changed: Condvar,
}

impl Pause {
    fn wait(&self) {
        let released = self.released.lock().unwrap();
        drop(self.changed.wait_while(released, |done| !*done).unwrap());
    }

    fn release(&self) {
        *self.released.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.changed.notify_all();
    }
}

// Release callback pauses before Cluster's destructor joins its workers,
// including when an assertion fails. Removing a callback failpoint alone does
// not wake a callback which has already entered its body.
struct Pauses {
    flush: Arc<Pause>,
    io: Arc<Pause>,
}

impl Drop for Pauses {
    fn drop(&mut self) {
        self.flush.release();
        self.io.release();
    }
}

fn wait_until(mut condition: impl FnMut() -> bool, description: &str) {
    let start = Instant::now();
    while !condition() {
        assert!(
            start.elapsed() < TIMEOUT,
            "timed out waiting for {}",
            description
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn keyspace_region(cluster: &Cluster<NodeCluster>, keyspace_id: u32) -> metapb::Region {
    let boundary = Key::from_raw(&ApiV2::get_txn_keyspace_prefix(keyspace_id));
    // TestPdClient compares these keys directly with encoded Region bounds. A
    // bare four-byte prefix sorts before its encoded boundary and finds the
    // preceding Region instead of the Region starting at this keyspace.
    cluster.get_region(boundary.as_encoded())
}

fn split_at(
    cluster: &mut Cluster<NodeCluster>,
    region: &metapb::Region,
    keyspace_id: u32,
    new_region_id: u64,
    new_peer_id: u64,
) {
    let mut split = SplitRequest::default();
    split.set_split_key(Key::from_raw(&ApiV2::get_txn_keyspace_prefix(keyspace_id)).into_encoded());
    split.set_new_region_id(new_region_id);
    split.set_new_peer_ids(vec![new_peer_id]);
    split.set_right_derive(true);
    let mut batch = BatchSplitRequest::default();
    batch.mut_requests().push(split);
    let mut admin = AdminRequest::default();
    admin.set_cmd_type(AdminCmdType::BatchSplit);
    admin.set_splits(batch);
    let request = test_raftstore::new_admin_request(region.id, region.get_region_epoch(), admin);
    wait_until(
        || cluster.leader_of_region(region.id).is_some(),
        "split region leader",
    );
    let response = cluster.call_command_on_leader(request, TIMEOUT).unwrap();
    assert!(
        !response.get_header().has_error(),
        "split Region {} at KS{} failed: {:?}",
        region.id,
        keyspace_id,
        response
    );
    wait_until(
        || {
            cluster
                .get_engine(STORE_ID)
                .get_shard(new_region_id)
                .is_some()
                && futures::executor::block_on(cluster.pd_client.get_region_by_id(new_region_id))
                    .unwrap()
                    .is_some()
        },
        "split child to be materialized",
    );
}

fn destroy_peer(router: &RaftRouter, region_id: u64) {
    let (sender, receiver) = mpsc::channel();
    // This test-only trigger enters the actual lifecycle handler after the
    // conf-change/GC decision. Persistence and dependency handling remain real.
    router.send_store_msg(StoreMsg::DestroyPeerForTest {
        region_id,
        callback: Box::new(move || sender.send(()).unwrap()),
    });
    receiver.recv_timeout(TIMEOUT).unwrap();
}

fn copy_directory(source: &Path, target: &Path) {
    fs::create_dir_all(target).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let target = target.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_directory(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[derive(Clone, Copy)]
enum ChildTransition {
    Destroy,
    Snapshot,
}

fn replace_child_snapshot(cluster: &mut Cluster<NodeCluster>, child: &metapb::Region) {
    let raft = cluster.get_raft_engine(STORE_ID);
    let mut change_set = load_raft_engine_meta(&raft, CHILD_PEER_ID).unwrap();
    let state = load_last_raft_state(&raft, CHILD_PEER_ID).unwrap();
    let index = state.get_last_index() + 10;
    let term = state.get_term() + 1;
    change_set.clear_parent();
    change_set.set_sequence(index);
    change_set.mut_snapshot().set_data_sequence(index);
    kvengine::set_shard_property(
        kvengine::TERM_KEY,
        change_set.mut_snapshot().mut_properties(),
        term.to_le_bytes().to_vec(),
    );

    // The child contains no live rows. Construct a complete, empty snapshot and
    // deliver it through Raft so PeerStorage::restore_snapshot does the actual
    // replacement; this does not call the storage transition directly.
    let mut snapshot = Snapshot::default();
    snapshot.set_data(encode_snap_data(child, &change_set));
    let metadata = snapshot.mut_metadata();
    metadata.set_index(index);
    metadata.set_term(term);
    metadata.mut_conf_state().set_voters(vec![CHILD_PEER_ID]);
    let mut message = RaftMessage::default();
    message.set_region_id(CHILD_ID);
    message.set_region_epoch(child.get_region_epoch().clone());
    message.set_from_peer(tikv_util::store::new_peer(2, 9001));
    message.set_to_peer(child.get_peers()[0].clone());
    let raft_message = message.mut_message();
    raft_message.set_msg_type(MessageType::MsgSnapshot);
    raft_message.set_from(9001);
    raft_message.set_to(CHILD_PEER_ID);
    raft_message.set_term(term);
    raft_message.set_snapshot(snapshot);
    cluster.send_raft_msg(message).unwrap();
}

fn check_dependency_release_crash_image(
    transition: ChildTransition,
    retain_parent_self: bool,
    fairness_enabled: bool,
) {
    let mut cluster = new_node_cluster(1, 1);
    cluster.cfg.raft_store.io_worker_keyspace_fairness = fairness_enabled;
    cluster.cfg.raft_store.max_apply_unpersisted_log_limit = 0;
    cluster.cfg.raft_store.raft_worker_max_batch_size = ReadableSize(1);
    cluster.cfg.raft_store.io_worker_min_write_duration = ReadableDuration::millis(0);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
    cluster.cfg.raft_store.disk_hang_timeout = Some(ReadableDuration::secs(0));
    cluster.cfg.rocksdb.writecf.write_buffer_size = ReadableSize::mb(16);
    cluster.cfg.rfengine.target_file_size = ReadableSize::mb(16);
    cluster.cfg.rfengine.disable_compaction = true;
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.pd_client.disable_default_operator();
    cluster.run();
    let pauses = Pauses {
        flush: Arc::default(),
        io: Arc::default(),
    };

    // Materialize [KS42, KS46), then retain its ID on the right of the KS44
    // split. The unflushed KS42 child must recover the parent's older version.
    let region = cluster.get_region(b"");
    split_at(&mut cluster, &region, 42, 4000, 4001);
    let region = keyspace_region(&cluster, 42);
    wait_until(
        || {
            cluster
                .get_engine(STORE_ID)
                .get_shard(region.id)
                .unwrap()
                .get_initial_flushed()
        },
        "initial parent flush",
    );
    split_at(&mut cluster, &region, 46, PARENT_ID, PARENT_PEER_ID);
    wait_until(
        || {
            cluster
                .get_engine(STORE_ID)
                .get_shard(PARENT_ID)
                .unwrap()
                .get_initial_flushed()
        },
        "middle parent flush",
    );

    let flush_pause = pauses.flush.clone();
    let flush_guard = FailpointGuard::new().cfg_callback("kvengine_flush_initial", move || {
        let region_id = tikv_util::get_current_region();
        if region_id == CHILD_ID || (retain_parent_self && region_id == PARENT_ID) {
            tokio::task::block_in_place(|| flush_pause.wait());
        }
    });
    let parent = keyspace_region(&cluster, 42);
    split_at(&mut cluster, &parent, 44, CHILD_ID, CHILD_PEER_ID);
    let child = keyspace_region(&cluster, 42);
    let parent = keyspace_region(&cluster, 44);
    assert_eq!(child.id, CHILD_ID);
    assert_eq!(parent.id, PARENT_ID);
    if !retain_parent_self {
        wait_until(
            || {
                cluster
                    .get_engine(STORE_ID)
                    .get_shard(PARENT_ID)
                    .unwrap()
                    .get_initial_flushed()
            },
            "retained parent flush",
        );
    }
    let raft = cluster.get_raft_engine(STORE_ID);
    wait_until(
        || {
            let mut expected = false;
            raft.with_dependents(PARENT_ID, |dependents| {
                expected = dependents.contains(&CHILD_ID)
                    && dependents.contains(&PARENT_ID) == retain_parent_self
                    && dependents.len() == if retain_parent_self { 2 } else { 1 };
            });
            expected
        },
        "parent dependency set",
    );
    let child_meta = load_raft_engine_meta(&raft, CHILD_PEER_ID).unwrap();
    assert!(child_meta.has_parent());
    assert_eq!(child_meta.get_parent().get_shard_id(), PARENT_ID);
    assert_eq!(
        ApiV2::get_u32_keyspace_id_by_key(child_meta.get_snapshot().get_outer_start()),
        Some(42)
    );
    let parent_meta = load_raft_engine_meta(&raft, PARENT_PEER_ID).unwrap();
    assert_eq!(
        ApiV2::get_u32_keyspace_id_by_key(parent_meta.get_snapshot().get_outer_start()),
        Some(44)
    );

    // Charge the child's keyspace through real persistence, then leave it
    // logically empty for the replacement snapshot. A one-byte IO target makes
    // an incorrectly selected parent unit its own physical persist.
    let mut child_key = ApiV2::get_txn_keyspace_prefix(42);
    child_key.extend_from_slice(b"debt");
    cluster.must_put(&child_key, &vec![b'x'; 2 * 1024 * 1024]);
    cluster.must_delete(&child_key);
    let mut survivor_key = ApiV2::get_txn_keyspace_prefix(8);
    survivor_key.extend_from_slice(b"survivor");
    cluster.must_put(&survivor_key, b"survives-crash");
    let survivor_region = cluster
        .get_region(Key::from_raw(&survivor_key).as_encoded())
        .id;
    let router = cluster.sim.rl().get_router(STORE_ID).unwrap();
    destroy_peer(&router, PARENT_ID);
    assert_eq!(
        load_last_peer_state(&raft, PARENT_PEER_ID)
            .unwrap()
            .get_state(),
        PeerState::Normal
    );
    assert!(raft.has_dependents(PARENT_ID));

    let image = Arc::new(TempDir::new().unwrap());
    let source_dir = cluster.engine_dirs[&STORE_ID].path().to_path_buf();
    let image_dir = image.path().to_path_buf();
    let mut image_cfg = cluster.cfg.rfengine.clone();
    image_cfg.wal_sync_dir = image_dir.join("wal").display().to_string();
    image_cfg.wal_secondary_dir = image_dir.join("wal2").display().to_string();
    let armed = Arc::new(AtomicBool::new(true));
    let capture_armed = armed.clone();
    let io_pause = pauses.io.clone();
    let (captured_tx, captured_rx) = mpsc::channel();
    let capture_guard =
        FailpointGuard::new().cfg_callback("rfstore_after_save_on_store_1", move || {
            if !capture_armed.load(Ordering::Acquire) {
                return;
            }
            // Persist returned after at least one synchronous WAL copy became
            // durable. This callback prevents another persist; the other copy
            // may still have a shorter tail, as after a real crash. Normal WAL
            // recovery validates and reconciles the two copies. Their padding
            // bytes need not match. Compaction is disabled and this fixture does
            // not reach the WAL rotation size.
            copy_directory(&source_dir, &image_dir);
            let prefix = rfengine::RfEngine::open(
                &image_dir.join("rfengine"),
                &image_cfg,
                Some(&image_dir),
                None,
            )
            .unwrap();
            let child_independent =
                load_raft_engine_meta(&prefix, CHILD_PEER_ID).is_none_or(|meta| !meta.has_parent());
            let parent_destroyed = load_last_peer_state(&prefix, PARENT_PEER_ID)
                .is_some_and(|state| state.get_state() == PeerState::Tombstone);
            prefix.stop_worker(false);
            drop(prefix);
            if child_independent || parent_destroyed {
                capture_armed.store(false, Ordering::Release);
                captured_tx.send(()).unwrap();
                io_pause.wait();
            }
        });

    match transition {
        ChildTransition::Destroy => destroy_peer(&router, CHILD_ID),
        ChildTransition::Snapshot => replace_child_snapshot(&mut cluster, &child),
    }
    captured_rx.recv_timeout(TIMEOUT).unwrap();

    // Preserve DFS and security inputs for a completely new engine open. The
    // live node may now finish its queued work, but cannot change the image.
    let cfg = cluster.cfg.clone();
    let pd = cluster.pd_client.clone();
    let dfs = cluster.get_engine(STORE_ID).get_dfs();
    let master_key = cluster.get_engine(STORE_ID).get_master_key();
    let rate_limiter = cluster.io_rate_limiter.clone();
    let security = Arc::new(SecurityManager::new(&cfg.security).unwrap());
    pauses.io.release();
    drop(capture_guard);
    wait_until(
        || {
            load_last_peer_state(&raft, PARENT_PEER_ID)
                .is_some_and(|state| state.get_state() == PeerState::Tombstone)
        },
        "delayed parent destruction after durable child transition",
    );
    if retain_parent_self {
        // Keep initial flush paused so its later dependency release cannot hide
        // a self-edge left behind by the parent's destruction.
        wait_until(
            || !raft.has_dependents(PARENT_ID),
            "destroyed parent's self-dependency release",
        );
        assert!(!raft.has_dependents(PARENT_ID));
    }
    pauses.flush.release();
    drop(flush_guard);
    cluster.stop_node(STORE_ID);
    cluster.get_engine(STORE_ID).close();
    raft.stop_worker(false);
    if retain_parent_self {
        // A late initial-flush completion can repeat removal but must not
        // restore the dependency after the peer has gone.
        assert!(!raft.has_dependents(PARENT_ID));
    }

    // This runs RfEngine recovery and the real parent-first RecoverHandler /
    // KvEngine startup against the captured crash image, not the drained node.
    // Reintroducing eager dependency release leaves old C referencing the
    // already cleared P in this prefix and makes this open fail.
    let reopened = create_test_engine(
        &cfg,
        image.path(),
        pd,
        dfs,
        rate_limiter,
        master_key,
        security,
    );
    must_get_equal(
        &reopened.kv,
        survivor_region,
        &survivor_key,
        b"survives-crash",
    );
    match transition {
        ChildTransition::Destroy => {
            assert!(load_raft_engine_meta(&reopened.raft, CHILD_PEER_ID).is_none())
        }
        ChildTransition::Snapshot => assert!(
            !load_raft_engine_meta(&reopened.raft, CHILD_PEER_ID)
                .unwrap()
                .has_parent()
        ),
    }
    reopened.kv.close();
    reopened.raft.stop_worker(false);
}

#[test]
fn test_raft_io_fairness_child_destroy_crash_image_reopens() {
    check_dependency_release_crash_image(ChildTransition::Destroy, false, true);
}

#[test]
fn test_raft_io_fairness_child_snapshot_crash_image_reopens() {
    check_dependency_release_crash_image(ChildTransition::Snapshot, false, true);
}

#[test]
fn test_raft_io_fairness_parent_self_dependency_does_not_block_destroy() {
    check_dependency_release_crash_image(ChildTransition::Destroy, true, true);
}

#[test]
fn test_raft_io_fairness_disabled_child_destroy_crash_image_reopens() {
    check_dependency_release_crash_image(ChildTransition::Destroy, false, false);
}

#[test]
fn test_raft_io_fairness_destroy_clears_self_dependency_without_parent_metadata() {
    for fairness_enabled in [false, true] {
        let mut cluster = new_node_cluster(1, 1);
        cluster.cfg.raft_store.io_worker_keyspace_fairness = fairness_enabled;
        cluster.cfg.raft_store.max_apply_unpersisted_log_limit = 0;
        cluster.cfg.raft_store.io_worker_min_write_duration = ReadableDuration::millis(0);
        cluster.cfg.raft_store.disk_hang_timeout = Some(ReadableDuration::secs(0));
        cluster.pd_client.disable_default_operator();
        cluster.run();

        let region = cluster.get_region(b"");
        let peer_id = region.get_peers()[0].get_id();
        wait_until(
            || {
                cluster
                    .get_engine(STORE_ID)
                    .get_shard(region.id)
                    .unwrap()
                    .get_initial_flushed()
            },
            "independent peer's initial flush",
        );
        let raft = cluster.get_raft_engine(STORE_ID);
        assert!(!load_raft_engine_meta(&raft, peer_id).unwrap().has_parent());
        assert!(!raft.has_dependents(region.id));

        // Inject only stale dependency bookkeeping for an already independent
        // peer. This exercises the cleanup contract, not a complete split history;
        // no pending initial flush can remove this edge and mask a destroy bug.
        raft.add_dependent(region.id, region.id);
        assert!(raft.has_dependents(region.id));
        let router = cluster.sim.rl().get_router(STORE_ID).unwrap();
        destroy_peer(&router, region.id);
        wait_until(
            || {
                load_last_peer_state(&raft, peer_id)
                    .is_some_and(|state| state.get_state() == PeerState::Tombstone)
                    && !raft.has_dependents(region.id)
            },
            "durable independent-peer tombstone and self-dependency release",
        );
        assert!(!raft.has_dependents(region.id));

        cluster.stop_node(STORE_ID);
        cluster.get_engine(STORE_ID).close();
        raft.stop_worker(false);
    }
}
