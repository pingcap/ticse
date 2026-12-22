// Copyright 2026 PingCAP, Inc.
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
    collections::BTreeSet,
    fs, io,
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
    raft_cmdpb::{AdminCmdType, AdminRequest, BatchSplitRequest, RaftCmdRequest, SplitRequest},
    raft_serverpb::{PeerState, RaftMessage},
};
use pd_client::PdClient;
use raft::eraftpb::{MessageType, Snapshot};
use rfstore::{
    RaftRouter, RaftStoreRouter,
    store::{
        Callback, CasualMessage, CustomRaftLogType, StoreMsg, encode_snap_data, get_custom_log,
        load_last_peer_state, load_last_raft_state, load_raft_engine_meta,
    },
};
use security::SecurityManager;
use tempfile::TempDir;
use test_rfstore::{
    Cluster, Direction, Filter, NodeCluster, RegionPacketFilter, Simulator, create_test_engine,
    must_get_equal, new_node_cluster,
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
const MAINTENANCE_ELECTION_TICKS: usize = 80;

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
    split_at_on_store(
        cluster,
        region,
        keyspace_id,
        new_region_id,
        new_peer_id,
        STORE_ID,
    );
}

fn split_at_on_store(
    cluster: &mut Cluster<NodeCluster>,
    region: &metapb::Region,
    keyspace_id: u32,
    new_region_id: u64,
    new_peer_id: u64,
    wait_store: u64,
) {
    let mut split = SplitRequest::default();
    split.set_split_key(Key::from_raw(&ApiV2::get_txn_keyspace_prefix(keyspace_id)).into_encoded());
    split.set_new_region_id(new_region_id);
    split.set_new_peer_ids((new_peer_id..).take(region.peers.len()).collect());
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
                .get_engine(wait_store)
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

struct CrashImages {
    before: Arc<TempDir>,
    after: Arc<TempDir>,
}

// These fixtures disable Raft compaction. The MANIFEST and WALs are the
// complete local recovery input. KV cache files can be renamed by flush even
// with the IO worker paused. Recover them through the original DFS instead.
fn copy_raft_image(source: &Path, target: &Path, cfg: &rfengine::RfEngineConfig) -> io::Result<()> {
    assert!(cfg.disable_compaction);
    // init_wal_files preallocates both rings. A missing slot must fail the
    // capture even if the target happens to contain an older copy.
    for name in ["rfengine", "wal"] {
        fs::create_dir_all(target.join(name))?;
        for slot in 0..cfg.epoch_rotate_len {
            let file = Path::new(name).join(format!("{slot}.wal"));
            fs::copy(source.join(&file), target.join(file))?;
        }
    }
    // The second synchronous writer creates its files on demand.
    let secondary = target.join("wal2");
    fs::create_dir_all(&secondary)?;
    for entry in fs::read_dir(source.join("wal2"))? {
        let entry = entry?;
        if entry.path().extension().is_some_and(|ext| ext == "wal") {
            fs::copy(entry.path(), secondary.join(entry.file_name()))?;
        }
    }
    fs::copy(
        source.join("rfengine/MANIFEST"),
        target.join("rfengine/MANIFEST"),
    )?;
    Ok(())
}

#[test]
fn test_crash_image_requires_durable_files_without_copying_live_cache() {
    let source = TempDir::new().unwrap();
    let target = TempDir::new().unwrap();
    let mut cfg = rfengine::RfEngineConfig::default();
    cfg.disable_compaction = true;
    for dir in ["rfengine", "wal", "wal2", "cache"] {
        fs::create_dir(source.path().join(dir)).unwrap();
    }
    for slot in 0..cfg.epoch_rotate_len {
        for dir in ["rfengine", "wal"] {
            fs::write(source.path().join(format!("{dir}/{slot}.wal")), dir).unwrap();
        }
    }
    for file in ["wal2/1.wal", "rfengine/MANIFEST", "cache/staging.tmp"] {
        fs::write(source.path().join(file), file).unwrap();
    }
    let capture = || copy_raft_image(source.path(), target.path(), &cfg);
    capture().unwrap();
    assert!(!target.path().join("cache").exists());
    for file in ["wal2/1.wal", "rfengine/MANIFEST"] {
        assert_eq!(fs::read_to_string(target.path().join(file)).unwrap(), file);
    }
    for file in ["rfengine/0.wal", "wal/0.wal", "rfengine/MANIFEST"] {
        let path = source.path().join(file);
        fs::remove_file(&path).unwrap();
        assert_eq!(capture().unwrap_err().kind(), io::ErrorKind::NotFound);
        fs::write(path, file).unwrap();
    }
}

fn open_raft_image(path: &Path, mut cfg: rfengine::RfEngineConfig) -> rfengine::RfEngine {
    cfg.wal_sync_dir = path.join("wal").display().to_string();
    cfg.wal_secondary_dir = path.join("wal2").display().to_string();
    rfengine::RfEngine::open(&path.join("rfengine"), &cfg, Some(path), None).unwrap()
}

fn capture_crash_images<T: Send + 'static>(
    cluster: &Cluster<NodeCluster>,
    io_pause: Arc<Pause>,
    inspect: impl Fn(&rfengine::RfEngine) -> Option<T> + Send + Sync + 'static,
) -> (CrashImages, FailpointGuard, mpsc::Receiver<T>) {
    let images = CrashImages {
        before: Arc::new(TempDir::new().unwrap()),
        after: Arc::new(TempDir::new().unwrap()),
    };
    let source_dir = cluster.engine_dirs[&STORE_ID].path().to_path_buf();
    let before_source_dir = source_dir.clone();
    let before = images.before.clone();
    let after = images.after.clone();
    let image_cfg = cluster.cfg.rfengine.clone();
    let before_cfg = image_cfg.clone();
    let armed = Arc::new(AtomicBool::new(false));
    let before_armed = armed.clone();
    let after_armed = armed.clone();
    let (captured_tx, captured_rx) = mpsc::channel();
    let guard = FailpointGuard::new()
        .cfg_callback("rfstore_before_save_on_store_1", move || {
            if before_armed.load(Ordering::Acquire) {
                copy_raft_image(&before_source_dir, before.path(), &before_cfg).unwrap();
            }
        })
        .cfg_callback("rfstore_after_save_on_store_1", move || {
            if !after_armed.load(Ordering::Acquire) {
                return;
            }
            // Persist returned after at least one synchronous WAL copy became
            // durable. The other copy may still have a shorter tail. Opening
            // this image reads the WAL instead of the engine's ahead-of-IO state.
            copy_raft_image(&source_dir, after.path(), &image_cfg).unwrap();
            let prefix = open_raft_image(after.path(), image_cfg.clone());
            let result = inspect(&prefix);
            prefix.stop_worker(false);
            drop(prefix);
            if let Some(result) = result {
                after_armed.store(false, Ordering::Release);
                captured_tx.send(result).unwrap();
                io_pause.wait();
            }
        });
    armed.store(true, Ordering::Release);
    (images, guard, captured_rx)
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

fn crash_image_cluster(fairness_enabled: bool, batch_size: ReadableSize) -> Cluster<NodeCluster> {
    let mut cluster = new_node_cluster(1, 1);
    cluster.cfg.raft_store.io_worker_keyspace_fairness = fairness_enabled;
    cluster.cfg.raft_store.max_apply_unpersisted_log_limit = 0;
    cluster.cfg.raft_store.raft_worker_max_batch_size = batch_size;
    cluster.cfg.raft_store.io_worker_min_write_duration = ReadableDuration::millis(0);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
    cluster.cfg.raft_store.disk_hang_timeout = Some(ReadableDuration::secs(0));
    cluster.cfg.rocksdb.writecf.write_buffer_size = ReadableSize::mb(16);
    cluster.cfg.rfengine.target_file_size = ReadableSize::mb(16);
    cluster.cfg.rfengine.disable_compaction = true;
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.pd_client.disable_default_operator();
    cluster.run();

    check_io_config(&mut cluster, fairness_enabled, batch_size);
    cluster
}

fn check_io_config(cluster: &mut Cluster<NodeCluster>, fair: bool, batch: ReadableSize) {
    use rfstore::store::metrics::{IO_FAIR_ENABLED, IO_PERSIST_BATCH_TARGET_BYTES};

    // IO starts asynchronously. Wait for this Store's worker to handle a no-op
    // update so the gauges cannot still reflect the previous test's worker.
    let started = Arc::new(Pause::default());
    tikv_util::defer!(started.release());
    let _guard = pause_io(cluster, started.clone());
    assert_eq!(IO_FAIR_ENABLED.get(), i64::from(fair));
    assert_eq!(IO_PERSIST_BATCH_TARGET_BYTES.get(), batch.0 as i64);
}

// A one-byte target exposes accidental splits even for tiny metadata writes.
// The two larger targets also exercise coalescing at real batch boundaries.
#[rstest::rstest]
#[case::destroy(ChildTransition::Destroy, false)]
#[case::destroy_with_self_edge(ChildTransition::Destroy, true)]
#[case::snapshot(ChildTransition::Snapshot, false)]
#[case::snapshot_with_self_edge(ChildTransition::Snapshot, true)]
fn test_raft_io_fairness_dependency_release_crash_image(
    #[case] transition: ChildTransition,
    #[case] retain_parent_self: bool,
    #[values(false, true)] fairness_enabled: bool,
    #[values(ReadableSize(1), ReadableSize::kb(512), ReadableSize::mb(1))] batch_size: ReadableSize,
) {
    let mut cluster = crash_image_cluster(fairness_enabled, batch_size);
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
                expected = dependents.contains_key(&CHILD_ID)
                    && dependents.contains_key(&PARENT_ID) == retain_parent_self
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

    let (images, capture_guard, captured_rx) =
        capture_crash_images(&cluster, pauses.io.clone(), |prefix| {
            let child_independent =
                load_raft_engine_meta(prefix, CHILD_PEER_ID).is_none_or(|meta| !meta.has_parent());
            let parent_destroyed = load_last_peer_state(prefix, PARENT_PEER_ID)
                .is_some_and(|state| state.get_state() == PeerState::Tombstone);
            (child_independent || parent_destroyed).then_some(())
        });

    match transition {
        ChildTransition::Destroy => destroy_peer(&router, CHILD_ID),
        ChildTransition::Snapshot => replace_child_snapshot(&mut cluster, &child),
    }
    captured_rx.recv_timeout(TIMEOUT).unwrap();
    let mut child_still_dependent = false;
    raft.with_dependents(PARENT_ID, |dependents| {
        child_still_dependent = dependents.contains_key(&CHILD_ID);
    });
    assert!(
        child_still_dependent,
        "the child edge must remain until IO completion handling"
    );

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

    // Before the transition was durable, recovery must still find both peers
    // and reconstruct the child's dependency on the live parent.
    let before = create_test_engine(
        &cfg,
        images.before.path(),
        pd.clone(),
        dfs.clone(),
        rate_limiter.clone(),
        master_key.clone(),
        security.clone(),
    );
    must_get_equal(
        &before.kv,
        survivor_region,
        &survivor_key,
        b"survives-crash",
    );
    for peer_id in [PARENT_PEER_ID, CHILD_PEER_ID] {
        assert_eq!(
            load_last_peer_state(&before.raft, peer_id)
                .unwrap()
                .get_state(),
            PeerState::Normal
        );
    }
    let child_meta = load_raft_engine_meta(&before.raft, CHILD_PEER_ID).unwrap();
    assert!(child_meta.has_parent());
    assert_eq!(child_meta.get_parent().get_shard_id(), PARENT_ID);
    let mut recovered_edge = false;
    before.raft.with_dependents(PARENT_ID, |dependents| {
        recovered_edge = dependents.contains_key(&CHILD_ID);
    });
    assert!(recovered_edge, "recovery must restore the child edge");
    before.kv.close();
    before.raft.stop_worker(false);

    // This runs RfEngine recovery and the real parent-first RecoverHandler /
    // KvEngine startup against the captured crash image, not the drained node.
    // Reintroducing eager dependency release leaves old C referencing the
    // already cleared P in this prefix and makes this open fail.
    let reopened = create_test_engine(
        &cfg,
        images.after.path(),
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
    reopened.raft.with_dependents(PARENT_ID, |dependents| {
        assert!(!dependents.contains_key(&CHILD_ID));
    });
    reopened.kv.close();
    reopened.raft.stop_worker(false);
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
        raft.add_dependent(rfengine::SplitDependency::new(
            region.id,
            region.id,
            region.get_region_epoch().version,
        ));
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

#[derive(Clone, Copy)]
enum MergeTarget {
    LeftKeyspace,
    RightKeyspace,
    ApiV1,
    FromApiV1,
}

fn delete_keyspace_prefix(router: &RaftRouter, region: &metapb::Region, keyspace_id: u32) {
    let (sender, receiver) = mpsc::channel();
    // Use the same Region-level request as unsafe_destroy_range, rather than
    // deleting individual keys or editing the engine metadata directly.
    router.send_casual_msg(
        region.id,
        CasualMessage::DeletePrefix {
            region_version: region.get_region_epoch().get_version(),
            prefix: ApiV2::get_txn_keyspace_prefix(keyspace_id).to_vec(),
            callback: Callback::write(Box::new(move |result| {
                sender.send(result.response).unwrap();
            })),
        },
    );
    let response = receiver.recv_timeout(TIMEOUT).unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
}

fn assert_keyspace_prefix_empty(engine: &kvengine::Engine, region_id: u64, keyspace_id: u32) {
    let snap = engine.get_snap_access(region_id).unwrap();
    let prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
    let has_data = if snap.is_sync() {
        snap.has_data_in_prefix(&prefix).unwrap()
    } else {
        futures::executor::block_on(snap.has_data_in_prefix_async(&prefix)).unwrap()
    };
    assert!(
        !has_data,
        "Region {} still contains KS{} data",
        region_id, keyspace_id
    );
}

#[rstest::rstest]
#[case::left(MergeTarget::LeftKeyspace)]
#[case::right(MergeTarget::RightKeyspace)]
#[case::into_api_v1(MergeTarget::ApiV1)]
#[case::from_api_v1(MergeTarget::FromApiV1)]
fn test_raft_io_fairness_deleted_keyspace_merge_crash_image(
    #[case] merge_target: MergeTarget,
    #[values(false, true)] fairness_enabled: bool,
    #[values(ReadableSize(1), ReadableSize::kb(512), ReadableSize::mb(1))] batch_size: ReadableSize,
) {
    let mut cluster = crash_image_cluster(fairness_enabled, batch_size);
    let pauses = Pauses {
        flush: Arc::default(),
        io: Arc::default(),
    };

    // Materialize API v1, KS42, KS44, and an unrelated tail Region. All split
    // recovery dependencies must be gone before exercising the merge barrier.
    for (keyspace_id, region_id, peer_id) in [(42, 4000, 4001), (44, 4200, 4201), (46, 4400, 4401)]
    {
        let region = if keyspace_id == 42 {
            cluster.get_region(b"")
        } else {
            keyspace_region(&cluster, keyspace_id - 2)
        };
        wait_until(
            || {
                cluster
                    .get_engine(STORE_ID)
                    .get_shard(region.id)
                    .unwrap()
                    .get_initial_flushed()
            },
            "pre-split initial flush",
        );
        split_at(&mut cluster, &region, keyspace_id, region_id, peer_id);
    }
    let legacy = cluster.get_region(b"");
    let left = keyspace_region(&cluster, 42);
    let right = keyspace_region(&cluster, 44);
    let tail = keyspace_region(&cluster, 46);
    let raft = cluster.get_raft_engine(STORE_ID);
    wait_until(
        || {
            [&legacy, &left, &right, &tail].iter().all(|region| {
                cluster
                    .get_engine(STORE_ID)
                    .get_shard(region.id)
                    .unwrap()
                    .get_initial_flushed()
                    && !raft.has_dependents(region.id)
            })
        },
        "independent flushed Regions",
    );

    let (source, target) = match merge_target {
        MergeTarget::LeftKeyspace => (&right, &left),
        MergeTarget::RightKeyspace => (&left, &right),
        MergeTarget::ApiV1 => (&left, &legacy),
        MergeTarget::FromApiV1 => (&legacy, &left),
    };
    let deleted_keys: Vec<_> = [42, 44]
        .iter()
        .map(|&keyspace_id| {
            let mut key = ApiV2::get_txn_keyspace_prefix(keyspace_id).to_vec();
            key.extend_from_slice(b"deleted-by-prefix");
            key
        })
        .collect();
    for key in &deleted_keys {
        cluster.must_put(key, b"must-not-reappear");
    }
    let legacy_key = b"a-live-api-v1-key";
    let legacy_value = if matches!(merge_target, MergeTarget::ApiV1) {
        vec![b'l'; 2 * 1024 * 1024]
    } else {
        b"preserved-api-v1-data".to_vec()
    };
    cluster.must_put(legacy_key, &legacy_value);
    if !matches!(merge_target, MergeTarget::ApiV1) {
        let key = if target.id == left.id {
            &deleted_keys[0]
        } else {
            &deleted_keys[1]
        };
        cluster.must_put(key, &vec![b'd'; 2 * 1024 * 1024]);
    }
    // Real persistence charges the target's queue. If commit-merge loses its
    // barrier, the less-charged source tombstone can overtake the target update.
    let router = cluster.sim.rl().get_router(STORE_ID).unwrap();
    delete_keyspace_prefix(&router, &left, 42);
    delete_keyspace_prefix(&router, &right, 44);
    for (region, keyspace_id) in [(&left, 42), (&right, 44)] {
        assert_keyspace_prefix_empty(&cluster.get_engine(STORE_ID), region.id, keyspace_id);
    }
    let mut survivor_key = ApiV2::get_txn_keyspace_prefix(48).to_vec();
    survivor_key.extend_from_slice(b"unrelated-survivor");
    cluster.must_put(&survivor_key, b"survives-merge-crash");

    let source_peer_id = source.get_peers()[0].id;
    let target_peer_id = target.get_peers()[0].id;
    let target_version = target.get_region_epoch().get_version();
    let merged_start = source.start_key.clone().min(target.start_key.clone());
    let merged_end = source.end_key.clone().max(target.end_key.clone());
    let (images, capture_guard, captured_rx) =
        capture_crash_images(&cluster, pauses.io.clone(), move |prefix| {
            let source_destroyed = load_last_peer_state(prefix, source_peer_id)
                .is_some_and(|state| state.get_state() == PeerState::Tombstone);
            let target_merged = load_last_peer_state(prefix, target_peer_id).is_some_and(|state| {
                let region = state.get_region();
                state.get_state() == PeerState::Normal
                    && region.get_region_epoch().get_version() > target_version
                    && region.start_key == merged_start
                    && region.end_key == merged_end
            });
            // Capture the first persist exposing either half of commit-merge.
            // Both halves must already be present at this exact crash boundary.
            (source_destroyed || target_merged).then_some((source_destroyed, target_merged))
        });

    // DeletePrefix can leave a background flush log awaiting commitment.
    // Retry only the merge helper's known transient precondition failures.
    cluster.must_try_merge(source.id, target.id);
    let durable_halves = captured_rx.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(
        durable_halves,
        (true, true),
        "partially persisted commit-merge"
    );

    let cfg = cluster.cfg.clone();
    let pd = cluster.pd_client.clone();
    let dfs = cluster.get_engine(STORE_ID).get_dfs();
    let master_key = cluster.get_engine(STORE_ID).get_master_key();
    let rate_limiter = cluster.io_rate_limiter.clone();
    let security = Arc::new(SecurityManager::new(&cfg.security).unwrap());
    pauses.io.release();
    drop(capture_guard);
    cluster.stop_node(STORE_ID);
    cluster.get_engine(STORE_ID).close();
    raft.stop_worker(false);

    let reopen = |path: &Path| {
        create_test_engine(
            &cfg,
            path,
            pd.clone(),
            dfs.clone(),
            rate_limiter.clone(),
            master_key.clone(),
            security.clone(),
        )
    };
    // PrepareMerge is already durable, but neither half of CommitMerge is.
    // The original ranges and both independent shards must recover together.
    let before = reopen(images.before.path());
    let source_state = load_last_peer_state(&before.raft, source_peer_id).unwrap();
    let mut prepared_source = (*source).clone();
    prepared_source.mut_region_epoch().version += 1;
    assert_eq!(source_state.get_state(), PeerState::Merging);
    assert_eq!(source_state.get_region(), &prepared_source);
    assert_eq!(source_state.get_merge_state().get_target(), target);
    let target_state = load_last_peer_state(&before.raft, target_peer_id).unwrap();
    assert_eq!(target_state.get_state(), PeerState::Normal);
    assert_eq!(target_state.get_region(), target);
    for (region, keyspace_id) in [(&left, 42), (&right, 44)] {
        assert_keyspace_prefix_empty(&before.kv, region.id, keyspace_id);
    }
    must_get_equal(&before.kv, legacy.id, legacy_key, &legacy_value);
    must_get_equal(&before.kv, tail.id, &survivor_key, b"survives-merge-crash");
    before.kv.close();
    before.raft.stop_worker(false);

    // Open the captured prefix, not the gracefully drained node. Deleted
    // tenant data stays absent; live API v1 and unrelated tenant data survive.
    let reopened = reopen(images.after.path());
    assert!(reopened.kv.get_shard(source.id).is_none());
    assert!(reopened.kv.get_shard(target.id).is_some());
    for (region, keyspace_id) in [(&left, 42), (&right, 44)] {
        let region_id = if region.id == source.id {
            target.id
        } else {
            region.id
        };
        assert_keyspace_prefix_empty(&reopened.kv, region_id, keyspace_id);
    }
    let legacy_region_id = if legacy.id == source.id {
        target.id
    } else {
        legacy.id
    };
    must_get_equal(&reopened.kv, legacy_region_id, legacy_key, &legacy_value);
    must_get_equal(
        &reopened.kv,
        tail.id,
        &survivor_key,
        b"survives-merge-crash",
    );
    reopened.kv.close();
    reopened.raft.stop_worker(false);
}

#[derive(Clone, Copy)]
enum SplitShape {
    WithinKeyspace,
    KeyspaceBoundary,
    MultipleKeyspaces,
    ApiV1Boundary,
}

#[rstest::rstest]
#[case::within_keyspace(SplitShape::WithinKeyspace)]
#[case::keyspace_boundary(SplitShape::KeyspaceBoundary)]
#[case::multiple_keyspaces(SplitShape::MultipleKeyspaces)]
#[case::api_v1_boundary(SplitShape::ApiV1Boundary)]
fn test_raft_io_fairness_split_crash_image(
    #[case] shape: SplitShape,
    #[values(false, true)] fairness_enabled: bool,
    #[values(ReadableSize(1), ReadableSize::kb(512), ReadableSize::mb(1))] batch_size: ReadableSize,
) {
    let mut cluster = crash_image_cluster(fairness_enabled, batch_size);
    let pauses = Pauses {
        flush: Arc::default(),
        io: Arc::default(),
    };

    // CSE retains the rightmost range. Cover unchanged attribution, one
    // boundary, multiple new peers, and API v1/keyspace 0 changing to API v2.
    if !matches!(shape, SplitShape::ApiV1Boundary) {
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
            "pre-split parent flush",
        );
    }
    let region = keyspace_region(&cluster, 42);
    split_at(&mut cluster, &region, 46, PARENT_ID, PARENT_PEER_ID);
    wait_until(
        || {
            cluster
                .get_engine(STORE_ID)
                .get_shard(PARENT_ID)
                .unwrap()
                .get_initial_flushed()
        },
        "independent parent flush",
    );
    let parent = keyspace_region(&cluster, 42);
    let parent_version = parent.get_region_epoch().get_version();
    let mut debt_key = if matches!(shape, SplitShape::ApiV1Boundary) {
        b"api-v1-".to_vec()
    } else {
        ApiV2::get_txn_keyspace_prefix(42).to_vec()
    };
    debt_key.extend_from_slice(b"debt-before-split");
    cluster.must_put(&debt_key, &vec![b'd'; 2 * 1024 * 1024]);
    cluster.must_delete(&debt_key);
    let mut split_key = ApiV2::get_txn_keyspace_prefix(42).to_vec();
    split_key.extend_from_slice(b"payload-before-split");
    cluster.must_put(&split_key, b"payload-survives-split");
    let legacy = cluster.get_region(b"");
    let legacy_key = b"api-v1-outside-split";
    cluster.must_put(legacy_key, b"legacy-survives-split");
    let mut survivor_key = ApiV2::get_txn_keyspace_prefix(48).to_vec();
    survivor_key.extend_from_slice(b"outside-split");
    cluster.must_put(&survivor_key, b"keyspace-survives-split");
    let survivor_region = keyspace_region(&cluster, 48).id;
    let boundaries = match shape {
        SplitShape::WithinKeyspace => vec![(42, CHILD_ID, CHILD_PEER_ID)],
        SplitShape::KeyspaceBoundary => vec![(44, CHILD_ID, CHILD_PEER_ID)],
        SplitShape::MultipleKeyspaces => {
            vec![(43, CHILD_ID, CHILD_PEER_ID), (44, 4300, 4301)]
        }
        SplitShape::ApiV1Boundary => vec![(42, CHILD_ID, CHILD_PEER_ID)],
    };
    let mut batch = BatchSplitRequest::default();
    let mut expected_regions = Vec::new();
    let mut start = parent.start_key.clone();
    for (keyspace_id, region_id, peer_id) in boundaries {
        let mut raw_key = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        if matches!(shape, SplitShape::WithinKeyspace) {
            raw_key.extend_from_slice(b"split-point");
        }
        let key = Key::from_raw(&raw_key).into_encoded();
        let mut split = SplitRequest::default();
        split.set_split_key(key.clone());
        split.set_new_region_id(region_id);
        split.set_new_peer_ids(vec![peer_id]);
        split.set_right_derive(true);
        batch.mut_requests().push(split);
        expected_regions.push((region_id, peer_id, start, key.clone()));
        start = key;
    }
    expected_regions.push((parent.id, PARENT_PEER_ID, start, parent.end_key.clone()));

    // Capture the first successful physical persist exposing any split
    // participant, before its Persisted notification lets live apply continue.
    let capture_regions = expected_regions.clone();
    let (images, capture_guard, captured_rx) =
        capture_crash_images(&cluster, pauses.io.clone(), move |prefix| {
            let durable_regions: Vec<_> = capture_regions
                .iter()
                .map(|(region_id, peer_id, start, end)| {
                    load_last_peer_state(prefix, *peer_id).is_some_and(|state| {
                        let region = state.get_region();
                        state.get_state() == PeerState::Normal
                            && region.id == *region_id
                            && region.get_region_epoch().get_version() > parent_version
                            && region.start_key == *start
                            && region.end_key == *end
                    })
                })
                .collect();
            durable_regions.contains(&true).then_some(durable_regions)
        });

    let mut admin = AdminRequest::default();
    admin.set_cmd_type(AdminCmdType::BatchSplit);
    admin.set_splits(batch);
    let request = test_raftstore::new_admin_request(parent.id, parent.get_region_epoch(), admin);
    let response = cluster.async_request(request).unwrap();
    let durable_regions = captured_rx.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(
        durable_regions,
        vec![true; expected_regions.len()],
        "partially persisted split"
    );

    let cfg = cluster.cfg.clone();
    let pd = cluster.pd_client.clone();
    let dfs = cluster.get_engine(STORE_ID).get_dfs();
    let master_key = cluster.get_engine(STORE_ID).get_master_key();
    let rate_limiter = cluster.io_rate_limiter.clone();
    let security = Arc::new(SecurityManager::new(&cfg.security).unwrap());
    pauses.io.release();
    drop(capture_guard);
    let response = tikv_util::future::block_on_timeout(response, TIMEOUT).unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
    cluster.stop_node(STORE_ID);
    cluster.get_engine(STORE_ID).close();
    cluster.get_raft_engine(STORE_ID).stop_worker(false);

    let reopen = |path: &Path| {
        create_test_engine(
            &cfg,
            path,
            pd.clone(),
            dfs.clone(),
            rate_limiter.clone(),
            master_key.clone(),
            security.clone(),
        )
    };
    // The preceding prefix must recover the unsplit parent and no child peers.
    let before = reopen(images.before.path());
    let parent_state = load_last_peer_state(&before.raft, PARENT_PEER_ID).unwrap();
    assert_eq!(parent_state.get_state(), PeerState::Normal);
    assert_eq!(parent_state.get_region(), &parent);
    for &(region_id, peer_id, ..) in &expected_regions {
        if region_id != parent.id {
            assert!(load_last_peer_state(&before.raft, peer_id).is_none());
            assert!(load_raft_engine_meta(&before.raft, peer_id).is_none());
            assert!(before.kv.get_shard(region_id).is_none());
        }
    }
    must_get_equal(&before.kv, parent.id, &split_key, b"payload-survives-split");
    must_get_equal(&before.kv, legacy.id, legacy_key, b"legacy-survives-split");
    must_get_equal(
        &before.kv,
        survivor_region,
        &survivor_key,
        b"keyspace-survives-split",
    );
    before.kv.close();
    before.raft.stop_worker(false);

    // Reopen the frozen post-persist image before the live node applies it.
    // All split ranges and acknowledged writes must recover.
    let reopened = reopen(images.after.path());
    for (region_id, peer_id, start, end) in expected_regions {
        let state = load_last_peer_state(&reopened.raft, peer_id).unwrap();
        assert_eq!(state.get_state(), PeerState::Normal);
        assert_eq!(state.get_region().id, region_id);
        assert_eq!(state.get_region().start_key, start);
        assert_eq!(state.get_region().end_key, end);
        assert!(reopened.kv.get_shard(region_id).is_some());
    }
    let split_key_region = if matches!(shape, SplitShape::ApiV1Boundary) {
        parent.id
    } else {
        CHILD_ID
    };
    must_get_equal(
        &reopened.kv,
        split_key_region,
        &split_key,
        b"payload-survives-split",
    );
    must_get_equal(
        &reopened.kv,
        if matches!(shape, SplitShape::ApiV1Boundary) {
            CHILD_ID
        } else {
            legacy.id
        },
        legacy_key,
        b"legacy-survives-split",
    );
    must_get_equal(
        &reopened.kv,
        survivor_region,
        &survivor_key,
        b"keyspace-survives-split",
    );
    reopened.kv.close();
    reopened.raft.stop_worker(false);
}

fn maintenance_cluster(nodes: usize) -> Cluster<NodeCluster> {
    let mut cluster = new_node_cluster(1, nodes);
    cluster.cfg.raft_store.io_worker_keyspace_fairness = true;
    cluster.cfg.raft_store.max_apply_unpersisted_log_limit = 0;
    cluster.cfg.raft_store.raft_worker_max_batch_size = ReadableSize(1);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(600);
    cluster.cfg.raft_store.disk_hang_timeout = Some(ReadableDuration::secs(0));
    cluster.cfg.raft_store.maintenance_tick_interval = ReadableDuration::secs(600);
    cluster.cfg.rocksdb.writecf.write_buffer_size = ReadableSize::mb(16);
    cluster.cfg.rfengine.disable_compaction = true;
    cluster.cfg.rfengine.target_file_size = ReadableSize::mb(16);
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster
}

#[rstest::rstest]
fn test_resplit_follower_log_catchup_and_crash_reopen(
    #[values(false, true)] fairness_enabled: bool,
    #[values(ReadableSize(1), ReadableSize::kb(512), ReadableSize::mb(1))] batch_size: ReadableSize,
) {
    const LEADER: u64 = 2;
    let mut cluster = maintenance_cluster(3);
    cluster.cfg.raft_store.io_worker_keyspace_fairness = fairness_enabled;
    cluster.cfg.raft_store.raft_worker_max_batch_size = batch_size;
    cluster.pd_client.disable_default_operator();
    cluster.run();
    check_io_config(&mut cluster, fairness_enabled, batch_size);
    let mut retained = cluster.get_region(b"");
    transfer_leader_to_store(&mut cluster, &mut retained, LEADER);
    let id = retained.id;
    let peer_on = |store| {
        retained
            .peers
            .iter()
            .find(|p| p.store_id == store)
            .unwrap()
            .id
    };
    let follower_peer = peer_on(STORE_ID);
    let leader_peer = peer_on(LEADER);
    let leader = cluster.get_raft_engine(LEADER);
    let follower = cluster.get_raft_engine(STORE_ID);
    let key = row_key(44);
    cluster.must_put(&key, b"before-splits");
    must_get_equal(&cluster.get_engine(STORE_ID), id, &key, b"before-splits");

    // The follower must catch up by replaying the two committed splits and the
    // intervening initial flush. It cannot replace the retained peer by snapshot.
    let hold = Arc::new(AtomicBool::new(true));
    for filter in [
        RegionPacketFilter::new(id, STORE_ID)
            .msg_type(MessageType::MsgAppend)
            .when(hold.clone()),
        RegionPacketFilter::new(id, STORE_ID).msg_type(MessageType::MsgSnapshot),
    ] {
        cluster.add_recv_filter_on_node(STORE_ID, Box::new(filter.direction(Direction::Recv)));
    }
    split_at_on_store(&mut cluster, &retained, 42, CHILD_ID, CHILD_PEER_ID, LEADER);
    let first = keyspace_region(&cluster, 42);
    assert_eq!(first.id, id);
    let generation = first.get_region_epoch().version;
    wait_until(
        || {
            load_raft_engine_meta(&leader, leader_peer)
                .is_some_and(|cs| cs.shard_ver == generation && !cs.has_parent())
        },
        "first initial flush on leader",
    );

    // Keep the second split dependent while the follower replays the first
    // release, and take a crash image with that second dependency still live.
    let pauses = Pauses {
        flush: Arc::default(),
        io: Arc::default(),
    };
    let flush_pause = pauses.flush.clone();
    let flush_guard = FailpointGuard::new().cfg_callback("kvengine_flush_initial", move || {
        if tikv_util::get_current_region() == id {
            tokio::task::block_in_place(|| flush_pause.wait());
        }
    });
    split_at_on_store(&mut cluster, &first, 44, PARENT_ID, PARENT_PEER_ID, LEADER);
    let second = keyspace_region(&cluster, 44);
    assert_eq!(second.id, id);
    assert!(second.get_region_epoch().version > generation);
    let marker = [ApiV2::get_txn_keyspace_prefix(44).as_slice(), b"marker"].concat();
    cluster.must_put(&marker, b"after-resplit");
    hold.store(false, Ordering::Release);
    must_get_equal(&cluster.get_engine(STORE_ID), id, &marker, b"after-resplit");

    let io_guard = pause_io(&mut cluster, pauses.io.clone());
    assert_eq!(follower.dependent_version(id, id), Some(generation));
    let durable = load_raft_engine_meta(&follower, follower_peer).unwrap();
    assert!(durable.has_parent());
    assert_eq!(durable.get_parent().shard_ver, generation);
    let image = TempDir::new().unwrap();
    copy_raft_image(
        cluster.engine_dirs[&STORE_ID].path(),
        image.path(),
        &cluster.cfg.rfengine,
    )
    .unwrap();
    let engine = cluster.get_engine(STORE_ID);
    let dfs = engine.get_dfs();
    let master_key = engine.get_master_key();
    pauses.io.release();
    drop(io_guard);
    pauses.flush.release();
    drop(flush_guard);
    wait_until(
        || follower.dependent_version(id, id).is_none(),
        "second durable initial flush releases the self-edge",
    );

    let reopened = create_test_engine(
        &cluster.cfg,
        image.path(),
        cluster.pd_client.clone(),
        dfs,
        cluster.io_rate_limiter.clone(),
        master_key,
        Arc::new(SecurityManager::new(&cluster.cfg.security).unwrap()),
    );
    assert_eq!(reopened.raft.dependent_version(id, id), Some(generation));
    must_get_equal(&reopened.kv, id, &key, b"before-splits");
    must_get_equal(&reopened.kv, id, &marker, b"after-resplit");
    reopened.kv.close();
    reopened.raft.stop_worker(false);
}

#[rstest::rstest]
fn test_merged_follower_installs_snapshot_then_replays_log(
    #[values(false, true)] fairness_enabled: bool,
    #[values(ReadableSize(1), ReadableSize::kb(512), ReadableSize::mb(1))] batch_size: ReadableSize,
) {
    use test_rfstore::{IsolationFilterFactory, configure_for_merge};
    use tikv_util::store::find_peer;

    const LAGGING: u64 = 3;
    let mut cluster = new_node_cluster(1, 3);
    configure_for_merge(&mut cluster);
    cluster.cfg.raft_store.io_worker_keyspace_fairness = fairness_enabled;
    cluster.cfg.raft_store.raft_worker_max_batch_size = batch_size;
    cluster.cfg.raft_store.raft_log_gc_threshold = 12;
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(12);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(100);
    cluster.pd_client.disable_default_operator();
    cluster.run();
    check_io_config(&mut cluster, fairness_enabled, batch_size);

    // Start with intact voters in both ranges. Force both writes through
    // the soon-to-be isolated follower so neither peer is still pending.
    let parent = cluster.get_region(b"k1");
    cluster.must_split(&parent, Key::from_raw(b"k2").as_encoded());
    let mut source = cluster.get_region(b"k1");
    let mut target = cluster.get_region(b"k3");
    transfer_leader_to_store(&mut cluster, &mut source, STORE_ID);
    transfer_leader_to_store(&mut cluster, &mut target, STORE_ID);
    let old_peer = find_peer(&source, LAGGING).unwrap().id;
    let follower = find_peer(&target, LAGGING).unwrap().clone();
    cluster.add_send_filter(IsolationFilterFactory::new(2));
    cluster.must_put(b"k1", b"source");
    cluster.must_put(b"k3", b"target");
    let engine = cluster.get_engine(LAGGING);
    must_get_equal(&engine, source.id, b"k1", b"source");
    must_get_equal(&engine, target.id, b"k3", b"target");
    cluster.clear_send_filters();

    // Merge while the lagging voter still owns both peers. Truncation must
    // pass its last index before it can reconnect.
    cluster.add_send_filter(IsolationFilterFactory::new(LAGGING));
    let last = cluster
        .raft_state(follower.id, LAGGING)
        .unwrap()
        .get_last_index();
    cluster.must_try_merge(source.id, target.id);
    cluster.pd_client.check_merged_timeout(source.id, TIMEOUT);
    for i in 0..48 {
        cluster.must_put(format!("k4-{i}").as_bytes(), b"merged");
    }
    cluster.wait_log_truncated(find_peer(&target, STORE_ID).unwrap().id, STORE_ID, last + 1);
    let saw_snapshot = Arc::new(AtomicBool::new(false));
    let installed = saw_snapshot.clone();
    let block_snapshots = Arc::new(AtomicBool::new(false));
    cluster.add_recv_filter_on_node(
        LAGGING,
        Box::new(
            RegionPacketFilter::new(target.id, LAGGING)
                .direction(Direction::Recv)
                .msg_type(MessageType::MsgSnapshot)
                .when(block_snapshots.clone())
                .set_msg_callback(Arc::new(move |_| installed.store(true, Ordering::Release))),
        ),
    );
    cluster.clear_send_filters();
    must_get_equal(&engine, target.id, b"k1", b"source");
    must_get_equal(&engine, target.id, b"k3", b"target");
    must_get_equal(&engine, target.id, b"k4-47", b"merged");
    assert!(saw_snapshot.load(Ordering::Acquire));
    wait_until(
        || {
            cluster
                .region_local_state(old_peer, LAGGING)
                .is_none_or(|s| s.get_state() == PeerState::Tombstone)
        },
        "source peer retirement",
    );

    // Require log-only progress after the snapshot, then make that replica
    // serve writes and check every voter, including the former source range.
    block_snapshots.store(true, Ordering::Release);
    cluster.must_put(b"k1-tail", b"log-tail");
    must_get_equal(&engine, target.id, b"k1-tail", b"log-tail");
    cluster.must_transfer_leader(target.id, follower);
    cluster.must_put(b"k3-new", b"after-transfer");
    for store in 1..=3 {
        let kv = cluster.get_engine(store);
        must_get_equal(&kv, target.id, b"k1", b"source");
        must_get_equal(&kv, target.id, b"k3", b"target");
        must_get_equal(&kv, target.id, b"k1-tail", b"log-tail");
        must_get_equal(&kv, target.id, b"k3-new", b"after-transfer");
        for i in 0..48 {
            must_get_equal(&kv, target.id, format!("k4-{i}").as_bytes(), b"merged");
        }
    }
}

fn start_two_keyspaces(cluster: &mut Cluster<NodeCluster>) {
    // The long check can GC obsolete versions of the split parent in the
    // same Raft batch as a precharge. That Store barrier would persist the
    // write without charging its keyspace, invalidating the ordering setup.
    cluster.cfg.raft_store.peer_long_check_interval = ReadableDuration::secs(0);
    cluster.pd_client.disable_default_operator();
    cluster.run();

    // Place the two writers in different keyspace regions.
    for (boundary, region, peer) in [(42, 4000, 4001), (44, CHILD_ID, CHILD_PEER_ID)] {
        let parent = cluster
            .get_region(Key::from_raw(&ApiV2::get_txn_keyspace_prefix(boundary)).as_encoded());
        split_at(cluster, &parent, boundary, region, peer);
        wait_until(
            || {
                [parent.id, region].iter().all(|id| {
                    cluster
                        .get_engine(STORE_ID)
                        .get_shard(*id)
                        .is_some_and(|shard| shard.get_initial_flushed())
                })
            },
            "initial flush after split",
        );
    }
}

fn transfer_leader_to_store(
    cluster: &mut Cluster<NodeCluster>,
    region: &mut metapb::Region,
    store_id: u64,
) {
    let leader_pos = region
        .peers
        .iter()
        .position(|p| p.store_id == store_id)
        .unwrap();
    region.mut_peers().as_mut_slice().swap(0, leader_pos);
    cluster.must_transfer_leader(region.id, region.peers[0].clone());
}

fn pause_io(cluster: &mut Cluster<NodeCluster>, stage: Arc<Pause>) -> FailpointGuard {
    pause_io_at(cluster, "rfstore_io_worker_update_cfg", stage)
}

fn pause_io_at(
    cluster: &mut Cluster<NodeCluster>,
    failpoint: &'static str,
    stage: Arc<Pause>,
) -> FailpointGuard {
    use online_config::{ConfigManager, ConfigValue};

    let (ready, paused) = mpsc::channel();
    let stage_guard = FailpointGuard::new().cfg_callback(failpoint, move || {
        let _ = ready.send(());
        stage.wait();
    });
    // A configuration message wakes an idle IO worker.
    cluster
        .mut_rfstore_config_manager(STORE_ID)
        .unwrap()
        .dispatch(
            [(
                "io_worker_min_write_duration".to_owned(),
                ConfigValue::Duration(std::time::Duration::ZERO),
            )]
            .into(),
        )
        .unwrap();
    paused.recv_timeout(TIMEOUT).unwrap();
    stage_guard
}

fn wait_for_io_submission(router: &RaftRouter, region_id: u64) {
    // The main worker answers Store messages between batches, after joining
    // auxiliary workers. Once the in-memory update is visible, this response
    // acknowledges that the corresponding batch has been sent to IO.
    let (tx, rx) = mpsc::channel();
    router.send_store_msg(StoreMsg::GetRegionById {
        region_id,
        callback: Box::new(move |region| tx.send(region).unwrap()),
    });
    assert_eq!(rx.recv_timeout(TIMEOUT).unwrap().unwrap().id, region_id);
}

fn row_key(ks: u32) -> Vec<u8> {
    [ApiV2::get_txn_keyspace_prefix(ks).as_slice(), b"row"].concat()
}

fn force_switch(router: &RaftRouter, region_id: u64) {
    router.send_casual_msg(
        region_id,
        CasualMessage::ForceSwitchMemTable {
            current_size: 1,
            callback: Callback::None,
        },
    );
}

fn put_version(
    router: &RaftRouter,
    region: &metapb::Region,
    key: &[u8],
    value: &[u8],
    ts: u64,
    extra_status: bool,
) -> mpsc::Receiver<kvproto::raft_cmdpb::RaftCmdResponse> {
    use rfstore::store::{CustomBuilder, ProposalRouter, RaftCommand};
    let mut builder = CustomBuilder::new();
    builder.set_type(CustomRaftLogType::OnePc);
    builder.append_one_pc(key, value, false, false, ts - 1, ts);
    if extra_status {
        builder.append_one_pc(key, &[], true, false, ts - 1, ts);
    }
    let mut req = test_rfstore::new_write_request(
        region.id,
        region.get_region_epoch().clone(),
        builder.build(),
    );
    req.mut_header().set_peer(region.get_peers()[0].clone());
    let (tx, rx) = mpsc::channel();
    let cb = Callback::write(Box::new(move |resp| {
        let _ = tx.send(resp.response);
    }));
    ProposalRouter::send(
        router,
        RaftCommand::new_inline_mvcc(req, Default::default(), cb),
    );
    rx
}

#[test]
fn test_independent_memtable_switch_recovers_overtaking_victim() {
    check_memtable_switch_recovery(true);
}

#[test]
fn test_memtable_switch_is_marked_and_recovers_with_fairness_disabled() {
    check_memtable_switch_recovery(false);
}

fn check_memtable_switch_recovery(fairness_enabled: bool) {
    let mut cluster = maintenance_cluster(1);
    cluster.cfg.raft_store.io_worker_keyspace_fairness = fairness_enabled;
    start_two_keyspaces(&mut cluster);
    let offender = keyspace_region(&cluster, 42);
    let victim = keyspace_region(&cluster, 44);
    let (offender_peer, victim_peer) = (offender.peers[0].id, victim.peers[0].id);
    let (offender_key, victim_key) = (row_key(42), row_key(44));
    let raft = cluster.get_raft_engine(STORE_ID);
    let router = cluster.sim.rl().get_router(STORE_ID).unwrap();
    let put = |region: &metapb::Region, key: &[u8], value: &[u8], ts| {
        put_version(&router, region, key, value, ts, false)
    };
    let before = vec![b'o'; 256 * 1024];
    must_write(put(&victim, &victim_key, b"v-before", 10));
    // Charge the offender first so an eligible victim can overtake it.
    must_write(put(&offender, &offender_key, &before, 10));

    let pauses = Pauses {
        flush: Arc::default(),
        io: Arc::default(),
    };
    let stage_guard = pause_io(&mut cluster, pauses.flush.clone());
    let switch_idx = raft.get_peer_stats(offender_peer).last_idx + 1;
    let victim_idx = raft.get_peer_stats(victim_peer).last_idx + 1;
    force_switch(&router, offender.id);
    wait_until(
        || raft.get_raft_entry(offender_peer, switch_idx).is_some(),
        "offender switch staged",
    );
    assert_eq!(
        raft.get_raft_entry(offender_peer, switch_idx)
            .unwrap()
            .context
            .as_ref(),
        &[0x40]
    );
    let _victim = put(&victim, &victim_key, b"v-after", 30);
    wait_until(
        || raft.get_raft_entry(victim_peer, victim_idx).is_some(),
        "victim queued after switch",
    );
    let _offender = put(&offender, &offender_key, b"o-after", 30);
    wait_until(
        || raft.get_raft_entry(offender_peer, switch_idx + 1).is_some(),
        "offender version queued after switch",
    );

    // With fairness off, recover with both versions around the durable switch.
    // With fairness on, stop at the first write and prove the victim overtook it.
    let offender_end = if fairness_enabled {
        switch_idx - 1
    } else {
        switch_idx + 1
    };
    let offender_prefix = wal_prefix(&raft, offender_peer, offender_end);
    let victim_prefix = wal_prefix(&raft, victim_peer, victim_idx);
    let (images, guard, captured) =
        capture_crash_images(&cluster, pauses.io.clone(), move |disk| {
            let off = disk.get_peer_stats(offender_peer).last_idx;
            let vic = disk.get_peer_stats(victim_peer).last_idx;
            let reached_cut = if fairness_enabled {
                off >= switch_idx || vic >= victim_idx
            } else {
                off >= offender_end && vic >= victim_idx
            };
            reached_cut.then_some((off, vic))
        });
    pauses.flush.release();
    let ends = captured.recv_timeout(TIMEOUT).unwrap();
    pauses.io.release();
    drop(guard);
    drop(stage_guard);
    assert_eq!(ends, (offender_end, victim_idx));
    cluster.stop_node(STORE_ID);

    let image = Arc::try_unwrap(images.after).unwrap();
    let _old_dir = cluster.engine_dirs.insert(STORE_ID, image);
    cluster.run_node(STORE_ID).unwrap();
    let reopened = cluster.get_raft_engine(STORE_ID);
    assert_eq!(
        wal_prefix(&reopened, offender_peer, offender_end),
        offender_prefix
    );
    assert_eq!(
        wal_prefix(&reopened, victim_peer, victim_idx),
        victim_prefix
    );
    let engine = cluster.get_engine(STORE_ID);
    let offender_after = if fairness_enabled {
        before.as_slice()
    } else {
        b"o-after"
    };
    for (region, key, first, second) in [
        (&offender, &offender_key, before.as_slice(), offender_after),
        (
            &victim,
            &victim_key,
            b"v-before".as_slice(),
            b"v-after".as_slice(),
        ),
    ] {
        // The durable suffix may need the single voter to commit after restart.
        wait_until(
            || {
                engine.get_snap_access(region.id).is_some_and(|snap| {
                    snap.get(kvengine::WRITE_CF, key, 30).unwrap().get_value() == second
                })
            },
            "recovered latest version",
        );
        let snap = engine.get_snap_access(region.id).unwrap();
        assert_eq!(
            snap.get(kvengine::WRITE_CF, key, 10).unwrap().get_value(),
            first
        );
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Maintenance {
    Flush,
    RowCompaction,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MaintenanceCut {
    FairnessOff,
    AppendDurable,
    ManifestDurable,
}

// Include file placement as well as identity so a move cannot pass as a
// rewrite.
fn row_files(snap: &kvenginepb::Snapshot) -> BTreeSet<(u64, i32, u32)> {
    snap.get_l0_creates()
        .iter()
        .map(|f| (f.id, -1, 0))
        .chain(
            snap.get_table_creates()
                .iter()
                .map(|f| (f.id, f.cf, f.level)),
        )
        .collect()
}

fn wal_prefix(engine: &rfengine::RfEngine, peer: u64, end: u64) -> Vec<raft::eraftpb::Entry> {
    (engine.get_peer_stats(peer).first_idx..=end)
        .map(|index| engine.get_raft_entry(peer, index).unwrap())
        .collect()
}

fn truncated_prefix(raft: &rfengine::RfEngine, peer: u64) -> Option<(u64, u64)> {
    rfstore::store::load_raft_truncated_state(raft, peer).map(|s| (s.get_index(), s.get_term()))
}

fn must_write(rx: mpsc::Receiver<kvproto::raft_cmdpb::RaftCmdResponse>) {
    let resp = rx.recv_timeout(TIMEOUT).unwrap();
    assert!(!resp.get_header().has_error(), "{:?}", resp);
}

type RowValues = Vec<(Vec<u8>, Vec<u8>)>;

fn prepare_maintenance(
    op: Maintenance,
    router: &RaftRouter,
    offender: &metapb::Region,
    raft: &rfengine::RfEngine,
    publish: Arc<Pause>,
) -> (FailpointGuard, RowValues) {
    let offender_peer = offender.peers[0].id;
    // Start from a nonempty, recoverable manifest on both sides of the cut.
    let seed = [row_key(42), b"seed".to_vec()].concat();
    let mut rows = vec![(seed.clone(), b"first SST".to_vec())];
    must_write(put_version(
        router,
        offender,
        &seed,
        b"first SST",
        20,
        op == Maintenance::RowCompaction,
    ));
    force_switch(router, offender.id);
    wait_until(
        || {
            !load_raft_engine_meta(raft, offender_peer)
                .unwrap()
                .get_snapshot()
                .get_l0_creates()
                .is_empty()
        },
        "durable seed L0",
    );

    // Hold publication after the real files have been built. The Store and
    // its IO worker are still free to persist the prerequisite switches.
    let (sent, received) = mpsc::channel();
    let fp = match op {
        Maintenance::Flush => "rfstore_before_publish_flush",
        Maintenance::RowCompaction => "rfstore_before_publish_row_compaction",
    };
    let hold_result = FailpointGuard::new().cfg_callback(fp, move || {
        let _ = sent.send(());
        publish.wait();
    });
    for generation in 0..16u8 {
        let mut k = row_key(42);
        k.push(generation);
        let value = vec![generation; 64 * 1024];
        // The extra CF forces a physical SST rewrite instead of an L0 move-down.
        must_write(put_version(
            router,
            offender,
            &k,
            &value,
            20,
            op == Maintenance::RowCompaction,
        ));
        rows.push((k, value));
        let prev = load_raft_engine_meta(raft, offender_peer).unwrap();
        force_switch(router, offender.id);
        if op == Maintenance::Flush {
            received.recv_timeout(TIMEOUT).unwrap();
            break;
        }
        wait_until(
            || {
                load_raft_engine_meta(raft, offender_peer)
                    .unwrap()
                    .get_snapshot()
                    .data_sequence
                    > prev.get_snapshot().data_sequence
            },
            "ordinary flush of compaction inputs",
        );
        if received.recv_timeout(Duration::from_millis(120)).is_ok() {
            break;
        }
        assert!(generation < 15, "no size-driven row compaction");
    }
    (hold_result, rows)
}

fn pause_after_maintenance_setup(
    cluster: &mut Cluster<NodeCluster>,
    router: &RaftRouter,
    offender: &metapb::Region,
    victim_peer: u64,
    pause: Arc<Pause>,
) -> (kvenginepb::ChangeSet, Option<(u64, u64)>) {
    const FAIR_REJOIN_CREDIT: usize = 1024 * 1024;

    let raft = cluster.get_raft_engine(STORE_ID);
    let leader = &offender.peers[0];
    let leader_raft = cluster.get_raft_engine(leader.store_id);
    let offender_peer = offender
        .peers
        .iter()
        .find(|p| p.store_id == STORE_ID)
        .unwrap()
        .id;
    let setup_seq = load_raft_engine_meta(&leader_raft, leader.id)
        .unwrap()
        .sequence;
    let victim_index = raft.get_peer_stats(victim_peer).last_idx;
    // Inspect a stable WAL image even if the manifest was persisted before
    // this check started. Release IO between checks so a pending save can run.
    wait_until(
        || {
            let stage = Arc::new(Pause::default());
            tikv_util::defer!(stage.release());
            let _guard = pause_io(cluster, stage.clone());
            let image = TempDir::new().unwrap();
            copy_raft_image(
                cluster.engine_dirs[&STORE_ID].path(),
                image.path(),
                &cluster.cfg.rfengine,
            )
            .unwrap();
            let disk = open_raft_image(image.path(), cluster.cfg.rfengine.clone());
            let ready = load_raft_engine_meta(&disk, offender_peer)
                .is_some_and(|manifest| manifest.sequence == setup_seq);
            disk.stop_worker(false);
            ready
        },
        "Store 1 setup manifest durable before offender precharge",
    );

    let charge_index = leader_raft.get_peer_stats(leader.id).last_idx + 1;
    let charge_hook =
        format!("rfstore_fair_charge_over_rejoin_lag_{STORE_ID}_42_{offender_peer}_{charge_index}");
    let (sent, charged) = mpsc::channel();
    fail::cfg_callback(charge_hook.clone(), move || {
        let _ = sent.send(());
    })
    .unwrap();
    tikv_util::defer!(fail::remove(&charge_hook));
    let (_images, guard, captured) = capture_crash_images(cluster, pause, move |disk| {
        let manifest = load_raft_engine_meta(disk, offender_peer)?;
        let charge = disk.get_raft_entry(offender_peer, charge_index)?;
        (manifest.sequence == setup_seq
            && disk.get_peer_stats(victim_peer).last_idx >= victim_index)
            .then(|| {
                (
                    manifest,
                    truncated_prefix(disk, offender_peer),
                    charge.context,
                    charge.data.len(),
                )
            })
    });

    // An idle keyspace can start at most one rejoin credit behind the maximum.
    // A larger fair write puts the offender above the victim before both queue.
    let key = [row_key(42).as_slice(), b"charge"].concat();
    must_write(put_version(
        router,
        offender,
        &key,
        &vec![b'c'; 2 * FAIR_REJOIN_CREDIT],
        25,
        false,
    ));
    let (manifest, truncated, context, bytes) = captured.recv_timeout(TIMEOUT).unwrap();
    drop(guard);
    assert_eq!(context.as_ref(), &[0x20]);
    assert!(bytes > FAIR_REJOIN_CREDIT);
    charged
        .try_recv()
        .expect("Store 1 must charge KS42 above the rejoin credit before persisting the precharge");
    (manifest, truncated)
}

fn check_maintenance_crash(
    op: Maintenance,
    cut: MaintenanceCut,
    meta_diff: bool,
    ack_before_local_persist: bool,
) {
    let mut cluster = maintenance_cluster(if ack_before_local_persist { 3 } else { 1 });
    let cfg = &cluster.cfg.raft_store;
    let normal_election_ticks = (
        cfg.raft_election_timeout_ticks,
        cfg.raft_min_election_timeout_ticks,
        cfg.raft_max_election_timeout_ticks,
    );
    if ack_before_local_persist {
        // Filtering campaigns alone cannot stop the leader's CheckQuorum tick.
        cluster.cfg.raft_store.raft_election_timeout_ticks = MAINTENANCE_ELECTION_TICKS;
        cluster.cfg.raft_store.max_apply_unpersisted_log_limit =
            rfstore::store::Config::default().max_apply_unpersisted_log_limit;
        assert_eq!(
            cluster.cfg.raft_store.max_apply_unpersisted_log_limit,
            16_384
        );
        cluster.cfg.raft_store.store_io_notify_capacity = 0;
    }
    cluster.cfg.raft_store.enable_kv_engine_meta_diff = meta_diff;
    let fairness_enabled = cut != MaintenanceCut::FairnessOff;
    cluster.cfg.raft_store.io_worker_keyspace_fairness = fairness_enabled;
    start_two_keyspaces(&mut cluster);
    let mut offender = keyspace_region(&cluster, 42);
    let mut victim = keyspace_region(&cluster, 44);
    if ack_before_local_persist {
        // Keep both leaders on Store 1 during the paused-IO phase. The
        // followers can still vote for Store 1 and acknowledge replication.
        for store in cluster
            .get_node_ids()
            .into_iter()
            .filter(|&id| id != STORE_ID)
        {
            for region in [&offender, &victim] {
                cluster.add_send_filter_on_node(
                    store,
                    Box::new(
                        RegionPacketFilter::new(region.id, store)
                            .direction(Direction::Send)
                            .msg_type(MessageType::MsgRequestPreVote)
                            .msg_type(MessageType::MsgRequestVote),
                    ),
                );
            }
        }
        transfer_leader_to_store(&mut cluster, &mut offender, STORE_ID);
        transfer_leader_to_store(&mut cluster, &mut victim, STORE_ID);
    }
    let offender_peer = offender.peers[0].id;
    let victim_peer = victim.peers[0].id;
    let raft = cluster.get_raft_engine(STORE_ID);
    let router = cluster.sim.rl().get_router(STORE_ID).unwrap();
    let vk = row_key(44);
    must_write(put_version(&router, &victim, &vk, b"before", 10, false));

    let publish = Arc::new(Pause::default());
    let pauses = Pauses {
        flush: Arc::default(),
        io: Arc::default(),
    };
    tikv_util::defer!(publish.release());
    let (hold_result, rows) = prepare_maintenance(op, &router, &offender, &raft, publish.clone());
    let (old, old_trunc) = if ack_before_local_persist {
        pause_after_maintenance_setup(
            &mut cluster,
            &router,
            &offender,
            victim_peer,
            pauses.flush.clone(),
        )
    } else {
        (
            load_raft_engine_meta(&raft, offender_peer).unwrap(),
            truncated_prefix(&raft, offender_peer),
        )
    };
    assert!(!old.has_parent() && !raft.has_dependents(offender.id));
    let old_files = row_files(old.get_snapshot());
    assert!(!old_files.is_empty());
    let mut new_files = old_files.clone();
    let maintenance_idx = raft.get_peer_stats(offender_peer).last_idx + 1;
    let victim_idx = raft.get_peer_stats(victim_peer).last_idx + 1;
    let writer_guard =
        (!ack_before_local_persist).then(|| pause_io(&mut cluster, pauses.flush.clone()));
    publish.release();
    wait_until(
        || {
            raft.get_raft_entry(offender_peer, maintenance_idx)
                .is_some()
        },
        "maintenance append queued",
    );
    let entry = raft.get_raft_entry(offender_peer, maintenance_idx).unwrap();
    assert_eq!(entry.context.as_ref(), &[0x08]);
    let cmd = rfstore::store::get_preprocess_cmd(&entry).unwrap();
    let cs = protobuf::parse_from_bytes::<kvenginepb::ChangeSet>(
        &cmd.get_custom_request().get_data()[2..],
    )
    .unwrap();
    let old_seq = old.get_snapshot().data_sequence;
    let new_seq = match op {
        Maintenance::Flush => {
            assert!(cs.has_flush() && !cs.has_initial_flush());
            let f = cs.get_flush();
            for l0 in f.get_l0_creates().iter().chain(f.l0_create.as_ref()) {
                assert!(new_files.insert((l0.id, -1, 0)));
            }
            let seq = f.version - old.get_snapshot().base_version;
            assert!(seq > old_seq);
            seq
        }
        Maintenance::RowCompaction => {
            let c = cs.get_compaction();
            assert!(!c.size_driven_rewrite && !c.table_creates.is_empty());
            for id in c.top_deletes.iter().chain(&c.bottom_deletes) {
                assert!(new_files.iter().any(|f| f.0 == *id));
                new_files.retain(|f| f.0 != *id);
            }
            for t in c.get_table_creates() {
                assert!(new_files.insert((t.id, t.cf, t.level)));
            }
            old_seq
        }
    };
    assert_ne!(new_files, old_files);

    let victim_write = put_version(&router, &victim, &vk, b"after", 30, false);
    wait_until(
        || raft.get_raft_entry(victim_peer, victim_idx).is_some(),
        "victim append queued second",
    );
    // An independent write behind maintenance must remain in the offender stream.
    let offender_key = row_key(42);
    let offender_write = put_version(&router, &offender, &offender_key, b"later", 40, false);
    wait_until(
        || {
            raft.get_raft_entry(offender_peer, maintenance_idx + 1)
                .is_some()
        },
        "same-peer suffix queued",
    );
    if ack_before_local_persist {
        // The two followers must commit both writes while the leader's IO worker
        // is still paused. Check its physical WAL before allowing it to persist.
        must_write(victim_write);
        must_write(offender_write);
        wait_for_io_submission(&router, offender.id);
        let image = TempDir::new().unwrap();
        copy_raft_image(
            cluster.engine_dirs[&STORE_ID].path(),
            image.path(),
            &cluster.cfg.rfengine,
        )
        .unwrap();
        let disk = open_raft_image(image.path(), cluster.cfg.rfengine.clone());
        assert!(disk.get_peer_stats(victim_peer).last_idx < victim_idx);
        assert!(disk.get_peer_stats(offender_peer).last_idx < maintenance_idx);
        disk.stop_worker(false);
    }
    let offender_prefix = wal_prefix(&raft, offender_peer, maintenance_idx - 1);
    let victim_prefix = wal_prefix(&raft, victim_peer, victim_idx);
    let first = AtomicBool::new(true);
    let (images, capture_guard, captured) =
        capture_crash_images(&cluster, pauses.io.clone(), move |disk| {
            let off = disk.get_peer_stats(offender_peer).last_idx;
            let vic = disk.get_peer_stats(victim_peer).last_idx;
            if off < maintenance_idx && vic < victim_idx {
                return None;
            }
            // Both FIFO and fair IO must end the first batch at maintenance.
            let correct_order = off == maintenance_idx && vic < victim_idx;
            if first.swap(false, Ordering::Relaxed) && !correct_order {
                return Some((false, off, vic));
            }
            let md = load_raft_engine_meta(disk, offender_peer).unwrap();
            (cut != MaintenanceCut::ManifestDurable
                || (md.sequence == maintenance_idx && vic == victim_idx))
                .then_some((true, off, vic))
        });
    pauses.flush.release();
    let (correct_order, off, vic) = captured.recv_timeout(TIMEOUT).unwrap();
    pauses.io.release();
    drop(capture_guard);
    drop(writer_guard);
    drop(hold_result);
    assert!(
        correct_order,
        "{:?} {:?}: disk ends ({}, {}), target ({}, {})",
        op, cut, off, vic, maintenance_idx, victim_idx
    );
    cluster.stop_node(STORE_ID);
    let followers = cluster.get_node_ids();
    if ack_before_local_persist {
        cluster.clear_send_filters();
        for &store in &followers {
            cluster.stop_node(store);
        }
        let cfg = &mut cluster.cfg.raft_store;
        (
            cfg.raft_election_timeout_ticks,
            cfg.raft_min_election_timeout_ticks,
            cfg.raft_max_election_timeout_ticks,
        ) = normal_election_ticks;
    }

    // Inspect the physical prefix before starting background workers. Recovery
    // may legitimately publish a replacement flush for the same memtable.
    let image = Arc::try_unwrap(images.after).unwrap();
    let disk = open_raft_image(image.path(), cluster.cfg.rfengine.clone());
    // A later cut includes the manifest and the following victim append.
    // A persisted append does not yet imply a committed manifest.
    let installed = cut == MaintenanceCut::ManifestDurable;
    let victim_end = victim_idx - u64::from(!installed);
    assert_eq!(disk.get_peer_stats(victim_peer).last_idx, victim_end);
    assert_eq!(
        wal_prefix(&disk, victim_peer, victim_end),
        victim_prefix[..victim_prefix.len() - usize::from(!installed)]
    );
    assert_eq!(
        wal_prefix(&disk, offender_peer, maintenance_idx - 1),
        offender_prefix
    );
    assert_eq!(
        disk.get_raft_entry(offender_peer, maintenance_idx).as_ref(),
        Some(&entry)
    );
    let manifest = load_raft_engine_meta(&disk, offender_peer).unwrap();
    let snap = manifest.get_snapshot();
    let expected_files = if installed { &new_files } else { &old_files };
    assert_eq!(&row_files(snap), expected_files);
    assert_eq!(
        snap.data_sequence,
        if installed { new_seq } else { old_seq }
    );
    let old_term =
        kvengine::get_shard_property(kvengine::TERM_KEY, old.get_snapshot().get_properties());
    let flush_term =
        kvengine::get_shard_property(kvengine::TERM_KEY, cs.get_flush().get_properties());
    assert_eq!(
        kvengine::get_shard_property(kvengine::TERM_KEY, snap.get_properties()),
        if installed {
            flush_term.or(old_term)
        } else {
            old_term
        }
    );
    assert_eq!(truncated_prefix(&disk, offender_peer), old_trunc);
    if let Some((idx, _)) = old_trunc {
        assert!(idx <= snap.data_sequence);
    }
    let dfs = cluster.get_engine(STORE_ID).get_dfs();
    for &(id, ..) in expected_files {
        let opts = kvengine::dfs::Options::default().with_shard(offender.id, manifest.shard_ver);
        assert!(
            !dfs.get_runtime()
                .block_on(dfs.read_file(id, opts))
                .unwrap()
                .is_empty(),
            "unreadable SST {}",
            id
        );
    }
    disk.stop_worker(false);
    drop(disk);

    // Boot the complete node from exactly that cut and read a key in each
    // flushed generation, checking the victim against the captured prefix.
    let _old_dir = cluster.engine_dirs.insert(STORE_ID, image);
    if installed && op == Maintenance::Flush {
        cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(100);
    }
    cluster.run_node(STORE_ID).unwrap();
    for store in followers {
        cluster.run_node(store).unwrap();
    }
    let eng = cluster.get_engine(STORE_ID);
    // A quorum-acknowledged victim write must also survive a leader cut
    // before the local victim append. The followers supply the missing tail.
    let expected = if installed || ack_before_local_persist {
        &b"after"[..]
    } else {
        b"before"
    };
    wait_until(
        || {
            eng.get_snap_access(victim.id).is_some_and(|s| {
                s.get(kvengine::WRITE_CF, &vk, 30).unwrap().get_value() == expected
            })
        },
        "victim recovery",
    );
    if ack_before_local_persist {
        wait_until(
            || {
                eng.get_snap_access(offender.id).is_some_and(|s| {
                    s.get(kvengine::WRITE_CF, &offender_key, 40)
                        .unwrap()
                        .get_value()
                        == b"later"
                })
            },
            "acknowledged offender write after quorum catch-up",
        );
    }
    if installed && op == Maintenance::Flush {
        let reopened = cluster.get_raft_engine(STORE_ID);
        wait_until(
            || {
                truncated_prefix(&reopened, offender_peer).is_some_and(|(idx, _)| {
                    idx >= new_seq
                        && idx
                            <= load_raft_engine_meta(&reopened, offender_peer)
                                .unwrap()
                                .get_snapshot()
                                .data_sequence
                })
            },
            "log GC to reach the recovered flush frontier",
        );
    }
    let vs = eng.get_snap_access(victim.id).unwrap();
    assert_eq!(
        vs.get(kvengine::WRITE_CF, &vk, 10).unwrap().get_value(),
        b"before"
    );
    let os = eng.get_snap_access(offender.id).unwrap();
    for (key, val) in rows {
        assert_eq!(
            os.get(kvengine::WRITE_CF, &key, 20).unwrap().get_value(),
            val.as_slice()
        );
    }
}

fn check_maintenance_controls(op: Maintenance) {
    check_maintenance_crash(op, MaintenanceCut::FairnessOff, true, false);
    for meta_diff in [false, true] {
        check_maintenance_crash(op, MaintenanceCut::AppendDurable, meta_diff, false);
        check_maintenance_crash(op, MaintenanceCut::ManifestDurable, meta_diff, false);
    }
}

#[test]
fn test_flush_barrier_precedes_victim_on_disk_and_reopen() {
    check_maintenance_controls(Maintenance::Flush);
}

#[test]
fn test_row_compaction_barrier_precedes_victim_on_disk_and_reopen() {
    check_maintenance_controls(Maintenance::RowCompaction);
}

#[test]
fn test_maintenance_recovers_writes_acknowledged_before_leader_persist() {
    for op in [Maintenance::Flush, Maintenance::RowCompaction] {
        for cut in [
            MaintenanceCut::AppendDurable,
            MaintenanceCut::ManifestDurable,
        ] {
            check_maintenance_crash(op, cut, true, true);
        }
    }
}

// Hold the maintenance commit on the inspected follower. The compatibility
// case simulates a pre-upgrade sender by replacing only the context byte.
struct HoldMaintenanceCommit {
    legacy_marker: bool,
    region_id: u64,
    index: u64,
}

impl Filter for HoldMaintenanceCommit {
    fn before(&self, messages: &mut Vec<RaftMessage>) -> rfstore::Result<()> {
        for message in messages {
            if message.region_id != self.region_id {
                continue;
            }
            let msg = message.mut_message();
            if !matches!(
                msg.get_msg_type(),
                MessageType::MsgAppend | MessageType::MsgHeartbeat
            ) {
                continue;
            }
            if self.legacy_marker {
                for entry in msg.mut_entries().iter_mut() {
                    if entry.index == self.index {
                        assert_eq!(entry.context.as_ref(), &[0x08]);
                        entry.context = vec![0x88].into();
                    }
                }
            }
            if msg.commit >= self.index {
                msg.set_commit(self.index - 1);
            }
        }
        Ok(())
    }
}

fn check_follower_maintenance_commit(
    op: Maintenance,
    acquire_recovery_edge: bool,
    legacy_marker: bool,
) {
    const LEADER_STORE: u64 = 2;
    let mut cluster = maintenance_cluster(3);
    cluster.cfg.raft_store.raft_election_timeout_ticks = MAINTENANCE_ELECTION_TICKS;
    // Both submissions must fit in a single lookahead while each persists in
    // its own WAL batch. The fixture uses only a few writes while IO is paused.
    cluster.cfg.raft_store.store_io_notify_capacity = 0;
    start_two_keyspaces(&mut cluster);
    let mut offender = keyspace_region(&cluster, 42);
    let mut victim = keyspace_region(&cluster, 44);
    transfer_leader_to_store(&mut cluster, &mut offender, LEADER_STORE);
    transfer_leader_to_store(&mut cluster, &mut victim, STORE_ID);
    let follower_peer = offender
        .peers
        .iter()
        .find(|p| p.store_id == STORE_ID)
        .unwrap()
        .id;
    let victim_peer = victim.peers[0].id;
    let raft = cluster.get_raft_engine(STORE_ID);
    let leader_raft = cluster.get_raft_engine(LEADER_STORE);
    let victim_router = cluster.sim.rl().get_router(STORE_ID).unwrap();
    let leader_router = cluster.sim.rl().get_router(LEADER_STORE).unwrap();
    let victim_key = row_key(44);
    // Give KS44 prior scheduling debt in both recovery-edge variants.
    must_write(put_version(
        &victim_router,
        &victim,
        &victim_key,
        &vec![b'v'; 2 * 1024 * 1024],
        10,
        false,
    ));

    // Build real SSTs on the leader. Let the follower append the maintenance log
    // without applying its ChangeSet, then take a physical WAL cut.
    let publish = Arc::new(Pause::default());
    tikv_util::defer!(publish.release());
    let (publish_guard, _) =
        prepare_maintenance(op, &leader_router, &offender, &leader_raft, publish.clone());
    let setup_pause = Arc::new(Pause::default());
    tikv_util::defer!(setup_pause.release());
    pause_after_maintenance_setup(
        &mut cluster,
        &leader_router,
        &offender,
        victim_peer,
        setup_pause.clone(),
    );
    setup_pause.release();
    let maintenance_index = leader_raft.get_peer_stats(offender.peers[0].id).last_idx + 1;
    cluster.add_recv_filter_on_node(
        STORE_ID,
        Box::new(HoldMaintenanceCommit {
            legacy_marker,
            region_id: offender.id,
            index: maintenance_index,
        }),
    );
    let append_pause = Arc::new(Pause::default());
    tikv_util::defer!(append_pause.release());
    let (_images, append_guard, appended) =
        capture_crash_images(&cluster, append_pause.clone(), move |disk| {
            disk.get_raft_entry(follower_peer, maintenance_index)
                .map(|entry| {
                    let manifest = load_raft_engine_meta(disk, follower_peer).unwrap();
                    (entry, manifest)
                })
        });
    publish.release();
    let (entry, old_manifest) = appended.recv_timeout(TIMEOUT).unwrap();
    append_pause.release();
    drop(append_guard);
    drop(publish_guard);
    assert_eq!(
        entry.context.as_ref(),
        &[if legacy_marker { 0x88 } else { 0x08 }]
    );
    assert!(old_manifest.sequence < entry.index);

    // Model an edge discovered locally after append and before the commit.
    assert!(!raft.has_dependents(offender.id));
    if acquire_recovery_edge {
        assert!(raft.add_dependent(rfengine::SplitDependency::new(
            offender.id,
            victim.id,
            offender.get_region_epoch().version
        )));
    }
    let pauses = Pauses {
        flush: Arc::default(),
        io: Arc::default(),
    };
    let writer_guard = pause_io_at(
        &mut cluster,
        "rfstore_before_io_fair_lookahead_on_store_1",
        pauses.flush.clone(),
    );
    drop(writer_guard);
    cluster.clear_recv_filter_on_node(STORE_ID);
    wait_until(
        || {
            load_raft_engine_meta(&raft, follower_peer)
                .unwrap()
                .sequence
                == maintenance_index
        },
        "follower commit-only manifest staged",
    );
    wait_for_io_submission(&victim_router, offender.id);
    let new_manifest = load_raft_engine_meta(&raft, follower_peer).unwrap();
    assert_ne!(
        row_files(old_manifest.get_snapshot()),
        row_files(new_manifest.get_snapshot())
    );

    let victim_index = raft.get_peer_stats(victim_peer).last_idx + 1;
    let victim_commit_ts = 30;
    let _response = put_version(
        &victim_router,
        &victim,
        &victim_key,
        b"after",
        victim_commit_ts,
        false,
    );
    wait_until(
        || raft.get_raft_entry(victim_peer, victim_index).is_some(),
        "victim append staged after follower commit",
    );
    wait_for_io_submission(&victim_router, victim.id);
    let follower_prefix = wal_prefix(&raft, follower_peer, maintenance_index);
    let victim_prefix = wal_prefix(&raft, victim_peer, victim_index);

    // An unmarked write would bring its own barrier into the comparison.
    let victim_entry = victim_prefix.last().unwrap();
    assert_eq!(
        victim_entry.context.as_ref(),
        &[0x20],
        "staged victim entry {victim_index} must allow independent persistence"
    );
    let request = protobuf::parse_from_bytes::<RaftCmdRequest>(&victim_entry.data).unwrap();
    let log = get_custom_log(&request).unwrap();
    assert_eq!(log.get_type(), CustomRaftLogType::OnePc);
    let mut matches_victim = false;
    log.iterate_one_pc(|key, _, is_extra, _, _, commit_ts| {
        matches_victim |=
            !is_extra && key == victim_key.as_slice() && commit_ts == victim_commit_ts;
    });
    assert!(
        matches_victim,
        "staged entry {} is missing the victim write at commit ts {}",
        victim_index, victim_commit_ts
    );

    let (_images, cut_guard, captured) =
        capture_crash_images(&cluster, pauses.io.clone(), move |disk| {
            let manifest = load_raft_engine_meta(disk, follower_peer).unwrap();
            let victim_end = disk.get_peer_stats(victim_peer).last_idx;
            (victim_end >= victim_index || manifest.sequence == maintenance_index).then(|| {
                (
                    manifest,
                    wal_prefix(disk, follower_peer, maintenance_index),
                    wal_prefix(disk, victim_peer, victim_end),
                )
            })
        });

    // Compare data read from the first durable WAL cut. The capture callback
    // opened that copy already, so there is no second reopen on the test thread.
    pauses.flush.release();
    let (manifest, durable_follower, durable_victim) = captured.recv_timeout(TIMEOUT).unwrap();
    pauses.io.release();
    drop(cut_guard);
    assert_eq!(durable_follower, follower_prefix);
    assert_eq!(
        durable_victim,
        victim_prefix[..victim_prefix.len() - 1],
        "{op:?}, recovery edge {acquire_recovery_edge}"
    );
    assert_eq!(manifest.sequence, new_manifest.sequence);
    let (actual, expected) = (manifest.get_snapshot(), new_manifest.get_snapshot());
    assert_eq!(actual.data_sequence, expected.data_sequence);
    assert_eq!(row_files(actual), row_files(expected));
}

#[test]
fn test_follower_commit_only_manifest_fences_victim_with_or_without_recovery_edge() {
    for op in [Maintenance::Flush, Maintenance::RowCompaction] {
        for acquire_recovery_edge in [false, true] {
            check_follower_maintenance_commit(op, acquire_recovery_edge, false);
        }
    }
}

#[test]
fn test_legacy_maintenance_marker_fences_follower_manifest() {
    // No recovery edge or other independent reason may mask a missing fence.
    for op in [Maintenance::Flush, Maintenance::RowCompaction] {
        check_follower_maintenance_commit(op, false, true);
    }
}

#[test]
fn test_async_write_origin_survives_proposal_and_persist() {
    use test_cloud_server::{ServerCluster, alloc_node_id_vec};
    use tikv_kv::{Engine, Modify, WriteData};
    use txn_types::ReqType;

    let nodes = alloc_node_id_vec(1);
    let id = nodes[0];
    let cluster = ServerCluster::new(nodes, |_, cfg| {
        cfg.raft_store.io_worker_keyspace_fairness = true;
        cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    client.put_kv(0..1, super::i_to_key, super::i_to_val);
    let key = super::i_to_key(0);
    let region = client.get_region_by_key(&key);
    let ctx = client.new_rpc_ctx(region.id, &key).unwrap();
    let peer = ctx.get_peer().id;
    let kv = cluster.get_raft_kv(id).unwrap();
    let raft = cluster.get_rfengine(id);
    let write = |flashback| {
        let start = raft.get_last_index(peer).unwrap();
        let mut data = WriteData::from_modifies(vec![Modify::DeleteLock(Key::from_raw(&key))]);
        data.set_req_type(ReqType::ResolveLock);
        data.extra.for_flashback = flashback;
        kv.write(&ctx, data).unwrap();
        let mut logs = (start + 1..=raft.get_last_index(peer).unwrap()).filter_map(|index| {
            let entry = raft.get_raft_entry(peer, index).unwrap();
            let req = protobuf::parse_from_bytes::<RaftCmdRequest>(&entry.data).ok()?;
            let log = get_custom_log(&req)?;
            (log.get_type() == CustomRaftLogType::ResolveLock).then(|| {
                (
                    req.get_custom_request().get_data().to_vec(),
                    entry.context.to_vec(),
                )
            })
        });
        let log = logs.next().expect("missing ResolveLock WAL record");
        assert!(logs.next().is_none());
        log
    };
    let ordinary = write(false);
    let flashback = write(true);
    assert_eq!(ordinary.0, flashback.0);
    assert_eq!(ordinary.1, [0x20]);
    assert!(flashback.1.is_empty() || flashback.1 == [0]);
}

#[rstest::rstest]
fn test_keyspace_name_reuse_after_destroy_and_restart(#[values(false, true)] fair: bool) {
    use test_cloud_server::{ServerCluster, alloc_node_id_vec, oss::prepare_dfs};
    let (_objects, _server, dfs) = prepare_dfs("raft-io-name-reuse");
    let nodes = alloc_node_id_vec(3);
    let configure = move |_: u16, cfg: &mut tikv::config::TikvConfig| {
        cfg.dfs = dfs.clone();
        cfg.raft_store.io_worker_keyspace_fairness = fair;
        cfg.kvengine.max_del_range_delay = ReadableDuration::millis(100);
    };
    let mut cluster = ServerCluster::new(nodes.clone(), configure.clone());
    cluster.wait_region_replicated(&[], 3);
    let pd = cluster.get_pd_client();
    let manager = cluster.keyspace_manager().clone();
    let create = |name: &str| {
        let id = manager.new_keyspace_id(1);
        futures::executor::block_on(manager.create_single_keyspace(
            id,
            name.to_owned(),
            &Default::default(),
            false,
        ));
        assert_eq!(pd.load_keyspace(name.to_owned()).unwrap().get_id(), id);
        id
    };
    let old = create("reused");
    let neighbour = create("neighbour");
    let mut client = cluster.new_client();
    client.split_keyspaces([old, neighbour]);
    let key = |ks| super::i_to_keyspace_key(ks)(0);
    client.put_kv(
        [old as usize, neighbour as usize],
        |id| key(id as u32),
        |id| vec![id as u8],
    );
    let get = |client: &mut test_cloud_server::client::ClusterClient, id| {
        client.get_key_version(&key(id), u64::MAX).unwrap()
    };
    assert_eq!(get(&mut client, old), Some(vec![old as u8]));
    let (start, end) = ApiV2::get_txn_keyspace_range(old);
    let old_region = client.get_region_id(&start);
    assert!(test_cloud_server::try_wait(
        || nodes.iter().all(|node| cluster
            .get_kvengine(*node)
            .get_shard(old_region)
            .is_some_and(|s| s.get_initial_flushed())
            && cluster
                .get_snap(*node, &start)
                .has_data_in_prefix(&start)
                .unwrap()),
        30
    ));
    for node in &nodes {
        let mut request = kvproto::kvrpcpb::UnsafeDestroyRangeRequest::default();
        request.set_start_key(start.to_vec());
        request.set_end_key(end.to_vec());
        let response = client
            .get_kv_client(cluster.get_store_id(*node))
            .unsafe_destroy_range(&request)
            .unwrap();
        assert!(
            !response.has_region_error() && response.get_error().is_empty(),
            "{:?}",
            response
        );
    }
    // The RPC can finish when DeletePrefix hides the range from the prefix
    // scan. Wait for the physical DestroyRange change on every replica before
    // checking point reads and releasing the name in mock PD.
    assert!(test_cloud_server::try_wait(
        || nodes.iter().all(|node| cluster
            .get_kvengine(*node)
            .get_shard(old_region)
            .is_some_and(|s| s.get_del_prefixes().is_empty() && s.get_all_files().is_empty())
            && !cluster
                .get_snap(*node, &start)
                .has_data_in_prefix(&start)
                .unwrap()),
        30
    ));
    assert_eq!(get(&mut client, old), None);
    manager.retire_keyspace(old);
    pd.load_keyspace_by_id(old).unwrap_err();
    pd.load_keyspace("reused".to_owned()).unwrap_err();
    let new = create("reused");
    assert_ne!(new, old);
    client.split_keyspaces([new]);
    assert_eq!(get(&mut client, new), None);
    client.put_kv([0], |_| key(new), |_| b"replacement".to_vec());
    for node in nodes {
        cluster.stop_node(node);
        cluster.start_node(node, configure.clone());
        client.clear_region_cache();
        for (id, value) in [
            (new, Some(b"replacement".to_vec())),
            (neighbour, Some(vec![neighbour as u8])),
            (old, None),
        ] {
            let region = client.get_region_by_key(&key(id));
            let peer = region
                .peers
                .iter()
                .find(|p| p.store_id == cluster.get_store_id(node))
                .unwrap()
                .clone();
            cluster.transfer_leader(region.id, peer);
            client.clear_region_cache();
            assert_eq!(get(&mut client, id), value);
        }
    }
}

#[rstest::rstest]
fn test_lightweight_rotation_reopens_split_and_writes(#[values(false, true)] fair: bool) {
    use test_cloud_server::{ServerCluster, alloc_node_id_vec, oss::prepare_dfs};

    let (_objects, _server, dfs) = prepare_dfs("raft-io-forced-rotation");
    let node = alloc_node_id_vec(1)[0];
    let configure = move |_: u16, cfg: &mut tikv::config::TikvConfig| {
        cfg.dfs = dfs.clone();
        cfg.raft_store.io_worker_keyspace_fairness = fair;
        cfg.rfengine.lightweight_backup = true;
        cfg.rfengine.force_rotate_interval = Some(ReadableDuration::hours(24));
        cfg.rfengine.target_file_size = ReadableSize::mb(16);
        cfg.rfengine.delay_compaction_epoches = 0;
    };
    let mut cluster = ServerCluster::new(vec![node], configure.clone());
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let key = super::i_to_keyspace_key(42);
    client.split_keyspace(42);
    let engine = cluster.get_rfengine(node);
    let epoch = || engine.get_epoch_offset().0;
    let initial = epoch();
    let (requested, events) = mpsc::channel();
    let _guard = FailpointGuard::new().cfg_callback(
        "rfengine_forced_rotation_snapshot_requested",
        move || {
            requested.send(()).unwrap();
        },
    );

    // Enabled, but the interval has not elapsed.
    assert!(engine.is_lightweight_backup_enabled());
    client.put_kv([1], &key, super::i_to_val);
    assert_eq!(epoch(), initial);
    futures::executor::block_on(engine.set_lightweight_backup_enabled(false)).unwrap();
    engine.expire_rotation_interval();
    client.put_kv([2], &key, super::i_to_val);
    assert_eq!(epoch(), initial);
    assert_eq!(events.try_recv(), Err(mpsc::TryRecvError::Empty));

    // Only an expired, enabled interval should request a snapshot. Keep the
    // split barrier and user writes on both sides of the new WAL boundary.
    futures::executor::block_on(engine.set_lightweight_backup_enabled(true)).unwrap();
    client.try_split(&key(5), 5).unwrap();
    events.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(epoch(), initial + 1);
    client.put_kv([3, 7], &key, super::i_to_val);
    assert_eq!(epoch(), initial + 1);
    assert_eq!(events.try_recv(), Err(mpsc::TryRecvError::Empty));
    assert_ne!(client.get_region_id(&key(1)), client.get_region_id(&key(7)));
    drop(engine);
    cluster.stop_node(node);
    assert_eq!(events.try_recv(), Err(mpsc::TryRecvError::Empty));
    cluster.start_node(node, configure);
    client.clear_region_cache();
    cluster.wait_region_replicated(&key(1), 1);
    assert_ne!(client.get_region_id(&key(1)), client.get_region_id(&key(7)));
    for i in [1, 2, 3, 7] {
        assert_eq!(
            client.get_key_version(&key(i), u64::MAX).unwrap(),
            Some(super::i_to_val(i))
        );
    }
}
