// Copyright 2025 PingCAP, Inc.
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
    env,
    fs::{self, File},
    io,
    os::unix::fs::FileExt,
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    process::{self, Command},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use api_version::ApiV2;
use kvproto::{kvrpcpb::Op, raft_serverpb::RegionLocalState};
use protobuf::Message;
use raft::eraftpb::Entry;
use rfengine::{
    RFENGINE_DFS_WORKER_HEALTHY_GAUGE, RfEngine, RfEngineConfig, WriteBatch, region_state_key,
};
use test_cloud_server::{
    ServerCluster, alloc_node_id_vec,
    client::{MutateOptions, PrewriteExt, TxnMutations},
    must_wait,
    oss::prepare_dfs,
    util::Mutation,
};
use test_pd_client::PdClientExt;
use tikv::config::TikvConfig;
use tikv_util::{config::ReadableSize, info};

use crate::cases::{FailpointGuard, i_to_key, i_to_keyspace_key, random_value_1kb};

fn new_lock_mutation(key: Vec<u8>) -> Mutation {
    Mutation {
        key: key.into(),
        value: vec![].into(),
        op: Op::Lock,
        ..Default::default()
    }
}

fn new_shared_lock_mutation(key: Vec<u8>) -> Mutation {
    Mutation {
        key: key.into(),
        value: vec![].into(),
        op: Op::SharedLock,
        ..Default::default()
    }
}

const MANIFEST_TEST_PEER_ID: u64 = 1;
const MANIFEST_TEST_REGION_ID: u64 = 2;
const MANIFEST_TEST_LOG_INDEX: u64 = 10;
const MANIFEST_TEST_ROTATION_LOG_INDEX: u64 = 11;

fn manifest_test_config() -> RfEngineConfig {
    let mut cfg = RfEngineConfig::default();
    cfg.target_file_size = ReadableSize::kb(1);
    cfg.compaction_concurrency = 1;
    cfg.compaction_batch_size = 1;
    cfg
}

fn manifest_test_entry(index: u64) -> Entry {
    let mut entry = Entry::new();
    entry.set_index(index);
    entry.set_term(1);
    entry.set_data(vec![b'x'; 4 * 1024].into());
    entry
}

fn manifest_test_batch(entry: &Entry) -> WriteBatch {
    let mut batch = WriteBatch::new();
    batch.append_raft_log(MANIFEST_TEST_PEER_ID, MANIFEST_TEST_REGION_ID, 0, entry);
    batch.set_state(
        MANIFEST_TEST_PEER_ID,
        MANIFEST_TEST_REGION_ID,
        0,
        b"state",
        b"value",
    );
    batch
}

fn prime_manifest_test_epoch(engine: &RfEngine) -> Entry {
    let entry = manifest_test_entry(MANIFEST_TEST_LOG_INDEX);
    engine.write(manifest_test_batch(&entry)).unwrap();
    must_wait(
        || engine.pending_compaction_wals() == 0,
        10,
        || "timed out waiting for the empty initial epoch to compact".to_string(),
    );
    entry
}

fn append_manifest_record(file: &File, offset: u64, change_set: &rfenginepb::ChangeSet) -> u64 {
    let data = change_set.write_to_bytes().unwrap();
    let mut header = [0; 8];
    header[..4].copy_from_slice(&crc32c::crc32c(&data).to_le_bytes());
    header[4..].copy_from_slice(&(data.len() as u32).to_le_bytes());
    file.write_all_at(&header, offset).unwrap();
    file.write_all_at(&data, offset + header.len() as u64)
        .unwrap();
    offset + header.len() as u64 + data.len() as u64
}

fn manifest_test_rlog_path(dir: &Path, peer_id: u64, first: u64, last: u64) -> std::path::PathBuf {
    dir.join(format!("{peer_id:016x}_{first:016x}_{last:016x}.rlog"))
}

#[test]
fn test_rfengine_recover_from_unhealthy() {
    const KEYSPACE_ID: u32 = 1;
    let s3fs_put_wal_chunks_error_fp = "s3fs_put_wal_chunks_error";

    let (_temp_dir, mut oss, dfs_config) = prepare_dfs("t");

    // Create a cluster with a single store. As we use the metric
    // RFENGINE_DFS_WORKER_HEALTHY_GAUGE to detect the unhealthy, which is shared by
    // all stores.
    let mut cluster = ServerCluster::new(alloc_node_id_vec(1), |_, conf: &mut TikvConfig| {
        conf.dfs = dfs_config.clone();
        conf.rfengine.target_file_size = ReadableSize::kb(512);
        conf.rfengine.wal_chunk_target_file_size = ReadableSize::kb(32);
        conf.rfengine.wal_sync_dir = "${data-dir}/raft-wal".to_string();
        conf.rfengine.lightweight_backup = true;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    client.split_keyspace(KEYSPACE_ID);

    let gen_key = i_to_keyspace_key(KEYSPACE_ID);
    client.put_kv(0..1000, &gen_key, random_value_1kb);
    client.verify_data_with_ref_store();

    // Workload to continuously generate WAL.
    let (tx, rx) = std::sync::mpsc::sync_channel(0);
    let workload_handle = {
        let mut client = cluster.new_client();
        std::thread::spawn(move || {
            while let Err(std::sync::mpsc::TryRecvError::Empty) = rx.try_recv() {
                let _ = client.try_put_kv(
                    10000..10050,
                    &gen_key,
                    random_value_1kb,
                    MutateOptions::default(),
                );
                let _ = client.try_del_kv(10000..10050, &gen_key, MutateOptions::default());
            }
        })
    };

    fail::cfg(s3fs_put_wal_chunks_error_fp, "return").unwrap();
    must_wait(
        || RFENGINE_DFS_WORKER_HEALTHY_GAUGE.get() == 0,
        30,
        || "wait for dfs worker unhealthy timeout".to_string(),
    );
    info!("DFS worker is unhealthy");

    fail::remove(s3fs_put_wal_chunks_error_fp);
    must_wait(
        || RFENGINE_DFS_WORKER_HEALTHY_GAUGE.get() == 1,
        30,
        || "wait for dfs worker healthy timeout".to_string(),
    );
    info!("DFS worker is healthy");

    tx.send(()).unwrap();
    workload_handle.join().unwrap();

    client.verify_data_with_ref_store();
    cluster.stop();
    oss.shutdown();
}

// Background (Linux durability model):
// - `fsync(2)` docs: https://man7.org/linux/man-pages/man2/fsync.2.html
// - `fsync` on a regular file persists file content/metadata, but does not
//   guarantee durability of the parent directory entry (filename -> inode).
// - To make a newly created filename durable, the parent directory must be
//   fsynced.
// - In this codebase, `sync_dir` is that parent-directory fsync helper
//   (`components/file_system/src/lib.rs::sync_dir`).
//
/// A manifest persist may fail after the complete record has been written but
/// before `sync_data` reports success. The record can therefore be durable even
/// though the worker saw an error. Retrying the compaction in place rewrites
/// (truncates) the same rlog names that record may already reference, and a
/// crash during that retry can leave recovery at epoch N with an incomplete
/// rlog while WAL epoch N is skipped.
///
/// The fix retries only the idempotent manifest append. Once those bounded
/// retries are exhausted, the typed terminal error must fail the worker instead
/// of entering the whole-epoch retry loop. Recovery then establishes a durable
/// MANIFEST checkpoint before accepting that epoch.
#[test]
fn test_manifest_persist_uncertain_does_not_recompact_epoch() {
    const COMPACT_ATTEMPT_FP: &str = "rfengine::compact_attempt";
    const MANIFEST_PERSIST_ATTEMPT_FP: &str = "rfengine::manifest_persist_attempt";
    const MANIFEST_PERSIST_UNCERTAIN_FP: &str = "rfengine::manifest_persist_uncertain";
    const MANIFEST_SYNC_ERROR_FP: &str = "rfengine::manifest_sync_error";

    test_util::init_log_for_test();
    let temp_dir = tempfile::tempdir().unwrap();
    let cfg = manifest_test_config();
    let engine = RfEngine::open(temp_dir.path(), &cfg, None, None).unwrap();
    let expected_entry = prime_manifest_test_epoch(&engine);

    let compact_attempts = Arc::new(AtomicUsize::new(0));
    let persist_attempts = Arc::new(AtomicUsize::new(0));
    let uncertain_results = Arc::new(AtomicUsize::new(0));
    let failpoints = FailpointGuard::new()
        .cfg_callback(COMPACT_ATTEMPT_FP, {
            let compact_attempts = compact_attempts.clone();
            move || {
                compact_attempts.fetch_add(1, Ordering::SeqCst);
            }
        })
        .cfg_callback(MANIFEST_PERSIST_ATTEMPT_FP, {
            let persist_attempts = persist_attempts.clone();
            move || {
                persist_attempts.fetch_add(1, Ordering::SeqCst);
            }
        })
        .cfg_callback(MANIFEST_PERSIST_UNCERTAIN_FP, {
            let uncertain_results = uncertain_results.clone();
            move || {
                uncertain_results.fetch_add(1, Ordering::SeqCst);
            }
        })
        .cfg(MANIFEST_SYNC_ERROR_FP, "return");

    // Rotate the epoch containing `expected_entry`. The persistent MANIFEST
    // error must not cause that epoch's rlog to be regenerated in place.
    engine
        .write(manifest_test_batch(&manifest_test_entry(
            MANIFEST_TEST_ROTATION_LOG_INDEX,
        )))
        .unwrap();

    must_wait(
        || uncertain_results.load(Ordering::SeqCst) == 1,
        10,
        || "timed out waiting for bounded MANIFEST retries to exhaust".to_string(),
    );
    thread::sleep(Duration::from_millis(100));
    assert_eq!(persist_attempts.load(Ordering::SeqCst), 3);
    assert_eq!(compact_attempts.load(Ordering::SeqCst), 1);

    drop(failpoints);
    let stop_result = catch_unwind(AssertUnwindSafe(|| drop(engine)));
    assert!(
        stop_result.is_err(),
        "an uncertain MANIFEST persist must fail the worker"
    );

    // The complete record written before the injected sync errors is visible.
    // Opening the engine must durably rewrite that accepted prefix before it
    // initializes the compacted epoch and replays the next WAL.
    let reopened = RfEngine::open(temp_dir.path(), &cfg, None, None).unwrap();
    assert_eq!(
        reopened
            .get_state(MANIFEST_TEST_PEER_ID, b"state")
            .as_deref(),
        Some(&b"value"[..])
    );
    let mut entries = Vec::new();
    reopened
        .fetch_raft_entries_to(
            MANIFEST_TEST_PEER_ID,
            MANIFEST_TEST_LOG_INDEX,
            MANIFEST_TEST_LOG_INDEX + 1,
            None,
            &mut entries,
            None,
        )
        .unwrap();
    assert_eq!(entries, vec![expected_entry]);
    reopened.stop_worker(true);
}

#[test]
fn test_manifest_transient_sync_failure_retries_without_recompaction() {
    const COMPACT_AFTER_MANIFEST_PERSIST_FP: &str = "rfengine::compact_after_manifest_persist";
    const COMPACT_ATTEMPT_FP: &str = "rfengine::compact_attempt";
    const MANIFEST_PERSIST_ATTEMPT_FP: &str = "rfengine::manifest_persist_attempt";
    const MANIFEST_SYNC_ERROR_FP: &str = "rfengine::manifest_sync_error";

    test_util::init_log_for_test();
    let temp_dir = tempfile::tempdir().unwrap();
    let cfg = manifest_test_config();
    let engine = RfEngine::open(temp_dir.path(), &cfg, None, None).unwrap();
    let expected_entry = prime_manifest_test_epoch(&engine);

    let compact_attempts = Arc::new(AtomicUsize::new(0));
    let persist_attempts = Arc::new(AtomicUsize::new(0));
    let persisted_compactions = Arc::new(AtomicUsize::new(0));
    let failpoints = FailpointGuard::new()
        .cfg_callback(COMPACT_ATTEMPT_FP, {
            let compact_attempts = compact_attempts.clone();
            move || {
                compact_attempts.fetch_add(1, Ordering::SeqCst);
            }
        })
        .cfg_callback(MANIFEST_PERSIST_ATTEMPT_FP, {
            let persist_attempts = persist_attempts.clone();
            move || {
                persist_attempts.fetch_add(1, Ordering::SeqCst);
            }
        })
        .cfg_callback(COMPACT_AFTER_MANIFEST_PERSIST_FP, {
            let persisted_compactions = persisted_compactions.clone();
            move || {
                persisted_compactions.fetch_add(1, Ordering::SeqCst);
            }
        })
        .cfg(MANIFEST_SYNC_ERROR_FP, "1*return");

    engine
        .write(manifest_test_batch(&manifest_test_entry(
            MANIFEST_TEST_ROTATION_LOG_INDEX,
        )))
        .unwrap();

    must_wait(
        || persisted_compactions.load(Ordering::SeqCst) == 1,
        10,
        || "timed out waiting for the retried MANIFEST append to persist".to_string(),
    );
    must_wait(
        || engine.pending_compaction_wals() == 0,
        10,
        || "timed out waiting for compacted_epoch to advance".to_string(),
    );
    assert_eq!(persist_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(compact_attempts.load(Ordering::SeqCst), 1);

    drop(failpoints);
    engine.stop_worker(true);
    drop(engine);

    let reopened = RfEngine::open(temp_dir.path(), &cfg, None, None).unwrap();
    let mut entries = Vec::new();
    assert_eq!(
        reopened
            .fetch_raft_entries_to(
                MANIFEST_TEST_PEER_ID,
                MANIFEST_TEST_LOG_INDEX,
                MANIFEST_TEST_LOG_INDEX + 1,
                None,
                &mut entries,
                None,
            )
            .unwrap(),
        1
    );
    assert_eq!(entries, vec![expected_entry]);
    reopened.stop_worker(true);
}

fn run_manifest_uncertainty_process_child(dir: &Path) -> ! {
    const MANIFEST_PERSIST_UNCERTAIN_FP: &str = "rfengine::manifest_persist_uncertain";
    const MANIFEST_SYNC_ERROR_FP: &str = "rfengine::manifest_sync_error";

    test_util::init_log_for_test();
    tikv_util::set_panic_hook(false, dir.to_str().unwrap());

    let cfg = manifest_test_config();
    let engine = RfEngine::open(dir, &cfg, None, None).unwrap();
    prime_manifest_test_epoch(&engine);
    let marker = dir.join("manifest-persist-uncertain-reached");
    let _failpoints = FailpointGuard::new()
        .cfg_callback(MANIFEST_PERSIST_UNCERTAIN_FP, move || {
            fs::write(&marker, b"reached").unwrap();
        })
        .cfg(MANIFEST_SYNC_ERROR_FP, "return");

    engine
        .write(manifest_test_batch(&manifest_test_entry(
            MANIFEST_TEST_ROTATION_LOG_INDEX,
        )))
        .unwrap();

    // The production panic hook should terminate the process from the compact
    // worker. Exit with a distinct code if that never happens.
    thread::sleep(Duration::from_secs(30));
    process::exit(2);
}

#[test]
fn test_manifest_uncertainty_exits_process_and_recovers_rlog() {
    const CHILD_DIR_ENV: &str = "CSE_MANIFEST_UNCERTAINTY_CHILD_DIR";
    const CHILD_TEST_FILTER: &str = "test_manifest_uncertainty_exits_process_and_recovers_rlog";

    if let Some(dir) = env::var_os(CHILD_DIR_ENV) {
        run_manifest_uncertainty_process_child(Path::new(&dir));
    }

    let temp_dir = tempfile::tempdir().unwrap();
    let output = Command::new(env::current_exe().unwrap())
        .args([CHILD_TEST_FILTER, "--nocapture"])
        .env(CHILD_DIR_ENV, temp_dir.path())
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(1),
        "child must exit through the production panic hook:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(
        temp_dir
            .path()
            .join("manifest-persist-uncertain-reached")
            .exists(),
        "child exited before exhausting the MANIFEST retries"
    );

    // Startup accepts the complete record left by the child only after the
    // recovery rewrite is durable. WAL for that epoch is skipped, so this
    // fetch reads the entry from the referenced rlog file.
    let cfg = manifest_test_config();
    let reopened = RfEngine::open(temp_dir.path(), &cfg, None, None).unwrap();
    let mut entries = Vec::new();
    assert_eq!(
        reopened
            .fetch_raft_entries_to(
                MANIFEST_TEST_PEER_ID,
                MANIFEST_TEST_LOG_INDEX,
                MANIFEST_TEST_LOG_INDEX + 1,
                None,
                &mut entries,
                None,
            )
            .unwrap(),
        1
    );
    assert_eq!(entries, vec![manifest_test_entry(MANIFEST_TEST_LOG_INDEX)]);
    reopened.stop_worker(true);
}

#[test]
fn test_startup_manifest_sync_failure_prevents_rlog_gc() {
    const MANIFEST_BEFORE_SYNC_DIR_FP: &str = "rfengine::manifest_before_sync_dir";
    const SYNC_DIR_ERROR_FP: &str = "file_system::sync_dir_error";

    let temp_dir = tempfile::tempdir().unwrap();
    let dir = temp_dir.path();
    let obsolete_rlog = manifest_test_rlog_path(dir, MANIFEST_TEST_PEER_ID, 1, 10);
    let live_rlog = manifest_test_rlog_path(dir, MANIFEST_TEST_PEER_ID, 11, 20);

    let mut initial = rfenginepb::ChangeSet::new();
    initial.set_epoch_id(1);
    let mut peer = rfenginepb::PeerMeta::new();
    peer.set_peer_id(MANIFEST_TEST_PEER_ID);
    peer.set_region_id(MANIFEST_TEST_REGION_ID);
    for (first, last) in [(1, 10), (11, 20)] {
        let mut rlog = rfenginepb::RaftLogFile::default();
        rlog.set_epoch_id(1);
        rlog.set_first_index(first);
        rlog.set_last_index(last);
        rlog.set_last_term(1);
        peer.mut_files().push(rlog);
    }
    initial.mut_peers().push(peer);

    let mut truncate = rfenginepb::ChangeSet::new();
    truncate.set_epoch_id(2);
    let mut peer = rfenginepb::PeerMeta::new();
    peer.set_peer_id(MANIFEST_TEST_PEER_ID);
    peer.set_region_id(MANIFEST_TEST_REGION_ID);
    peer.set_truncated_index(10);
    truncate.mut_peers().push(peer);

    let manifest = File::create(dir.join("MANIFEST")).unwrap();
    let offset = append_manifest_record(&manifest, 0, &initial);
    append_manifest_record(&manifest, offset, &truncate);
    manifest.sync_data().unwrap();
    drop(manifest);
    fs::write(&obsolete_rlog, b"obsolete").unwrap();
    fs::write(&live_rlog, b"live").unwrap();

    let sync_failure_action = format!("return({})", dir.display());
    let failures = FailpointGuard::new()
        .cfg(SYNC_DIR_ERROR_FP, "off")
        .cfg_callback(MANIFEST_BEFORE_SYNC_DIR_FP, move || {
            fail::cfg(SYNC_DIR_ERROR_FP, sync_failure_action.as_str()).unwrap();
        });
    let mut cfg = manifest_test_config();
    cfg.disable_compaction = true;
    let open_result = RfEngine::open(dir, &cfg, None, None);
    assert!(
        open_result.is_err(),
        "startup must fail when its barrier fails"
    );
    assert!(
        obsolete_rlog.exists(),
        "startup GC must not run before the MANIFEST barrier succeeds"
    );
    assert!(live_rlog.exists());
    drop(failures);

    let reopened = RfEngine::open(dir, &cfg, None, None).unwrap();
    assert!(
        !obsolete_rlog.exists(),
        "startup GC should run after the recovery barrier succeeds"
    );
    assert!(live_rlog.exists());
    reopened.stop_worker(true);
}

// Bug window under test:
// - rfengine compaction does: write `.rlog` -> fsync `.rlog` data
//   (`sync_files`) -> `sync_dir` -> write+fsync MANIFEST.
// - If `sync_dir` fails and the error is swallowed, compaction may still
//   write+fsync MANIFEST that references the new `.rlog`.
// - If crash happens before any later successful directory fsync, restart can
//   see MANIFEST durable but `.rlog` filename missing (ENOENT), which can
//   surface as `EntriesUnavailable` and recovery panic.
//
// Why this is important:
// - Probability is low but real (transient storage fault + crash timing).
// - Impact is high (data-loss risk for that log range, recovery panic, node
//   unavailability).
//
// Test steps:
// 1) Set up two failpoint callbacks, both gated by a compact counter:
//    - `compact_before_sync_dir`: On first compaction (count==1), inject
//      `sync_dir_error` to simulate a transient storage fault.
//    - `compact_after_manifest_persist`: On first compaction (count==1), delete
//      the target peer's `.rlog` file to simulate post-crash state.
// 2) Trigger multiple compactions by writing data. Only the first compaction
//    has the fault injected.
// 3) Clean up failpoints and restart the target node.
//
// Expected behavior:
// - Bug case (sync_dir error ignored): First compaction continues despite
//   sync_dir failure, MANIFEST is persisted. After rlog deletion, restart finds
//   MANIFEST references to missing file and panics.
// - Fixed case (sync_dir error propagated): First compaction fails early,
//   MANIFEST is never written. The `compact_after_manifest_persist` callback
//   never fires (count stays 0). Restart succeeds because MANIFEST is clean.
//
// Scope note:
// - We cannot deterministically force OS power-loss/page-cache loss in a
//   failpoint test, so step (2) uses state-equivalent surgery.
// - Other rfengine `sync_dir` call sites already propagate errors (`engine.rs`,
//   `writer.rs`, `manifest.rs`); this compact path is the one under test.
#[test]
fn test_rlog_loss_from_ignored_sync_dir_error() {
    const COMPACT_BEFORE_SYNC_DIR_FP: &str = "rfengine::compact_before_sync_dir";
    const COMPACT_AFTER_MANIFEST_PERSIST_FP: &str = "rfengine::compact_after_manifest_persist";
    const SYNC_DIR_ERROR_FP: &str = "file_system::sync_dir_error";

    let nodes = alloc_node_id_vec(3);
    let mut cluster = ServerCluster::new(nodes.clone(), |_, conf: &mut TikvConfig| {
        conf.raft_store.raft_log_gc_count_limit = Some(1_000_000);
        conf.raft_store.raft_log_gc_threshold = 100_000;
        conf.raft_store.raft_log_reserve_max_ticks = 1_000_000;
        // Force frequent compaction/offload with tiny rfengine file/memory limits.
        conf.rfengine.target_file_size = ReadableSize::kb(2);
        conf.rfengine.rlog_soft_memory_limit = ReadableSize::kb(8);
    });
    cluster.wait_region_replicated(&[], nodes.len());
    cluster.get_pd_client().disable_default_operator();

    let node_store_ids: Vec<(u16, u64)> = nodes
        .iter()
        .map(|&node_id| (node_id, cluster.get_store_id(node_id)))
        .collect();
    let mut client = cluster.new_client();
    client.put_kv(0..1, crate::cases::i_to_key, |_| b"v0000".to_vec());

    let region = client.get_region_by_key(&[]);
    let leader_store_id = region.get_leader().get_store_id();
    let target_store_id = region
        .peers
        .iter()
        .find_map(|peer| {
            let store_id = peer.get_store_id();
            (store_id != leader_store_id).then_some(store_id)
        })
        .unwrap();
    let target_peer = region
        .peers
        .iter()
        .find(|peer| peer.get_store_id() == target_store_id)
        .cloned()
        .unwrap();
    let target_peer_id = target_peer.get_id();
    let target_peer_prefix = format!("{:016x}_", target_peer_id);
    cluster
        .get_pd_client()
        .must_transfer_leader(region.id, target_peer);

    let target_node_id = node_store_ids
        .iter()
        .find_map(|&(node_id, store_id)| (store_id == target_store_id).then_some(node_id))
        .unwrap();
    let lagging_node_id = node_store_ids
        .iter()
        .find_map(|&(node_id, store_id)| {
            (store_id != leader_store_id && store_id != target_store_id).then_some(node_id)
        })
        .unwrap();
    let target_rfengine_dir = cluster
        .get_rfengine(target_node_id)
        .db_dir()
        .unwrap()
        .to_path_buf();

    // Compact counter: track how many times compact() has been called
    let compact_count = Arc::new(AtomicUsize::new(0));

    // Step 1: compact_before_sync_dir
    // - Increment compact counter
    // - Only inject sync_dir_error when count==1
    let count_clone1 = compact_count.clone();
    fail::cfg_callback(COMPACT_BEFORE_SYNC_DIR_FP, move || {
        let count = count_clone1.fetch_add(1, Ordering::SeqCst) + 1;
        if count == 1 {
            fail::cfg(SYNC_DIR_ERROR_FP, "1*return").unwrap();
        }
    })
    .unwrap();

    // Step 2: compact_after_manifest_persist
    // - Only delete rlog when count==1 (first compact that reaches here)
    let count_clone2 = compact_count.clone();
    let rfengine_dir_clone = target_rfengine_dir.clone();
    let peer_prefix_clone = target_peer_prefix.clone();
    fail::cfg_callback(COMPACT_AFTER_MANIFEST_PERSIST_FP, move || {
        let count = count_clone2.load(Ordering::SeqCst);
        if count != 1 {
            return;
        }

        // Delete target peer's rlog files (simulate data loss)
        let entries = match fs::read_dir(rfengine_dir_clone.as_path()) {
            Ok(entries) => entries,
            Err(_) => {
                return;
            }
        };

        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(_) => continue,
            };
            let file_name = entry.file_name();
            let file_name_str = file_name.to_string_lossy();

            if file_name_str.ends_with(".rlog") && file_name_str.starts_with(&peer_prefix_clone) {
                fs::remove_file(entry.path()).unwrap();
                return;
            }
        }
    })
    .unwrap();

    // Trigger multiple compactions by writing data
    cluster.stop_node(lagging_node_id);
    let large_value = vec![b'x'; 1024];
    client.put_kv(1..1000, crate::cases::i_to_key, |_| large_value.clone());
    must_wait(
        || compact_count.load(Ordering::SeqCst) > 0,
        30,
        || "wait for compact failpoint to trigger timeout".to_string(),
    );

    // Cleanup failpoints
    fail::remove(SYNC_DIR_ERROR_FP);
    fail::remove(COMPACT_BEFORE_SYNC_DIR_FP);
    fail::remove(COMPACT_AFTER_MANIFEST_PERSIST_FP);

    // Restart target node. With the fix, the failed compaction should not leave
    // a manifest that references the deleted rlog file.
    cluster.stop_node(target_node_id);
    cluster.start_node(target_node_id, |_, _| {});
    client.verify_data_with_ref_store();
    cluster.stop();
}

#[test]
fn test_cross_keyspace_reopen_across_compaction_publish() {
    let source = tempfile::tempdir().unwrap();
    let before = tempfile::tempdir().unwrap();
    let after = tempfile::tempdir().unwrap();
    let mut cfg = RfEngineConfig::default();
    // The header, two small batches, and the EOF marker occupy four 4 KiB
    // blocks. The third batch rotates before being written to the next epoch.
    cfg.target_file_size = ReadableSize::kb(16);
    cfg.compaction_batch_size = 1;
    let engine = RfEngine::open(source.path(), &cfg, None, None).unwrap();

    let (captured, images) = mpsc::channel();
    let capture = |target: &Path| {
        let source = source.path().to_path_buf();
        let target = target.to_path_buf();
        let captured = captured.clone();
        move || {
            // Rotate is queued after the successor is persisted. The foreground
            // writes are finished, and the compactor itself is copying the files.
            let result = (|| -> io::Result<()> {
                for entry in fs::read_dir(&source)? {
                    let entry = entry?;
                    if entry.file_name() != "LOCK" {
                        fs::copy(entry.path(), target.join(entry.file_name()))?;
                    }
                }
                Ok(())
            })();
            let _ = captured.send(result);
        }
    };
    let guard = FailpointGuard::new()
        .cfg_callback("rfengine::compact_before_sync_dir", capture(before.path()))
        .cfg_callback(
            "rfengine::compact_after_manifest_persist",
            capture(after.path()),
        );

    let peers = [(11, 21, 1), (12, 22, 2)];
    let states = [
        (1, b"predecessor".as_slice()),
        (2, b"envelope"),
        (3, b"successor"),
    ];
    let start_epoch = engine.get_epoch_offset().0;
    for (index, state) in states {
        let mut batch = WriteBatch::new();
        for (peer_id, region_id, keyspace_id) in peers {
            let mut entry = Entry::new();
            entry.set_index(u64::from(index));
            entry.set_term(1);
            entry.set_data(vec![keyspace_id, index].into());
            let keyspace_id = u32::from(keyspace_id);
            if index == 1 {
                // WAL replay derives the keyspace from the region state.
                let (start_key, end_key) = ApiV2::get_txn_keyspace_range(keyspace_id);
                let mut local_state = RegionLocalState::new();
                let region = local_state.mut_region();
                region.set_id(region_id);
                region.set_start_key(start_key);
                region.set_end_key(end_key);
                batch.set_state(
                    peer_id,
                    region_id,
                    keyspace_id,
                    &region_state_key(1),
                    &local_state.write_to_bytes().unwrap(),
                );
            }
            batch.append_raft_log(peer_id, region_id, keyspace_id, &entry);
            batch.set_state(peer_id, region_id, keyspace_id, state, entry.get_data());
            batch.set_state(peer_id, region_id, keyspace_id, b"latest", entry.get_data());
        }
        engine.write(batch).unwrap();
        assert_eq!(
            engine.get_epoch_offset().0,
            start_epoch + u32::from(index == 3)
        );
    }
    for _ in 0..2 {
        images
            .recv_timeout(Duration::from_secs(20))
            .unwrap()
            .unwrap();
    }
    drop(guard);
    engine.stop_worker(false);

    cfg.disable_compaction = true;
    for (image, published) in [(before, false), (after, true)] {
        let manifest = fs::metadata(image.path().join("MANIFEST")).unwrap();
        assert_eq!(manifest.len() > 0, published);
        let reopened = RfEngine::open(image.path(), &cfg, None, None).unwrap();
        for (peer_id, region_id, keyspace_id) in peers {
            let stats = reopened.get_peer_stats(peer_id);
            assert_eq!(stats.region_id, region_id);
            assert_eq!(stats.keyspace_id, u32::from(keyspace_id));
            // After publication only the successor comes from WAL. Fetching
            // the same range must stitch the compacted .rlog and WAL entries.
            assert_eq!(stats.first_idx, if published { 3 } else { 1 });
            assert_eq!(reopened.get_last_index(peer_id), Some(3));
            let mut entries = Vec::new();
            assert_eq!(
                reopened
                    .fetch_raft_entries_to(peer_id, 1, 4, None, &mut entries, None)
                    .unwrap(),
                3
            );
            for (entry, (index, state)) in entries.iter().zip(states) {
                let data = [keyspace_id, index];
                assert_eq!(entry.get_index(), u64::from(index));
                assert_eq!(entry.get_term(), 1);
                assert_eq!(entry.get_data(), data);
                assert_eq!(
                    reopened.get_state(peer_id, state).as_deref(),
                    Some(data.as_slice())
                );
            }
            assert_eq!(
                reopened.get_state(peer_id, b"latest").as_deref(),
                Some([keyspace_id, 3].as_slice())
            );
        }
    }
}

#[test]
fn test_shared_lock_logs_survive_compaction_and_restart() {
    const COMPACT_BEFORE_SYNC_DIR_FP: &str = "rfengine::compact_before_sync_dir";

    test_util::init_log_for_test();

    let compact_count = Arc::new(AtomicUsize::new(0));
    let compact_count_clone = compact_count.clone();
    fail::cfg_callback(COMPACT_BEFORE_SYNC_DIR_FP, move || {
        compact_count_clone.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
    tikv_util::defer!({
        fail::remove(COMPACT_BEFORE_SYNC_DIR_FP);
    });

    let nodes = alloc_node_id_vec(1);
    let node_id = nodes[0];
    let mut cluster = ServerCluster::new(nodes, |_, conf: &mut TikvConfig| {
        conf.pessimistic_txn.pipelined = false;
        conf.raft_store.raft_log_gc_count_limit = Some(1_000_000);
        conf.raft_store.raft_log_gc_threshold = 100_000;
        conf.raft_store.raft_log_reserve_max_ticks = 1_000_000;
        conf.rfengine.target_file_size = ReadableSize::kb(2);
        conf.rfengine.rlog_soft_memory_limit = ReadableSize::kb(8);
    });
    cluster.wait_region_replicated(&[], 1);

    let mut client = cluster.new_client();
    let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);

    let key = i_to_key(240);
    let pk1 = i_to_key(241);
    let pk2 = i_to_key(242);

    let start_ts_1 = client.get_ts();
    let for_update_ts_1 = client.get_ts();
    client
        .kv_pessimistic_lock(
            pk1.clone().into(),
            vec![pk1.clone().into()],
            start_ts_1,
            3000,
            for_update_ts_1,
            None,
        )
        .unwrap();
    client
        .kv_shared_pessimistic_lock(
            pk1.clone().into(),
            vec![key.clone().into()],
            start_ts_1,
            3000,
            for_update_ts_1,
            None,
        )
        .unwrap();

    let start_ts_2 = client.get_ts();
    let for_update_ts_2 = client.get_ts();
    client
        .kv_pessimistic_lock(
            pk2.clone().into(),
            vec![pk2.clone().into()],
            start_ts_2,
            3000,
            for_update_ts_2,
            None,
        )
        .unwrap();
    client
        .kv_shared_pessimistic_lock(
            pk2.clone().into(),
            vec![key.clone().into()],
            start_ts_2,
            3000,
            for_update_ts_2,
            None,
        )
        .unwrap();

    let mut txn_1 = client.begin_transaction(Some(start_ts_1));
    client
        .kv_prewrite_ext(
            pk1.clone().into(),
            Some(&vec![key.clone().into()]),
            TxnMutations::from_normal(vec![
                new_lock_mutation(pk1.clone()),
                new_shared_lock_mutation(key.clone()),
            ]),
            &mut txn_1,
            PrewriteExt {
                for_update_ts: for_update_ts_1,
                ..Default::default()
            },
        )
        .unwrap();
    let mut txn_2 = client.begin_transaction(Some(start_ts_2));
    client
        .kv_prewrite_ext(
            pk2.clone().into(),
            Some(&vec![key.clone().into()]),
            TxnMutations::from_normal(vec![
                new_lock_mutation(pk2.clone()),
                new_shared_lock_mutation(key.clone()),
            ]),
            &mut txn_2,
            PrewriteExt {
                for_update_ts: for_update_ts_2,
                ..Default::default()
            },
        )
        .unwrap();

    let commit_ts_1 = client.get_ts();
    client
        .kv_commit(
            TxnMutations::from_normal(vec![
                new_lock_mutation(pk1.clone()),
                new_shared_lock_mutation(key.clone()),
            ]),
            start_ts_1,
            commit_ts_1,
            false,
        )
        .unwrap();

    let compact_count_before_noise = compact_count.load(Ordering::SeqCst);
    let large_value = vec![b'x'; 1024];
    client.put_kv(1000..3000, i_to_key, |_| large_value.clone());
    must_wait(
        || compact_count.load(Ordering::SeqCst) > compact_count_before_noise,
        30,
        || "wait for rfengine compaction after shared-lock traffic timeout".to_string(),
    );

    cluster.restart_node(node_id, Duration::from_secs(0), false, |_, _| {});
    thread::sleep(Duration::from_secs(1));
    cluster.wait_region_replicated(&key, 1);

    let mut restarted_client = cluster.new_client();
    let start_ts_3 = restarted_client.get_ts();
    let for_update_ts_3 = restarted_client.get_ts();
    let (_results, key_errors) = restarted_client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts_3,
            3000,
            for_update_ts_3,
            Some(1),
        )
        .unwrap();
    assert_eq!(key_errors.len(), 1);
    assert!(
        key_errors[0].has_locked(),
        "expected persisted shared lock after compaction and restart"
    );

    let commit_ts_2 = restarted_client.get_ts();
    restarted_client
        .kv_commit(
            TxnMutations::from_normal(vec![
                new_lock_mutation(pk2.clone()),
                new_shared_lock_mutation(key.clone()),
            ]),
            start_ts_2,
            commit_ts_2,
            false,
        )
        .unwrap();

    let start_ts_4 = restarted_client.get_ts();
    let for_update_ts_4 = restarted_client.get_ts();
    let (_results, key_errors) = restarted_client
        .kv_pessimistic_lock(
            key.clone().into(),
            vec![key.clone().into()],
            start_ts_4,
            3000,
            for_update_ts_4,
            None,
        )
        .unwrap();
    assert!(key_errors.is_empty());

    let mvcc_info = restarted_client
        .kv_get_mvcc_by_key(&key)
        .expect("kv_get_mvcc_by_key failed")
        .expect("mvcc info missing");
    let writes = mvcc_info.get_writes();
    assert!(
        writes
            .iter()
            .any(|w| { w.get_start_ts() == start_ts_1.into_inner() && w.get_type() == Op::Lock }),
        "missing first shared-lock write after restart"
    );
    assert!(
        writes
            .iter()
            .any(|w| { w.get_start_ts() == start_ts_2.into_inner() && w.get_type() == Op::Lock }),
        "missing second shared-lock write after restart"
    );
    cluster.stop();
}
