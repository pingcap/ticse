// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use futures::{executor::block_on, future::BoxFuture};
use kvproto::raft_cmdpb::RaftCmdResponse;
use online_config::{ConfigManager, ConfigValue};
use pd_client::PdClient;
use rfengine::RFENGINE_DFS_WORKER_HEALTHY_GAUGE;
use rfstore::store::Callback;
use test_cloud_server::{
    alloc_node_id_vec, client::MutateOptions, must_wait, oss::prepare_dfs, ServerCluster,
};
use test_rfstore::{new_node_cluster, new_put_cmd, Cluster, Simulator};
use tikv::config::TikvConfig;
use tikv_util::{
    config::{ReadableDuration, ReadableSize},
    info,
    store::find_peer,
};
use txn_types::Key;

use crate::cases::{i_to_keyspace_key, random_value_1kb};

const WAL_WRITE_THROTTLE_HISTOGRAM: &str = "raft_engine_wal_write_throttle_duration_seconds";
const SLOW_DISK_SPLIT_KEYS: [&[u8]; 11] = [
    b"b0000", b"c0000", b"d0000", b"e0000", b"f0000", b"g0000", b"h0000", b"i0000", b"j0000",
    b"k0000", b"l0000",
];
const SLOW_DISK_REGION_KEYS: [&[u8]; 12] = [
    b"a0000", b"b0000", b"c0000", b"d0000", b"e0000", b"f0000", b"g0000", b"h0000", b"i0000",
    b"j0000", b"k0000", b"l0000",
];
const SLOW_DISK_LEADER_LAYOUT: [u64; 12] = [1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3];
const STORE_1_PREFIXES: [&str; 4] = ["a", "b", "c", "d"];
const STORE_2_PREFIXES: [&str; 4] = ["e", "f", "g", "h"];
const STORE_3_PREFIXES: [&str; 4] = ["i", "j", "k", "l"];

type PendingPut = (Vec<u8>, Vec<u8>, BoxFuture<'static, RaftCmdResponse>);

fn flush_pending_puts<T: Simulator>(
    cluster: &mut Cluster<T>,
    pending: &mut Vec<(Vec<u8>, Vec<u8>, BoxFuture<'static, RaftCmdResponse>)>,
) {
    for (key, value, fut) in std::mem::take(pending) {
        let resp = block_on(fut);
        if resp.get_header().has_error() {
            let err = resp.get_header().get_error();
            if err.has_not_leader() || err.has_stale_command() {
                let resp = cluster.request_custom(
                    &key,
                    new_put_cmd(&key, &value),
                    Duration::from_secs(20),
                );
                assert!(!resp.get_header().has_error(), "{:?}", resp);
            } else {
                panic!("{:?}", resp);
            }
        }
    }
}

fn assert_cluster_read_write_recovery<T: Simulator>(
    cluster: &mut Cluster<T>,
    key: &[u8],
    value: &[u8],
) {
    test_util::eventually(Duration::from_millis(200), Duration::from_secs(20), || {
        let resp = cluster.request_custom(key, new_put_cmd(key, value), Duration::from_secs(20));
        !resp.get_header().has_error()
    });
    assert_eq!(cluster.must_get(key), Some(value.to_vec()));
}

fn assert_store_1_recovery<T: Simulator>(
    cluster: &mut Cluster<T>,
    max_pending_compaction_wals: u8,
    recovery_stream: &str,
    key: &[u8],
    value: &[u8],
) {
    test_util::eventually(Duration::from_millis(200), Duration::from_secs(20), || {
        cluster
            .get_raft_engine(1)
            .get_engine_stats()
            .pending_compaction_wals
            <= max_pending_compaction_wals
    });
    assert_cluster_read_write_recovery(cluster, key, value);
    for (seq, prefix) in STORE_1_PREFIXES.iter().enumerate() {
        let recovery_key = region_stream_key(prefix, recovery_stream, seq);
        let recovery_value = vec![b'r'; 1024];
        assert_cluster_read_write_recovery(cluster, &recovery_key, &recovery_value);
    }
    test_util::eventually(Duration::from_millis(200), Duration::from_secs(20), || {
        cluster
            .get_raft_engine(1)
            .get_engine_stats()
            .pending_compaction_wals
            <= max_pending_compaction_wals
    });
}

#[derive(Debug)]
struct SlowDiskWorkloadResult {
    backlog_built: bool,
    write_stall_exceeded: bool,
    max_pending_compaction_wals: u64,
    max_write_stall_quantile: f64,
}

#[derive(Clone, Debug)]
struct HistogramSnapshot {
    cumulative_buckets: Vec<(f64, u64)>,
    sample_count: u64,
}

fn snapshot_histogram(metric_name: &str) -> HistogramSnapshot {
    let metrics = tikv_util::metrics::dump(false);
    let bucket_prefix = format!("{metric_name}_bucket");
    let count_prefix = format!("{metric_name}_count");
    let mut cumulative_buckets = Vec::new();
    let mut sample_count = None;

    for line in metrics.lines() {
        if let Some(rest) = line.strip_prefix(&bucket_prefix) {
            let le_pos = rest
                .find("le=\"")
                .unwrap_or_else(|| panic!("missing le label in histogram bucket: {}", line));
            let le_start = le_pos + 4;
            let le_end = rest[le_start..]
                .find('"')
                .map(|offset| le_start + offset)
                .unwrap_or_else(|| panic!("unterminated le label in histogram bucket: {}", line));
            let upper_bound = rest[le_start..le_end]
                .parse::<f64>()
                .unwrap_or_else(|_| panic!("invalid le upper bound in histogram bucket: {}", line));
            let value = line
                .rsplit_once(' ')
                .map(|(_, value)| value)
                .unwrap_or_else(|| panic!("missing bucket value: {}", line))
                .parse::<u64>()
                .unwrap_or_else(|_| panic!("invalid bucket value: {}", line));
            cumulative_buckets.push((upper_bound, value));
            continue;
        }

        if let Some(rest) = line.strip_prefix(&count_prefix) {
            let rest = rest.trim_start();
            if rest.starts_with('{')
                || rest.is_empty()
                || rest.chars().next().is_some_and(|c| c.is_ascii_digit())
            {
                sample_count = Some(
                    line.rsplit_once(' ')
                        .map(|(_, value)| value)
                        .unwrap_or_else(|| panic!("missing histogram count value: {}", line))
                        .parse::<u64>()
                        .unwrap_or_else(|_| panic!("invalid histogram count value: {}", line)),
                );
            }
        }
    }

    cumulative_buckets.sort_by(|(lhs, _), (rhs, _)| lhs.total_cmp(rhs));
    // Histograms may not be registered yet when a test snapshots very early.
    let sample_count = sample_count.unwrap_or_else(|| {
        cumulative_buckets
            .last()
            .map(|(_, value)| *value)
            .unwrap_or(0)
    });
    HistogramSnapshot {
        cumulative_buckets,
        sample_count,
    }
}

fn histogram_quantile_from_delta(
    baseline: &HistogramSnapshot,
    current: &HistogramSnapshot,
    quantile: f64,
) -> f64 {
    if baseline.cumulative_buckets.is_empty() || current.cumulative_buckets.is_empty() {
        return 0.0;
    }
    assert_eq!(
        baseline.cumulative_buckets.len(),
        current.cumulative_buckets.len(),
        "histogram bucket layout changed during test"
    );
    if current.sample_count <= baseline.sample_count {
        return 0.0;
    }

    let mut previous_upper_bound = 0.0;
    let mut previous_cumulative = 0_u64;
    let total = current.sample_count - baseline.sample_count;
    let rank = quantile * total as f64;
    for ((baseline_upper_bound, baseline_count), (current_upper_bound, current_count)) in baseline
        .cumulative_buckets
        .iter()
        .zip(&current.cumulative_buckets)
    {
        assert!(
            (*baseline_upper_bound - *current_upper_bound).abs() < f64::EPSILON,
            "histogram bucket layout changed during test"
        );
        let cumulative = current_count - baseline_count;
        if rank <= cumulative as f64 {
            let bucket_count = cumulative - previous_cumulative;
            if bucket_count == 0 {
                return *current_upper_bound;
            }
            let bucket_start = if previous_cumulative == 0 {
                0.0
            } else {
                previous_upper_bound
            };
            let offset = (rank - previous_cumulative as f64) / bucket_count as f64;
            return bucket_start + (*current_upper_bound - bucket_start) * offset;
        }
        previous_upper_bound = *current_upper_bound;
        previous_cumulative = cumulative;
    }

    current
        .cumulative_buckets
        .last()
        .map(|(upper_bound, _)| *upper_bound)
        .unwrap_or(0.0)
}

fn region_stream_key(prefix: &str, stream: &str, seq: usize) -> Vec<u8> {
    format!("{prefix}5000-{stream}-{seq:04}").into_bytes()
}

fn setup_slow_disk_case<T: Simulator>(cluster: &mut Cluster<T>) {
    cluster.must_put(b"a0000", b"v0");
    for split_key in SLOW_DISK_SPLIT_KEYS {
        let region = cluster.pd_client.get_region(split_key).unwrap();
        let split_key = Key::from_raw(split_key);
        let split_key = split_key.as_encoded();
        let split_count = cluster.pd_client.get_split_count();
        for _ in 0..100 {
            cluster.reset_leader_of_region(region.get_id());
            if cluster.leader_of_region(region.get_id()).is_some() {
                cluster.split_region(&region, split_key, Callback::None);
            }
            if cluster.pd_client.check_split(&region, split_key)
                && cluster.pd_client.get_split_count() > split_count
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!(
            cluster.pd_client.check_split(&region, split_key)
                && cluster.pd_client.get_split_count() > split_count,
            "region {} failed to split at {}",
            region.get_id(),
            String::from_utf8_lossy(split_key),
        );
    }
    let regions = SLOW_DISK_REGION_KEYS
        .iter()
        .copied()
        .map(|key| cluster.pd_client.get_region(key).unwrap())
        .collect::<Vec<_>>();
    for (region, store_id) in regions.iter().zip(SLOW_DISK_LEADER_LAYOUT) {
        cluster.must_transfer_leader(
            region.get_id(),
            find_peer(region, store_id).cloned().unwrap(),
        );
    }

    let election_timeout_ticks = 1usize;
    for store_id in 1..=3 {
        let cfg_mgr = cluster.mut_rfstore_config_manager(store_id).unwrap();
        cfg_mgr
            .dispatch(
                [(
                    "raft_election_timeout_ticks".to_owned(),
                    ConfigValue::Usize(election_timeout_ticks),
                )]
                .into(),
            )
            .unwrap();
        cfg_mgr
            .dispatch(
                [(
                    "raft_store_max_leader_lease".to_owned(),
                    ConfigValue::Duration(20),
                )]
                .into(),
            )
            .unwrap();
    }
    std::thread::sleep(Duration::from_secs(1));
}

fn run_slow_disk_workload<T: Simulator>(
    cluster: &mut Cluster<T>,
    workload_deadline: Instant,
    write_stall_snapshot: &HistogramSnapshot,
    write_stall_threshold: Duration,
    is_sub_compaction_case: bool,
    stop_on_backlog_and_stall: bool,
) -> SlowDiskWorkloadResult {
    let mut backlog_built = false;
    let mut write_stall_exceeded = false;
    let mut max_pending_compaction_wals = 0_u64;
    let mut max_write_stall_quantile = 0.0_f64;
    let mut store_1_pending: Vec<PendingPut> = Vec::new();
    let mut store_2_pending: Vec<PendingPut> = Vec::new();
    let mut store_3_pending: Vec<PendingPut> = Vec::new();
    let mut store_1_write_seq = 0usize;
    let mut store_2_write_seq = 0usize;
    let mut store_3_write_seq = 0usize;
    while Instant::now() < workload_deadline {
        for prefix in STORE_1_PREFIXES {
            let store_1_key = region_stream_key(prefix, "s1", store_1_write_seq);
            let store_1_value = vec![b'd'; 8 * 1024];
            store_1_pending.push((
                store_1_key.clone(),
                store_1_value.clone(),
                cluster.async_put(&store_1_key, &store_1_value).unwrap(),
            ));
            store_1_write_seq += 1;
        }

        for _ in 0..2 {
            let store_1_probe_key = region_stream_key("d", "s1-hot", store_1_write_seq);
            let store_1_probe_value = vec![b'e'; 12 * 1024];
            store_1_pending.push((
                store_1_probe_key.clone(),
                store_1_probe_value.clone(),
                cluster
                    .async_put(&store_1_probe_key, &store_1_probe_value)
                    .unwrap(),
            ));
            store_1_write_seq += 1;
        }

        for prefix in STORE_2_PREFIXES {
            let store_2_key = region_stream_key(prefix, "s2", store_2_write_seq);
            let store_2_value = vec![b'b'; 8 * 1024];
            store_2_pending.push((
                store_2_key.clone(),
                store_2_value.clone(),
                cluster.async_put(&store_2_key, &store_2_value).unwrap(),
            ));
            store_2_write_seq += 1;
        }

        for _ in 0..5 {
            let store_2_probe_key = region_stream_key("h", "s2-hot", store_2_write_seq);
            let store_2_probe_value = vec![b'b'; 12 * 1024];
            store_2_pending.push((
                store_2_probe_key.clone(),
                store_2_probe_value.clone(),
                cluster
                    .async_put(&store_2_probe_key, &store_2_probe_value)
                    .unwrap(),
            ));
            store_2_write_seq += 1;
        }

        for prefix in STORE_3_PREFIXES {
            let store_3_key = region_stream_key(prefix, "s3", store_3_write_seq);
            let store_3_value = vec![b'c'; 8 * 1024];
            store_3_pending.push((
                store_3_key.clone(),
                store_3_value.clone(),
                cluster.async_put(&store_3_key, &store_3_value).unwrap(),
            ));
            store_3_write_seq += 1;
        }

        for _ in 0..6 {
            let store_3_probe_key = region_stream_key("l", "s3-hot", store_3_write_seq);
            let store_3_probe_value = vec![b'c'; 12 * 1024];
            store_3_pending.push((
                store_3_probe_key.clone(),
                store_3_probe_value.clone(),
                cluster
                    .async_put(&store_3_probe_key, &store_3_probe_value)
                    .unwrap(),
            ));
            store_3_write_seq += 1;
        }

        if store_1_pending.len() >= 3 {
            flush_pending_puts(cluster, &mut store_1_pending);
        }
        if store_2_pending.len() >= 3 {
            flush_pending_puts(cluster, &mut store_2_pending);
        }
        if store_3_pending.len() >= 3 {
            flush_pending_puts(cluster, &mut store_3_pending);
        }

        let pending_compaction_wals = cluster
            .get_raft_engine(1)
            .get_engine_stats()
            .pending_compaction_wals as u64;
        max_pending_compaction_wals = max_pending_compaction_wals.max(pending_compaction_wals);
        let write_stall_quantile = histogram_quantile_from_delta(
            write_stall_snapshot,
            &snapshot_histogram(WAL_WRITE_THROTTLE_HISTOGRAM),
            0.999_999,
        );
        max_write_stall_quantile = max_write_stall_quantile.max(write_stall_quantile);
        backlog_built |= pending_compaction_wals >= 3;
        write_stall_exceeded |= write_stall_quantile > write_stall_threshold.as_secs_f64();
        if is_sub_compaction_case {
            info!(
                "rfengine sub-compaction progress";
                "pending_compaction_wals" => pending_compaction_wals,
                "max_pending_compaction_wals" => max_pending_compaction_wals,
                "write_stall_quantile" => write_stall_quantile,
                "max_write_stall_quantile" => max_write_stall_quantile,
                "backlog_built" => backlog_built,
                "write_stall_exceeded" => write_stall_exceeded,
                "store_1_write_seq" => store_1_write_seq,
                "store_2_write_seq" => store_2_write_seq,
                "store_3_write_seq" => store_3_write_seq,
            );
        } else {
            info!(
                "rfengine backlog progress";
                "pending_compaction_wals" => pending_compaction_wals,
                "max_pending_compaction_wals" => max_pending_compaction_wals,
                "write_stall_quantile" => write_stall_quantile,
                "max_write_stall_quantile" => max_write_stall_quantile,
                "backlog_built" => backlog_built,
                "write_stall_exceeded" => write_stall_exceeded,
                "store_1_write_seq" => store_1_write_seq,
                "store_2_write_seq" => store_2_write_seq,
                "store_3_write_seq" => store_3_write_seq,
            );
        }
        if stop_on_backlog_and_stall && backlog_built && write_stall_exceeded {
            break;
        }
    }

    flush_pending_puts(cluster, &mut store_1_pending);
    flush_pending_puts(cluster, &mut store_2_pending);
    flush_pending_puts(cluster, &mut store_3_pending);

    SlowDiskWorkloadResult {
        backlog_built,
        write_stall_exceeded,
        max_pending_compaction_wals,
        max_write_stall_quantile,
    }
}

#[test]
fn test_rfengine_recover_from_unhealthy() {
    const KEYSPACE_ID: u32 = 1;
    let s3fs_put_wal_chunks_error_fp = "s3fs_put_wal_chunks_error";

    test_util::init_log_for_test();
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
        conf.raft_store.enable_inner_key_offset = true;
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

    let lagging_node_id = 1_u64;
    let target_node_id = 2_u64;

    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(1_000_000);
    cluster.cfg.raft_store.raft_log_gc_threshold = 100_000;
    cluster.cfg.raft_store.raft_log_reserve_max_ticks = 1_000_000;
    // Force frequent compaction/offload with tiny rfengine file/memory limits.
    cluster.cfg.rfengine.target_file_size = ReadableSize::kb(2);
    cluster.cfg.rfengine.rlog_soft_memory_limit = ReadableSize::kb(8);
    cluster.run();

    cluster.must_put(b"k0000", b"v0000");
    let region = cluster.pd_client.get_region(b"k0000").unwrap();
    let target_peer = find_peer(&region, target_node_id).cloned().unwrap();
    let target_peer_prefix = format!("{:016x}_", target_peer.get_id());
    cluster.must_transfer_leader(region.get_id(), target_peer);

    let target_rfengine_dir = cluster.engine_dirs[&target_node_id].path().join("rfengine");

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
    for i in 1..5_u64 {
        let k = format!("pre-k{:04}", i);
        let v = format!("pre-v{:04}", i).repeat(64);
        cluster.must_put(k.as_bytes(), v.as_bytes());
    }

    // Cleanup failpoints
    fail::remove(SYNC_DIR_ERROR_FP);
    fail::remove(COMPACT_BEFORE_SYNC_DIR_FP);
    fail::remove(COMPACT_AFTER_MANIFEST_PERSIST_FP);

    // Restart target node - should panic if rlog is lost
    cluster.stop_node(target_node_id);
    cluster.run_node(target_node_id).unwrap();
}

#[test]
fn test_write_stall_builds_backlog_under_slow_disk() {
    const WAL_WRITE_FP: &str = "rfengine::wal_write_before_write_on_store_1";
    const COMPACT_WRITE_FP: &str = "rfengine::compact_write_rlog_before_write_on_store_1";

    test_util::init_log_for_test();

    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.max_apply_unpersisted_log_limit = 10_000;
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(100_000);
    cluster.cfg.raft_store.raft_log_gc_threshold = 20;
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.raft_log_reserve_max_ticks = 2;
    cluster.cfg.raft_store.raft_entry_cache_life_time = ReadableDuration::millis(100);
    cluster.cfg.rfengine.target_file_size = ReadableSize::kb(8);
    cluster.cfg.rfengine.rlog_soft_memory_limit = ReadableSize::kb(32);
    cluster.cfg.rfengine.write_throttle_duration = ReadableDuration::millis(30);
    cluster.cfg.rfengine.compaction_concurrency = 1;
    cluster.cfg.rfengine.compaction_batch_size = 1;

    cluster.pd_client.disable_default_operator();
    cluster.run();
    setup_slow_disk_case(&mut cluster);

    fail::cfg(WAL_WRITE_FP, "sleep(200)").unwrap();
    fail::cfg(COMPACT_WRITE_FP, "sleep(100)").unwrap();

    let write_stall_threshold = cluster.cfg.rfengine.write_throttle_duration.0 * 8;
    let write_stall_snapshot = snapshot_histogram(WAL_WRITE_THROTTLE_HISTOGRAM);
    let result = run_slow_disk_workload(
        &mut cluster,
        Instant::now() + Duration::from_secs(60),
        &write_stall_snapshot,
        write_stall_threshold,
        false,
        true,
    );
    fail::remove(WAL_WRITE_FP);
    fail::remove(COMPACT_WRITE_FP);

    assert!(
        result.backlog_built,
        "expected store 1 pending_compaction_wals to reach at least 3, max observed {}",
        result.max_pending_compaction_wals
    );
    assert!(
        result.write_stall_exceeded,
        "expected store 1 write stall tail to exceed write_throttle_duration * 8, max observed {:.3}s vs {:.3}s",
        result.max_write_stall_quantile,
        write_stall_threshold.as_secs_f64()
    );

    assert_store_1_recovery(
        &mut cluster,
        1,
        "recover-backlog-verify",
        b"a5000-recover-backlog",
        b"v-recover-backlog",
    );
}

#[test]
fn test_sub_compaction_avoids_backlog_and_write_stall_under_slow_disk() {
    const WAL_WRITE_FP: &str = "rfengine::wal_write_before_write_on_store_1";
    const COMPACT_WRITE_FP: &str = "rfengine::compact_write_rlog_before_write_on_store_1";

    test_util::init_log_for_test();

    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.max_apply_unpersisted_log_limit = 10_000;
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(100_000);
    cluster.cfg.raft_store.raft_log_gc_threshold = 20;
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.raft_log_reserve_max_ticks = 2;
    cluster.cfg.raft_store.raft_entry_cache_life_time = ReadableDuration::millis(100);
    cluster.cfg.rfengine.target_file_size = ReadableSize::kb(8);
    cluster.cfg.rfengine.rlog_soft_memory_limit = ReadableSize::kb(32);
    cluster.cfg.rfengine.write_throttle_duration = ReadableDuration::millis(30);
    cluster.cfg.rfengine.compaction_concurrency = 64;
    cluster.cfg.rfengine.compaction_batch_size = 1;

    cluster.pd_client.disable_default_operator();
    cluster.run();
    setup_slow_disk_case(&mut cluster);

    fail::cfg(WAL_WRITE_FP, "sleep(200)").unwrap();
    fail::cfg(COMPACT_WRITE_FP, "sleep(100)").unwrap();

    let write_stall_threshold = cluster.cfg.rfengine.write_throttle_duration.0 * 8;
    let write_stall_snapshot = snapshot_histogram(WAL_WRITE_THROTTLE_HISTOGRAM);
    let result = run_slow_disk_workload(
        &mut cluster,
        Instant::now() + Duration::from_secs(6),
        &write_stall_snapshot,
        write_stall_threshold,
        true,
        false,
    );
    fail::remove(WAL_WRITE_FP);
    fail::remove(COMPACT_WRITE_FP);

    assert!(
        !result.backlog_built,
        "expected store 1 pending_compaction_wals to stay below 3 with sub-compaction, max observed {}",
        result.max_pending_compaction_wals
    );
    assert!(
        !result.write_stall_exceeded,
        "expected store 1 write stall tail to stay within write_throttle_duration * 8 with sub-compaction, max observed {:.3}s vs {:.3}s",
        result.max_write_stall_quantile,
        write_stall_threshold.as_secs_f64()
    );

    assert_store_1_recovery(
        &mut cluster,
        1,
        "recover-subcompaction-verify",
        b"a5000-recover-subcompaction",
        b"v-recover-subcompaction",
    );
}
