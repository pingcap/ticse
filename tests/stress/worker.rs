// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Worker subprocess entry point for stress testing.
//!
//! This module is run as a subprocess by the control process. It starts the
//! cluster, RefStore, and runs workload operations until killed by SIGKILL.

use std::{
    collections::BTreeMap,
    fs,
    panic::{catch_unwind, AssertUnwindSafe},
    path::{Path, PathBuf},
    process::Command,
    sync::{mpsc, Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use anyhow::{bail, Context, Error, Result};
use bytes::Bytes;
use engine_traits::error_injection as engine_error_injection;
use kvproto::kvrpcpb::Op;
use serde::Serialize;
use test_cloud_server::{client::ClusterClient, util::Mutation};

use crate::{
    cluster::StressCluster,
    config::StressConfig,
    error_injection,
    pending::PendingTracker,
    refstore::RefStore,
    state_validator,
    workload::{make_user_key, parse_user_key_num, Operation, WorkloadGenerator},
};

// =============================================================================
// Types
// =============================================================================

/// Per-thread workload context.
///
/// Groups the generator and pending tracker for a single thread.
struct ThreadContext {
    generator: WorkloadGenerator,
    pending: PendingTracker,
}

impl ThreadContext {
    fn new(thread_id: u32, config: &StressConfig, seed: u64) -> Self {
        Self {
            generator: WorkloadGenerator::new(thread_id, config, seed),
            pending: PendingTracker::new(&config.pending_dir, thread_id),
        }
    }
}

struct SyncCoordinator {
    gate: Mutex<()>,
}

struct SyncMetrics {
    refstore_sync: Duration,
    pending_clear: Duration,
}

impl SyncCoordinator {
    fn new() -> Self {
        Self {
            gate: Mutex::new(()),
        }
    }

    fn sync_refstore(&self, refstore: &RefStore, pending: &PendingTracker) -> Option<SyncMetrics> {
        let _guard = self.gate.lock().unwrap();
        let sync_start = Instant::now();
        match refstore.sync() {
            Ok(()) => {
                let refstore_sync = sync_start.elapsed();
                // Only clear the calling thread's pending file.
                //
                // Why not clear all threads' pending files?
                // - Avoids false positives in Delete/tombstone scenarios:
                //   If Thread 1's pending is cleared by Thread 0's sync,
                //   and Thread 1's delete creates a tombstone in kvengine
                //   but hasn't deleted from RefStore yet, validation would
                //   see RefStore has key but kvengine returns None (tombstone)
                //   → false positive.
                // - Preserves pending semantics: pending files indicate
                //   in-flight operations that may be in inconsistent state.
                //   Only the thread that completed its sync should clear
                //   its own pending.
                //
                // Trade-off: Slightly larger blind spot for keys that were
                // synced by this thread but belong to other threads.
                // This is acceptable because we prioritize avoiding false
                // positives over minimizing blind spot.
                let clear_start = Instant::now();
                pending.clear();
                let pending_clear = clear_start.elapsed();
                Some(SyncMetrics {
                    refstore_sync,
                    pending_clear,
                })
            }
            Err(e) => {
                warn!("RefStore sync failed"; "error" => ?e);
                None
            }
        }
    }
}

const KEY_LOCK_SHARDS: usize = 1024;
const OPS_STATS_DIR_NAME: &str = "ops_stats";
const STATS_FLUSH_INTERVAL_OPS: u64 = 1000;
const EFFECT_SAMPLE_LIMIT: u64 = 3;
const WORKER_READY_NAME: &str = "worker_ready";
const GC_STATS_FILE_NAME: &str = "gc_stats.json";

/// Key-level locking to keep shared-keyspace operations ordered per key.
struct KeyLock {
    shards: Vec<Mutex<()>>,
}

struct KeyLockGuard<'a> {
    _guards: Vec<std::sync::MutexGuard<'a, ()>>,
}

fn find_cse_ctl() -> Option<PathBuf> {
    if let Ok(path) = std::env::var("CARGO_BIN_EXE_cse-ctl") {
        let candidate = PathBuf::from(path);
        if candidate.exists() {
            return Some(candidate);
        }
    }
    if let Some(paths) = std::env::var_os("PATH") {
        for path in std::env::split_paths(&paths) {
            let candidate = path.join("cse-ctl");
            if candidate.exists() {
                return Some(candidate);
            }
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(debug_dir) = exe.parent().and_then(|p| p.parent()) {
            let candidate = debug_dir.join("cse-ctl");
            if candidate.exists() {
                return Some(candidate);
            }
        }
    }
    None
}

fn format_readable_duration(duration: Duration) -> String {
    format!("{}s", duration.as_secs())
}

fn append_dfs_gc_args(cmd: &mut Command, config_path: &PathBuf, config: &StressConfig) {
    cmd.arg("--config").arg(config_path);
    cmd.arg("--start-time-safe-interval")
        .arg(format_readable_duration(
            config.dfs_gc_start_time_safe_interval,
        ));
    if let Some(lifetime) = config.dfs_gc_lifetime {
        cmd.arg("--gc-lifetime")
            .arg(format_readable_duration(lifetime));
    }
}

fn run_dfs_gc(ctl_path: &PathBuf, config_path: &PathBuf, config: &StressConfig) -> Result<()> {
    let mut cmd = Command::new(ctl_path);
    cmd.arg("dfs-gc");
    append_dfs_gc_args(&mut cmd, config_path, config);
    let status = cmd.status();
    match status {
        Ok(status) if status.success() => return Ok(()),
        Ok(status) => {
            warn!(
                "dfs-gc failed with dfs-gc subcommand";
                "status" => ?status
            );
        }
        Err(err) => {
            warn!(
                "dfs-gc failed to spawn dfs-gc subcommand";
                "error" => ?err
            );
        }
    }

    let mut cmd = Command::new(ctl_path);
    cmd.arg("dfsgc");
    append_dfs_gc_args(&mut cmd, config_path, config);
    let status = cmd.status();
    match status {
        Ok(status) if status.success() => Ok(()),
        Ok(status) => anyhow::bail!("dfsgc failed with status {:?}", status),
        Err(err) => Err(err.into()),
    }
}

fn spawn_gc_background(
    cluster: StressCluster,
    config: StressConfig,
    stop_at: Option<Instant>,
) -> Option<thread::JoinHandle<()>> {
    if config.gc_interval == Duration::ZERO && config.dfs_gc_interval == Duration::ZERO {
        return None;
    }

    let dfsgc_config_path = if config.dfs_gc_interval > Duration::ZERO {
        let path = config.data_dir.join("dfsgc.toml");
        match cluster.write_dfsgc_config(&path) {
            Ok(()) => Some(path),
            Err(err) => {
                warn!("Failed to write dfsgc config"; "error" => ?err);
                None
            }
        }
    } else {
        None
    };

    let cse_ctl = dfsgc_config_path
        .as_ref()
        .and_then(|_| find_cse_ctl());
    if dfsgc_config_path.is_some() && cse_ctl.is_none() {
        warn!("cse-ctl not found; dfs-gc disabled");
    }

    Some(thread::spawn(move || {
        let mut last_gc = Instant::now();
        let mut last_dfs_gc = Instant::now();
        let mut gc_runs = 0u64;
        let mut dfs_gc_runs = 0u64;
        loop {
            if let Some(deadline) = stop_at {
                if Instant::now() >= deadline {
                    break;
                }
            }

            if config.gc_interval > Duration::ZERO && last_gc.elapsed() >= config.gc_interval {
                info!("Triggering safepoint GC in background");
                if let Err(err) = cluster.trigger_gc() {
                    warn!("Background GC failed"; "error" => ?err);
                } else {
                    info!("Background GC completed");
                    last_gc = Instant::now();
                    gc_runs = gc_runs.saturating_add(1);
                    if let Err(err) = write_gc_stats_snapshot(
                        &config.data_dir,
                        &GcStatsSnapshot {
                            gc_runs,
                            dfs_gc_runs,
                        },
                    ) {
                        warn!("Failed to persist GC stats"; "error" => ?err);
                    }
                }
            }

            if let (Some(config_path), Some(ctl_path)) =
                (dfsgc_config_path.as_ref(), cse_ctl.as_ref())
            {
                if config.dfs_gc_interval > Duration::ZERO
                    && last_dfs_gc.elapsed() >= config.dfs_gc_interval
                {
                    info!("Triggering dfs-gc via cse-ctl");
                    match run_dfs_gc(ctl_path, config_path, &config) {
                        Ok(()) => {
                            info!("dfs-gc completed");
                            last_dfs_gc = Instant::now();
                            dfs_gc_runs = dfs_gc_runs.saturating_add(1);
                            if let Err(err) = write_gc_stats_snapshot(
                                &config.data_dir,
                                &GcStatsSnapshot {
                                    gc_runs,
                                    dfs_gc_runs,
                                },
                            ) {
                                warn!("Failed to persist GC stats"; "error" => ?err);
                            }
                        }
                        Err(err) => {
                            warn!("dfs-gc failed"; "error" => ?err);
                        }
                    }
                }
            }

            thread::sleep(Duration::from_secs(1));
        }
        info!("gc background thread exit");
    }))
}

impl KeyLock {
    fn new(shards: usize) -> Self {
        let shard_count = shards.max(1);
        let mut locks = Vec::with_capacity(shard_count);
        for _ in 0..shard_count {
            locks.push(Mutex::new(()));
        }
        Self { shards: locks }
    }

    fn lock_key(&self, key: &[u8]) -> KeyLockGuard<'_> {
        let idx = self.shard_for_key(key);
        KeyLockGuard {
            _guards: vec![self.shards[idx].lock().unwrap()],
        }
    }

    fn lock_keys(&self, keys: &[Vec<u8>]) -> KeyLockGuard<'_> {
        if keys.is_empty() {
            return KeyLockGuard { _guards: Vec::new() };
        }

        let mut shard_ids: Vec<usize> =
            keys.iter().map(|key| self.shard_for_key(key)).collect();
        shard_ids.sort_unstable();
        shard_ids.dedup();

        let mut guards = Vec::with_capacity(shard_ids.len());
        for idx in shard_ids {
            guards.push(self.shards[idx].lock().unwrap());
        }
        KeyLockGuard { _guards: guards }
    }

    fn lock_all(&self) -> KeyLockGuard<'_> {
        let mut guards = Vec::with_capacity(self.shards.len());
        for shard in &self.shards {
            guards.push(shard.lock().unwrap());
        }
        KeyLockGuard { _guards: guards }
    }

    fn shard_for_key(&self, key: &[u8]) -> usize {
        let mut hash = 0u64;
        for &byte in key {
            hash = hash.wrapping_mul(131).wrapping_add(byte as u64);
        }
        (hash as usize) % self.shards.len()
    }
}


/// Tracks operation counts for progress reporting.
#[derive(Default, Clone, Copy, Serialize)]
struct OpCounters {
    put: u64,
    delete: u64,
    get: u64,
    scan: u64,
    ingest: u64,
    flush: u64,
    compaction: u64,
    split: u64,
    merge: u64,
    batch_get: u64,
    batch_split: u64,
}

impl OpCounters {
    /// Record an operation and return its name if this is the first occurrence.
    fn record(&mut self, op: &Operation) -> Option<&'static str> {
        match op {
            Operation::Put { .. } => Self::bump(&mut self.put, "Put"),
            Operation::Delete { .. } => Self::bump(&mut self.delete, "Delete"),
            Operation::Get { .. } => Self::bump(&mut self.get, "Get"),
            Operation::Scan { .. } => Self::bump(&mut self.scan, "Scan"),
            Operation::Ingest { .. } => Self::bump(&mut self.ingest, "Ingest"),
            Operation::Flush { .. } => Self::bump(&mut self.flush, "Flush"),
            Operation::Compaction { .. } => Self::bump(&mut self.compaction, "Compaction"),
            Operation::Split { .. } => Self::bump(&mut self.split, "Split"),
            Operation::BatchSplit { .. } => Self::bump(&mut self.batch_split, "BatchSplit"),
            Operation::Merge { .. } => Self::bump(&mut self.merge, "Merge"),
            Operation::BatchGet { .. } => Self::bump(&mut self.batch_get, "BatchGet"),
        }
    }

    fn bump(counter: &mut u64, name: &'static str) -> Option<&'static str> {
        let first = *counter == 0;
        *counter += 1;
        first.then_some(name)
    }

    fn write_ops(&self) -> u64 {
        self.put + self.delete + self.ingest
    }

    fn read_ops(&self) -> u64 {
        self.get + self.scan + self.batch_get
    }

    fn merge(&mut self, other: &OpCounters) {
        self.put += other.put;
        self.delete += other.delete;
        self.get += other.get;
        self.scan += other.scan;
        self.ingest += other.ingest;
        self.flush += other.flush;
        self.compaction += other.compaction;
        self.split += other.split;
        self.merge += other.merge;
        self.batch_get += other.batch_get;
        self.batch_split += other.batch_split;
    }

    /// Log progress report.
    fn log_progress(
        &self,
        thread_id: u32,
        total_ops: u64,
        errors: u64,
        elapsed: f64,
        total_keys: u64,
    ) {
        let keys_per_sec = total_keys as f64 / elapsed;

        info!(
            "Progress";
            "thread" => thread_id,
            "total_ops" => total_ops,
            "put_ops" => self.put,
            "delete_ops" => self.delete,
            "get_ops" => self.get,
            "scan_ops" => self.scan,
            "ingest_ops" => self.ingest,
            "flush_ops" => self.flush,
            "compaction_ops" => self.compaction,
            "split_ops" => self.split,
            "batch_split_ops" => self.batch_split,
            "merge_ops" => self.merge,
            "batch_get_ops" => self.batch_get,
            "errors" => errors,
            "keys_per_sec" => format!("{:.0}", keys_per_sec),
            "elapsed_s" => format!("{:.1}", elapsed)
        );
    }
}

#[derive(Clone, Copy)]
enum OpKind {
    Put,
    Delete,
    Get,
    Scan,
    Ingest,
    Flush,
    Compaction,
    Split,
    Merge,
    BatchGet,
    BatchSplit,
}

impl OpKind {
    fn from_op(op: &Operation) -> Self {
        match op {
            Operation::Put { .. } => OpKind::Put,
            Operation::Delete { .. } => OpKind::Delete,
            Operation::Get { .. } => OpKind::Get,
            Operation::Scan { .. } => OpKind::Scan,
            Operation::Ingest { .. } => OpKind::Ingest,
            Operation::Flush { .. } => OpKind::Flush,
            Operation::Compaction { .. } => OpKind::Compaction,
            Operation::Split { .. } => OpKind::Split,
            Operation::Merge { .. } => OpKind::Merge,
            Operation::BatchGet { .. } => OpKind::BatchGet,
            Operation::BatchSplit { .. } => OpKind::BatchSplit,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            OpKind::Put => "put",
            OpKind::Delete => "delete",
            OpKind::Get => "get",
            OpKind::Scan => "scan",
            OpKind::Ingest => "ingest",
            OpKind::Flush => "flush",
            OpKind::Compaction => "compaction",
            OpKind::Split => "split",
            OpKind::Merge => "merge",
            OpKind::BatchGet => "batch_get",
            OpKind::BatchSplit => "batch_split",
        }
    }
}

#[derive(Default, Clone, Copy, Serialize)]
struct ErrorCounters {
    put: u64,
    delete: u64,
    get: u64,
    scan: u64,
    ingest: u64,
    flush: u64,
    compaction: u64,
    split: u64,
    merge: u64,
    batch_get: u64,
    batch_split: u64,
}

impl ErrorCounters {
    fn record(&mut self, op_kind: OpKind) {
        match op_kind {
            OpKind::Put => self.put += 1,
            OpKind::Delete => self.delete += 1,
            OpKind::Get => self.get += 1,
            OpKind::Scan => self.scan += 1,
            OpKind::Ingest => self.ingest += 1,
            OpKind::Flush => self.flush += 1,
            OpKind::Compaction => self.compaction += 1,
            OpKind::Split => self.split += 1,
            OpKind::Merge => self.merge += 1,
            OpKind::BatchGet => self.batch_get += 1,
            OpKind::BatchSplit => self.batch_split += 1,
        }
    }

    fn merge(&mut self, other: &ErrorCounters) {
        self.put += other.put;
        self.delete += other.delete;
        self.get += other.get;
        self.scan += other.scan;
        self.ingest += other.ingest;
        self.flush += other.flush;
        self.compaction += other.compaction;
        self.split += other.split;
        self.merge += other.merge;
        self.batch_get += other.batch_get;
        self.batch_split += other.batch_split;
    }

    fn as_pairs(&self) -> [(&'static str, u64); 11] {
        [
            (OpKind::Put.as_str(), self.put),
            (OpKind::Delete.as_str(), self.delete),
            (OpKind::Get.as_str(), self.get),
            (OpKind::Scan.as_str(), self.scan),
            (OpKind::Ingest.as_str(), self.ingest),
            (OpKind::Flush.as_str(), self.flush),
            (OpKind::Compaction.as_str(), self.compaction),
            (OpKind::Split.as_str(), self.split),
            (OpKind::Merge.as_str(), self.merge),
            (OpKind::BatchGet.as_str(), self.batch_get),
            (OpKind::BatchSplit.as_str(), self.batch_split),
        ]
    }
}

const MAX_ERROR_SAMPLES: usize = 8;

#[derive(Default, Clone)]
struct ErrorSamples {
    counts: BTreeMap<String, u64>,
}

impl ErrorSamples {
    fn record(&mut self, error: &Error) {
        let message = format!("{:?}", error);
        if let Some(count) = self.counts.get_mut(&message) {
            *count += 1;
            return;
        }
        if self.counts.len() >= MAX_ERROR_SAMPLES {
            return;
        }
        self.counts.insert(message, 1);
    }

    fn merge(&mut self, other: &ErrorSamples) {
        for (message, count) in &other.counts {
            if let Some(existing) = self.counts.get_mut(message) {
                *existing += count;
                continue;
            }
            if self.counts.len() >= MAX_ERROR_SAMPLES {
                continue;
            }
            self.counts.insert(message.clone(), *count);
        }
    }

    fn top_samples(&self, limit: usize) -> Vec<(String, u64)> {
        let mut samples: Vec<(String, u64)> = self
            .counts
            .iter()
            .map(|(message, count)| (message.clone(), *count))
            .collect();
        samples.sort_by(|a, b| b.1.cmp(&a.1));
        samples.truncate(limit);
        samples
    }
}

#[derive(Default, Clone, Copy, Serialize)]
struct EffectCounters {
    split_effective: u64,
    split_no_effect: u64,
    merge_effective: u64,
    merge_no_effect: u64,
    batch_split_no_effect: u64,
    ingest_sst_changed: u64,
    ingest_sst_unchanged: u64,
    ingest_sst_errors: u64,
    flush_sst_changed: u64,
    flush_sst_unchanged: u64,
    flush_sst_errors: u64,
    compaction_sst_changed: u64,
    compaction_sst_unchanged: u64,
    compaction_sst_errors: u64,
}

impl EffectCounters {
    fn ingest_checks(&self) -> u64 {
        self.ingest_sst_changed + self.ingest_sst_unchanged + self.ingest_sst_errors
    }

    fn flush_checks(&self) -> u64 {
        self.flush_sst_changed + self.flush_sst_unchanged + self.flush_sst_errors
    }

    fn compaction_checks(&self) -> u64 {
        self.compaction_sst_changed + self.compaction_sst_unchanged + self.compaction_sst_errors
    }
}

#[derive(Clone, Copy)]
enum WriteKeyKind {
    Put,
    Delete,
    Ingest,
}

#[derive(Default, Clone, Copy)]
struct WriteKeyCounters {
    put: u64,
    delete: u64,
    ingest: u64,
}

impl WriteKeyCounters {
    fn add(&mut self, kind: WriteKeyKind, keys: u64) {
        match kind {
            WriteKeyKind::Put => self.put += keys,
            WriteKeyKind::Delete => self.delete += keys,
            WriteKeyKind::Ingest => self.ingest += keys,
        }
    }

    fn merge(&mut self, other: &WriteKeyCounters) {
        self.put += other.put;
        self.delete += other.delete;
        self.ingest += other.ingest;
    }
}

/// Runtime statistics for the workload loop.
struct WorkloadStats {
    attempts_total: u64,
    ops_count: u64,
    errors: u64,
    error_counters: ErrorCounters,
    error_samples: ErrorSamples,
    ops_since_sync: u64,
    counters: OpCounters,
    effect_counters: EffectCounters,
    write_keys: u64,
    write_key_counters: WriteKeyCounters,
    op_time: Duration,
    write_op_time: Duration,
    read_op_time: Duration,
    other_op_time: Duration,
    pending_flush_time: Duration,
    kv_write_time: Duration,
    refstore_write_time: Duration,
    refstore_sync_time: Duration,
    pending_clear_time: Duration,
    start_time: std::time::Instant,
    batch_split_region_hist: BTreeMap<u64, u64>,
}

impl WorkloadStats {
    fn new() -> Self {
        Self {
            attempts_total: 0,
            ops_count: 0,
            errors: 0,
            error_counters: ErrorCounters::default(),
            error_samples: ErrorSamples::default(),
            ops_since_sync: 0,
            counters: OpCounters::default(),
            effect_counters: EffectCounters::default(),
            write_keys: 0,
            write_key_counters: WriteKeyCounters::default(),
            op_time: Duration::ZERO,
            write_op_time: Duration::ZERO,
            read_op_time: Duration::ZERO,
            other_op_time: Duration::ZERO,
            pending_flush_time: Duration::ZERO,
            kv_write_time: Duration::ZERO,
            refstore_write_time: Duration::ZERO,
            refstore_sync_time: Duration::ZERO,
            pending_clear_time: Duration::ZERO,
            start_time: std::time::Instant::now(),
            batch_split_region_hist: BTreeMap::new(),
        }
    }

    fn record_attempt(&mut self) {
        self.attempts_total += 1;
    }

    fn record_success(&mut self, is_write_op: bool) {
        self.ops_count += 1;
        if is_write_op {
            self.ops_since_sync += 1;
        }
    }

    fn record_error(&mut self, op_kind: OpKind, error: &Error) {
        self.errors += 1;
        self.error_counters.record(op_kind);
        self.error_samples.record(error);
    }

    fn record_op_latency(&mut self, category: OpCategory, success: bool, elapsed: Duration) {
        if !success {
            return;
        }
        self.op_time += elapsed;
        match category {
            OpCategory::Write => self.write_op_time += elapsed,
            OpCategory::Read => self.read_op_time += elapsed,
            OpCategory::Other => self.other_op_time += elapsed,
        }
    }

    fn add_write_keys(&mut self, kind: WriteKeyKind, keys: u64) {
        self.write_keys += keys;
        self.write_key_counters.add(kind, keys);
    }

    fn add_pending_flush_time(&mut self, elapsed: Duration) {
        self.pending_flush_time += elapsed;
    }

    fn add_kv_write_time(&mut self, elapsed: Duration) {
        self.kv_write_time += elapsed;
    }

    fn add_refstore_write_time(&mut self, elapsed: Duration) {
        self.refstore_write_time += elapsed;
    }

    fn record_sync_time(&mut self, metrics: SyncMetrics) {
        self.refstore_sync_time += metrics.refstore_sync;
        self.pending_clear_time += metrics.pending_clear;
    }

    fn record_batch_split_regions(&mut self, regions: u64) {
        if regions == 0 {
            return;
        }
        let entry = self.batch_split_region_hist.entry(regions).or_insert(0);
        *entry += 1;
    }

    fn record_batch_split_no_effect(&mut self) {
        self.effect_counters.batch_split_no_effect += 1;
    }

    fn record_split_effect(&mut self, before: usize, after: usize) {
        if after > before {
            self.effect_counters.split_effective += 1;
        } else {
            self.effect_counters.split_no_effect += 1;
        }
    }

    fn record_merge_effect(&mut self, merged: bool) {
        if merged {
            self.effect_counters.merge_effective += 1;
        } else {
            self.effect_counters.merge_no_effect += 1;
        }
    }

    fn should_sample_sst_effect(&self, kind: SstEffectKind) -> bool {
        let checks = match kind {
            SstEffectKind::Ingest => self.effect_counters.ingest_checks(),
            SstEffectKind::Flush => self.effect_counters.flush_checks(),
            SstEffectKind::Compaction => self.effect_counters.compaction_checks(),
        };
        checks < EFFECT_SAMPLE_LIMIT
    }

    fn record_sst_effect(&mut self, kind: SstEffectKind, changed: bool) {
        match (kind, changed) {
            (SstEffectKind::Ingest, true) => self.effect_counters.ingest_sst_changed += 1,
            (SstEffectKind::Ingest, false) => self.effect_counters.ingest_sst_unchanged += 1,
            (SstEffectKind::Flush, true) => self.effect_counters.flush_sst_changed += 1,
            (SstEffectKind::Flush, false) => self.effect_counters.flush_sst_unchanged += 1,
            (SstEffectKind::Compaction, true) => {
                self.effect_counters.compaction_sst_changed += 1
            }
            (SstEffectKind::Compaction, false) => {
                self.effect_counters.compaction_sst_unchanged += 1
            }
        }
    }

    fn record_sst_error(&mut self, kind: SstEffectKind) {
        match kind {
            SstEffectKind::Ingest => self.effect_counters.ingest_sst_errors += 1,
            SstEffectKind::Flush => self.effect_counters.flush_sst_errors += 1,
            SstEffectKind::Compaction => self.effect_counters.compaction_sst_errors += 1,
        }
    }

    fn reset_sync_counter(&mut self) {
        self.ops_since_sync = 0;
    }

    fn should_sync(&self, threshold: u64) -> bool {
        self.ops_since_sync >= threshold
    }

    fn should_log_progress(&self) -> bool {
        self.ops_count % 100 == 0
    }

    fn should_persist_stats(&self) -> bool {
        self.attempts_total > 0 && self.attempts_total % STATS_FLUSH_INTERVAL_OPS == 0
    }

    fn log_progress(&self, thread_id: u32) {
        let elapsed = self.start_time.elapsed().as_secs_f64();
        self.counters.log_progress(
            thread_id,
            self.ops_count,
            self.errors,
            elapsed,
            self.write_keys,
        );
    }

    fn into_report(self) -> ThreadReport {
        ThreadReport {
            elapsed: self.start_time.elapsed(),
            ops: self.ops_count,
            errors: self.errors,
            error_counters: self.error_counters,
            error_samples: self.error_samples,
            counters: self.counters,
            write_keys: self.write_keys,
            write_key_counters: self.write_key_counters,
            op_time: self.op_time,
            write_op_time: self.write_op_time,
            read_op_time: self.read_op_time,
            other_op_time: self.other_op_time,
            pending_flush_time: self.pending_flush_time,
            kv_write_time: self.kv_write_time,
            refstore_write_time: self.refstore_write_time,
            refstore_sync_time: self.refstore_sync_time,
            pending_clear_time: self.pending_clear_time,
            batch_split_region_hist: self.batch_split_region_hist,
        }
    }
}

#[derive(Serialize)]
struct OpStatsSnapshot {
    thread_id: u32,
    elapsed_ms: u64,
    ops_attempt_total: u64,
    ops_success_total: u64,
    attempts: OpCounters,
    errors: ErrorCounters,
    batch_split_region_hist: BTreeMap<u64, u64>,
    effect_counters: EffectCounters,
    failpoint_hits_total: u64,
    failpoint_hits_by_name: BTreeMap<String, u64>,
}

impl OpStatsSnapshot {
    fn from_stats(thread_id: u32, stats: &WorkloadStats) -> Self {
        let failpoint_hits_total = engine_error_injection::failpoint_hits_total();
        let failpoint_hits_by_name = engine_error_injection::failpoint_hits_by_name();
        Self {
            thread_id,
            elapsed_ms: stats.start_time.elapsed().as_millis() as u64,
            ops_attempt_total: stats.attempts_total,
            ops_success_total: stats.ops_count,
            attempts: stats.counters,
            errors: stats.error_counters,
            batch_split_region_hist: stats.batch_split_region_hist.clone(),
            effect_counters: stats.effect_counters,
            failpoint_hits_total,
            failpoint_hits_by_name,
        }
    }
}

#[derive(Serialize)]
struct GcStatsSnapshot {
    gc_runs: u64,
    dfs_gc_runs: u64,
}

#[derive(Clone, Copy)]
enum SstEffectKind {
    Ingest,
    Flush,
    Compaction,
}

impl SstEffectKind {
    fn as_str(&self) -> &'static str {
        match self {
            SstEffectKind::Ingest => "ingest",
            SstEffectKind::Flush => "flush",
            SstEffectKind::Compaction => "compaction",
        }
    }
}

#[derive(Clone, Copy)]
enum OpCategory {
    Write,
    Read,
    Other,
}

fn op_category(op: &Operation) -> OpCategory {
    match op {
        Operation::Put { .. }
        | Operation::Delete { .. }
        | Operation::Ingest { .. } => OpCategory::Write,
        Operation::Get { .. } | Operation::BatchGet { .. } | Operation::Scan { .. } => {
            OpCategory::Read
        }
        Operation::Flush { .. }
        | Operation::Compaction { .. }
        | Operation::Split { .. }
        | Operation::BatchSplit { .. }
        | Operation::Merge { .. } => OpCategory::Other,
    }
}

struct ThreadReport {
    elapsed: Duration,
    ops: u64,
    errors: u64,
    error_counters: ErrorCounters,
    error_samples: ErrorSamples,
    counters: OpCounters,
    write_keys: u64,
    write_key_counters: WriteKeyCounters,
    op_time: Duration,
    write_op_time: Duration,
    read_op_time: Duration,
    other_op_time: Duration,
    pending_flush_time: Duration,
    kv_write_time: Duration,
    refstore_write_time: Duration,
    refstore_sync_time: Duration,
    pending_clear_time: Duration,
    batch_split_region_hist: BTreeMap<u64, u64>,
}

struct PerfTotals {
    elapsed: Duration,
    ops: u64,
    errors: u64,
    error_counters: ErrorCounters,
    error_samples: ErrorSamples,
    counters: OpCounters,
    write_keys: u64,
    write_key_counters: WriteKeyCounters,
    op_time: Duration,
    write_op_time: Duration,
    read_op_time: Duration,
    other_op_time: Duration,
    pending_flush_time: Duration,
    kv_write_time: Duration,
    refstore_write_time: Duration,
    refstore_sync_time: Duration,
    pending_clear_time: Duration,
    batch_split_region_hist: BTreeMap<u64, u64>,
}

impl PerfTotals {
    fn from_reports(reports: &[ThreadReport]) -> Self {
        let mut totals = PerfTotals {
            elapsed: Duration::ZERO,
            ops: 0,
            errors: 0,
            error_counters: ErrorCounters::default(),
            error_samples: ErrorSamples::default(),
            counters: OpCounters::default(),
            write_keys: 0,
            write_key_counters: WriteKeyCounters::default(),
            op_time: Duration::ZERO,
            write_op_time: Duration::ZERO,
            read_op_time: Duration::ZERO,
            other_op_time: Duration::ZERO,
            pending_flush_time: Duration::ZERO,
            kv_write_time: Duration::ZERO,
            refstore_write_time: Duration::ZERO,
            refstore_sync_time: Duration::ZERO,
            pending_clear_time: Duration::ZERO,
            batch_split_region_hist: BTreeMap::new(),
        };

        for report in reports {
            if report.elapsed > totals.elapsed {
                totals.elapsed = report.elapsed;
            }
            totals.ops += report.ops;
            totals.errors += report.errors;
            totals.error_counters.merge(&report.error_counters);
            totals.error_samples.merge(&report.error_samples);
            totals.counters.merge(&report.counters);
            totals.write_keys += report.write_keys;
            totals.write_key_counters.merge(&report.write_key_counters);
            totals.op_time += report.op_time;
            totals.write_op_time += report.write_op_time;
            totals.read_op_time += report.read_op_time;
            totals.other_op_time += report.other_op_time;
            totals.pending_flush_time += report.pending_flush_time;
            totals.kv_write_time += report.kv_write_time;
            totals.refstore_write_time += report.refstore_write_time;
            totals.refstore_sync_time += report.refstore_sync_time;
            totals.pending_clear_time += report.pending_clear_time;
            merge_histogram(&mut totals.batch_split_region_hist, &report.batch_split_region_hist);
        }

        totals
    }
}

fn merge_histogram(target: &mut BTreeMap<u64, u64>, source: &BTreeMap<u64, u64>) {
    for (regions, count) in source {
        let entry = target.entry(*regions).or_insert(0);
        *entry += count;
    }
}

fn format_perf_report(config: &StressConfig, reports: &[ThreadReport]) -> String {
    let totals = PerfTotals::from_reports(reports);
    let elapsed_s = totals.elapsed.as_secs_f64().max(0.000_001);
    let write_ops = totals.counters.write_ops();
    let read_ops = totals.counters.read_ops();
    let other_ops = totals.ops.saturating_sub(write_ops + read_ops);
    let ops_per_sec = |count: u64| count as f64 / elapsed_s;
    let keys_per_sec = |keys: u64| keys as f64 / elapsed_s;
    let keys_per_op = |keys: u64, ops: u64| {
        if ops == 0 {
            0.0
        } else {
            keys as f64 / ops as f64
        }
    };

    let avg_op_ms = avg_ms(totals.op_time, totals.ops);
    let avg_write_op_ms = avg_ms(totals.write_op_time, write_ops);
    let avg_read_op_ms = avg_ms(totals.read_op_time, read_ops);

    let pending_flush_ms = duration_ms(totals.pending_flush_time);
    let kv_write_ms = duration_ms(totals.kv_write_time);
    let refstore_write_ms = duration_ms(totals.refstore_write_time);
    let refstore_sync_ms = duration_ms(totals.refstore_sync_time);
    let pending_clear_ms = duration_ms(totals.pending_clear_time);

    let mut lines = Vec::new();
    lines.push("stress_performance_report".to_string());
    lines.push("summary:".to_string());
    lines.push(format!("  - duration_s: {:.1}", elapsed_s));
    lines.push(format!("  - threads: {}", config.threads));
    lines.push(format!(
        "  - total_ops: {} ({:.1} ops/s, wall_clock)",
        totals.ops,
        ops_per_sec(totals.ops)
    ));
    lines.push(format!(
        "  - write_keys: {} ({:.1} keys/s, wall_clock)",
        totals.write_keys,
        keys_per_sec(totals.write_keys)
    ));
    lines.push(format!("  - errors: {}", totals.errors));
    if totals.errors > 0 {
        lines.push("errors_by_op:".to_string());
        for (name, count) in totals.error_counters.as_pairs() {
            if count > 0 {
                lines.push(format!("  - {}: {}", name, count));
            }
        }
        let samples = totals.error_samples.top_samples(5);
        if !samples.is_empty() {
            lines.push("error_samples:".to_string());
            for (message, count) in samples {
                lines.push(format!("  - count={} error={}", count, message));
            }
        }
    }
    lines.push("throughput (wall_clock):".to_string());
    lines.push(format!(
        "  - write_ops: {} ({:.1} ops/s)",
        write_ops,
        ops_per_sec(write_ops)
    ));
    lines.push(format!(
        "  - read_ops: {} ({:.1} ops/s)",
        read_ops,
        ops_per_sec(read_ops)
    ));
    lines.push(format!(
        "  - other_ops: {} ({:.1} ops/s)",
        other_ops,
        ops_per_sec(other_ops)
    ));
    lines.push("write_keys_by_op (wall_clock):".to_string());
    for (name, ops, keys) in [
        ("put", totals.counters.put, totals.write_key_counters.put),
        ("delete", totals.counters.delete, totals.write_key_counters.delete),
        ("ingest", totals.counters.ingest, totals.write_key_counters.ingest),
    ] {
        lines.push(format!(
            "  - {}: ops={}, keys={}, keys/s={:.1}, keys/op={:.1}",
            name,
            ops,
            keys,
            keys_per_sec(keys),
            keys_per_op(keys, ops)
        ));
    }
    lines.push("latency_ms (avg per successful op):".to_string());
    lines.push(format!("  - overall: {:.3}", avg_op_ms));
    lines.push(format!("  - write: {:.3}", avg_write_op_ms));
    lines.push(format!("  - read: {:.3}", avg_read_op_ms));
    lines.push("write_path_ms (sum of write-op latency):".to_string());
    for (name, ms, duration) in [
        ("pending_flush", pending_flush_ms, totals.pending_flush_time),
        ("kv_write", kv_write_ms, totals.kv_write_time),
        ("refstore_write", refstore_write_ms, totals.refstore_write_time),
        ("refstore_sync", refstore_sync_ms, totals.refstore_sync_time),
        ("pending_clear", pending_clear_ms, totals.pending_clear_time),
    ] {
        lines.push(format!(
            "  - {}: {:.1} ms ({:.1}%)",
            name,
            ms,
            percent(duration, totals.write_op_time)
        ));
    }
    lines.push("ops_breakdown:".to_string());
    for (name, count) in [
        ("put", totals.counters.put),
        ("delete", totals.counters.delete),
        ("get", totals.counters.get),
        ("scan", totals.counters.scan),
        ("ingest", totals.counters.ingest),
        ("flush", totals.counters.flush),
        ("compaction", totals.counters.compaction),
        ("split", totals.counters.split),
        ("merge", totals.counters.merge),
        ("batch_get", totals.counters.batch_get),
        ("batch_split", totals.counters.batch_split),
    ] {
        lines.push(format!("  - {}: {}", name, count));
    }
    lines.push("run_config:".to_string());
    lines.push(format!("  - key_range: {}", config.key_range));
    lines.push(format!("  - shared_keyspace: {}", config.shared_keyspace));
    lines.push(format!(
        "  - key_distribution: {}",
        config.key_distribution.as_str()
    ));
    lines.push(format!("  - hot_key_percent: {}", config.hot_key_percent));
    lines.push(format!("  - hot_op_percent: {}", config.hot_op_percent));
    lines.push(format!("  - zipf_exponent: {:.2}", config.zipf_exponent));
    lines.push(format!("  - value_size_min: {}", config.value_size_min));
    lines.push(format!("  - value_size_max: {}", config.value_size_max));
    lines.push(format!("  - write_batch_min: {}", config.write_batch_min));
    lines.push(format!("  - write_batch_max: {}", config.write_batch_max));
    lines.push(format!("  - op_mix_put_pct: {}", config.op_mix_put_pct));
    lines.push(format!("  - op_mix_get_pct: {}", config.op_mix_get_pct));
    lines.push(format!("  - op_mix_delete_pct: {}", config.op_mix_delete_pct));
    lines.push(format!("  - op_mix_scan_pct: {}", config.op_mix_scan_pct));
    lines.push(format!(
        "  - op_mix_batch_get_pct: {}",
        config.op_mix_batch_get_pct
    ));
    lines.push(format!(
        "  - ops_per_refstore_sync: {}",
        config.ops_per_refstore_sync
    ));
    lines.push(format!("  - write_only: {}", config.write_only));
    lines.join("\n")
}

fn avg_ms(total: Duration, count: u64) -> f64 {
    if count == 0 {
        return 0.0;
    }
    duration_ms(total) / count as f64
}

fn duration_ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

fn percent(part: Duration, total: Duration) -> f64 {
    if total.as_nanos() == 0 {
        return 0.0;
    }
    (part.as_secs_f64() / total.as_secs_f64()) * 100.0
}

fn write_perf_report(data_dir: &std::path::Path, report: &str) -> std::io::Result<()> {
    let path = data_dir.join("perf_report.txt");
    std::fs::write(path, report.as_bytes())
}

fn write_ops_stats_snapshot(
    data_dir: &std::path::Path,
    snapshot: &OpStatsSnapshot,
) -> Result<()> {
    let stats_dir = data_dir.join(OPS_STATS_DIR_NAME);
    std::fs::create_dir_all(&stats_dir).context("create ops_stats dir failed")?;
    let path = stats_dir.join(format!("thread_{}.json", snapshot.thread_id));
    let payload = serde_json::to_vec(snapshot).context("serialize ops stats failed")?;
    std::fs::write(&path, payload).context("write ops stats failed")?;
    Ok(())
}

fn write_gc_stats_snapshot(data_dir: &Path, snapshot: &GcStatsSnapshot) -> Result<()> {
    let path = data_dir.join(GC_STATS_FILE_NAME);
    let payload = serde_json::to_vec(snapshot).context("serialize gc stats failed")?;
    fs::write(&path, payload).context("write gc stats failed")?;
    Ok(())
}

fn write_worker_ready(data_dir: &Path) -> Result<()> {
    let path = data_dir.join(WORKER_READY_NAME);
    fs::write(&path, b"ready").context("write worker_ready failed")?;
    Ok(())
}

fn scan_end_key(start_key: &[u8], limit: usize) -> Vec<u8> {
    parse_user_key_num(start_key)
        .map(|start_num| make_user_key(start_num.saturating_add(limit as u64)))
        .unwrap_or_else(|| vec![0xFFu8; 32])
}

/// Run the worker subprocess.
pub fn run_worker() -> Result<()> {
    let mut config = StressConfig::from_args();
    config.validate()?;

    let has_existing_data = config.data_dir.join("db").exists();

    // Finalize and save config only on first run (not restart after crash)
    // and only if not loaded from an explicit config file.
    if !has_existing_data && !StressConfig::has_config_file_arg() {
        config.finalize_and_save(&config.data_dir.clone())?;
    }

    let mut cluster = StressCluster::new(&config)?;
    if has_existing_data {
        cluster.start_for_restart()?;
    } else {
        cluster.start()?;
    }

    let refstore = RefStore::new_or_reopen(&config.refstore_path)?;

    info!(
        "Worker started";
        "threads" => config.threads,
        "write_batch_min" => config.write_batch_min,
        "write_batch_max" => config.write_batch_max
    );

    run_workload_loop(&cluster, &refstore, &config);
    if !config.fault_mode.is_blackbox() {
        cluster.stop();
    }

    Ok(())
}

/// Minimum operations before enabling failpoints to ensure data is persisted.
const WARMUP_OPS_BEFORE_FAILPOINT: u64 = 100;

/// Run warm-up phase to ensure data is persisted before failpoint injection.
///
/// This prevents the scenario where failpoints trigger before any data is written,
/// causing the cluster to crash with zero regions.
fn run_warmup_phase(cluster: &StressCluster, refstore: &RefStore, config: &StressConfig) {
    info!(
        "Starting warm-up phase";
        "ops" => WARMUP_OPS_BEFORE_FAILPOINT
    );

    let mut client = cluster.new_client().expect("failed to create client for warm-up");
    let seed = config.seed.unwrap_or(0);
    let mut generator = WorkloadGenerator::new(0, config, seed);

    let mut write_count = 0u64;
    for i in 0..WARMUP_OPS_BEFORE_FAILPOINT {
        let op = generator.next_op();
        match op {
            Operation::Put { key, value, .. } => {
                let mut mutation = Mutation::default();
                mutation.op = Op::Put;
                mutation.key = Bytes::from(key.clone());
                mutation.value = Bytes::from(value.clone());

                if let Err(e) = client.kv_mutate(vec![mutation]) {
                    warn!("Warm-up put failed"; "error" => ?e, "op" => i);
                    continue;
                }
                if let Err(e) = refstore.put_batch(&[(key, value)]) {
                    warn!("Warm-up refstore update failed"; "error" => ?e);
                }
                write_count += 1;
            }
            Operation::Delete { key, .. } => {
                let mut mutation = Mutation::default();
                mutation.op = Op::Del;
                mutation.key = Bytes::from(key.clone());

                if let Err(e) = client.kv_mutate(vec![mutation]) {
                    warn!("Warm-up delete failed"; "error" => ?e, "op" => i);
                    continue;
                }
                if let Err(e) = refstore.delete_batch(&[key]) {
                    warn!("Warm-up refstore update failed"; "error" => ?e);
                }
                write_count += 1;
            }
            _ => {
                // Skip non-write operations during warm-up
            }
        }
    }

    // Sync refstore to ensure data is persisted
    if let Err(e) = refstore.sync() {
        warn!("Warm-up refstore sync failed"; "error" => ?e);
    }

    // Flush all regions to ensure data is on disk
    if let Ok(region_ids) = cluster.get_region_ids() {
        for region_id in region_ids {
            if let Err(e) = cluster.flush(region_id) {
                warn!("Warm-up flush failed"; "error" => ?e, "region_id" => region_id);
            }
        }
    }

    info!(
        "Warm-up phase completed";
        "write_count" => write_count
    );
}

/// Run workload operations in a loop until process is killed.
fn run_workload_loop(cluster: &StressCluster, refstore: &RefStore, config: &StressConfig) {
    if config.threads == 0 {
        error!(
            "Worker thread count must be >= 1";
            "threads" => config.threads
        );
        return;
    }

    // For whitebox mode, run warm-up operations BEFORE enabling failpoints.
    // This ensures some data is persisted before crash injection begins.
    if config.fault_mode.is_whitebox() {
        run_warmup_phase(cluster, refstore, config);
    }

    // Enable deterministic failpoint gating for stress threads AFTER warm-up.
    if config.fault_mode.is_whitebox() {
        let seed = config.seed.unwrap_or(0);
        engine_error_injection::reset_failpoint_hits();
        engine_error_injection::enable_deterministic_with_seed(seed, config.failpoint_error_rate);
        error_injection::configure_deterministic_failpoints(config.failpoint_error_rate);
        info!(
            "Deterministic failpoints configured after warm-up";
            "rate" => config.failpoint_error_rate
        );
    }

    let sync_coordinator = Arc::new(SyncCoordinator::new());
    let key_lock = if config.shared_keyspace {
        let lock = Arc::new(KeyLock::new(KEY_LOCK_SHARDS));
        info!(
            "Shared keyspace lock enabled";
            "shards" => KEY_LOCK_SHARDS
        );
        Some(lock)
    } else {
        None
    };
    let stop_at = if config.fault_mode.is_none() || config.fault_mode.is_whitebox_only() {
        Some(Instant::now() + config.duration)
    } else {
        None
    };
    let use_stats = stop_at.is_some();
    let _gc_thread = spawn_gc_background(cluster.clone(), config.clone(), stop_at);
    let (stats_tx, stats_rx) = mpsc::channel();
    let (panic_tx, panic_rx) = mpsc::channel();
    let mut handles = Vec::new();

    for thread_id in 0..config.threads {
        let thread_cluster = cluster.clone();
        let client = cluster.new_client().expect("failed to create client");
        let thread_refstore = refstore.clone();
        let thread_config = config.clone();
        let thread_sync = sync_coordinator.clone();
        let thread_key_lock = key_lock.clone();
        let panic_tx = panic_tx.clone();
        let thread_stop_at = stop_at;
        let thread_stats_tx = if use_stats {
            Some(stats_tx.clone())
        } else {
            None
        };
        let thread_name = format!("stress-worker-{}", thread_id);

        let handle = std::thread::Builder::new()
            .name(thread_name)
            .spawn(move || {
                let result = catch_unwind(AssertUnwindSafe(|| {
                    run_workload_thread(
                        thread_id,
                        thread_cluster,
                        client,
                        thread_refstore,
                        thread_config,
                        thread_sync,
                        thread_key_lock,
                        thread_stop_at,
                        thread_stats_tx,
                    );
                }));

                if result.is_err() {
                    let _ = panic_tx.send(thread_id);
                }
            })
            .expect("failed to spawn worker thread");
        handles.push(handle);
    }

    if let Err(err) = write_worker_ready(&config.data_dir) {
        warn!("Failed to write worker_ready marker"; "error" => ?err);
    } else {
        info!("Worker ready marker written"; "path" => ?config.data_dir.join(WORKER_READY_NAME));
    }

    drop(panic_tx);
    if use_stats {
        drop(stats_tx);
        let mut reports = Vec::with_capacity(config.threads as usize);
        while reports.len() < config.threads as usize {
            if let Ok(thread_id) = panic_rx.try_recv() {
                error!("Worker thread panicked"; "thread" => thread_id);
                return;
            }

            match stats_rx.recv_timeout(Duration::from_millis(100)) {
                Ok(report) => reports.push(report),
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }

        for handle in handles {
            let _ = handle.join();
        }

        if reports.is_empty() {
            warn!("No performance report produced");
            return;
        }

        let report = format_perf_report(config, &reports);
        if let Err(err) = write_perf_report(&config.data_dir, &report) {
            warn!("Failed to write performance report"; "error" => ?err);
        } else {
            info!("Performance report written"; "path" => ?config.data_dir.join("perf_report.txt"));
        }
        return;
    }

    if let Ok(thread_id) = panic_rx.recv() {
        error!("Worker thread panicked"; "thread" => thread_id);
        std::process::exit(1);
    }
}

fn run_workload_thread(
    thread_id: u32,
    cluster: StressCluster,
    client: ClusterClient,
    refstore: RefStore,
    config: StressConfig,
    sync_coordinator: Arc<SyncCoordinator>,
    key_lock: Option<Arc<KeyLock>>,
    stop_at: Option<Instant>,
    stats_tx: Option<mpsc::Sender<ThreadReport>>,
) {
    let mut executor = OpExecutor::new(cluster, client, refstore.clone(), key_lock);
    let seed = config.seed.unwrap_or(1000);
    let mut context = ThreadContext::new(thread_id, &config, seed);
    let mut stats = WorkloadStats::new();

    if config.fault_mode.is_whitebox() {
        // Failpoint RNG uses the global seed for deterministic per-thread injection.
        engine_error_injection::init_thread(seed, config.failpoint_error_rate);
    }

    info!("Worker thread started"; "thread" => thread_id);

    loop {
        if let Some(deadline) = stop_at {
            if Instant::now() >= deadline {
                break;
            }
        }
        let op = context.generator.next_op();
        stats.record_attempt();

        if let Some(op_name) = stats.counters.record(&op) {
            info!("First occurrence"; "thread" => thread_id, "op" => op_name);
        }

        let op_kind = OpKind::from_op(&op);
        let category = op_category(&op);
        let is_write_op = matches!(category, OpCategory::Write);
        let op_start = Instant::now();
        let result = executor.execute(&context.pending, &mut stats, op);
        let success = result.is_ok();

        handle_op_result(
            result,
            op_kind,
            is_write_op,
            &mut stats,
            &refstore,
            &context.pending,
            &sync_coordinator,
            config.ops_per_refstore_sync,
        );
        stats.record_op_latency(category, success, op_start.elapsed());

        if stats.should_persist_stats() {
            let snapshot = OpStatsSnapshot::from_stats(thread_id, &stats);
            if let Err(err) = write_ops_stats_snapshot(&config.data_dir, &snapshot) {
                warn!("Failed to persist ops stats"; "error" => ?err);
            }
        }

        if stats.should_log_progress() {
            stats.log_progress(thread_id);
        }
    }

    let snapshot = OpStatsSnapshot::from_stats(thread_id, &stats);
    if let Err(err) = write_ops_stats_snapshot(&config.data_dir, &snapshot) {
        warn!("Failed to persist ops stats on shutdown"; "error" => ?err);
    }

    if let Some(stats_tx) = stats_tx {
        let _ = stats_tx.send(stats.into_report());
    }
}

fn handle_op_result(
    result: Result<()>,
    op_kind: OpKind,
    is_write_op: bool,
    stats: &mut WorkloadStats,
    refstore: &RefStore,
    pending: &PendingTracker,
    sync_coordinator: &SyncCoordinator,
    sync_threshold: u64,
) {
    match result {
        Ok(()) => {
            stats.record_success(is_write_op);
            if is_write_op && stats.should_sync(sync_threshold) {
                if let Some(metrics) = sync_coordinator.sync_refstore(refstore, pending) {
                    stats.record_sync_time(metrics);
                    stats.reset_sync_counter();
                }
            }
        }
        Err(e) => {
            stats.record_error(op_kind, &e);
            warn!("Op failed"; "op" => op_kind.as_str(), "error" => ?e);
            if is_write_op {
                if let Some(metrics) = sync_coordinator.sync_refstore(refstore, pending) {
                    stats.record_sync_time(metrics);
                    stats.reset_sync_counter();
                }
            }
        }
    }
}

// =============================================================================
// Operation Executor
// =============================================================================

/// Executes operations against the cluster with RefStore tracking.
///
/// Groups together the cluster, client, and refstore to reduce parameter
/// passing in operation methods.
struct OpExecutor {
    cluster: StressCluster,
    client: ClusterClient,
    refstore: RefStore,
    key_lock: Option<Arc<KeyLock>>,
}

impl OpExecutor {
    fn new(
        cluster: StressCluster,
        client: ClusterClient,
        refstore: RefStore,
        key_lock: Option<Arc<KeyLock>>,
    ) -> Self {
        Self {
            cluster,
            client,
            refstore,
            key_lock,
        }
    }

    /// Execute an operation with crash consistency tracking.
    fn execute(
        &mut self,
        pending: &PendingTracker,
        stats: &mut WorkloadStats,
        op: Operation,
    ) -> Result<()> {
        match op {
            // Write operations (update RefStore)
            Operation::Put {
                key,
                value,
                batch_size,
            } => self.put(pending, stats, key, value, batch_size),
            Operation::Delete { key, batch_size } => self.delete(pending, stats, key, batch_size),
            Operation::Ingest { keys, values } => self.ingest(pending, stats, keys, values),

            // Read operations (verify against RefStore)
            Operation::Get { key } => self.verify_get(&key),
            Operation::BatchGet { keys } => self.verify_batch_get(&keys),
            Operation::Scan {
                start_key,
                limit,
                reverse,
            } => self.verify_scan(&start_key, limit, reverse),

            // Storage operations
            Operation::Flush { region_selector } => self.flush(stats, region_selector),
            Operation::Compaction { region_selector } => self.compact(stats, region_selector),

            // Region operations
            Operation::Split { split_key } => self.split(stats, split_key),
            Operation::BatchSplit { split_keys } => self.batch_split(stats, split_keys),
            Operation::Merge {
                source_key,
                target_key,
            } => self.merge(stats, source_key, target_key),
        }
    }

    fn select_region_id(&self, selector: u64) -> Result<u64> {
        let mut region_ids = self.cluster.get_region_ids()?;
        if region_ids.is_empty() {
            bail!("no regions available for operation");
        }
        region_ids.sort_unstable();
        let idx = (selector % region_ids.len() as u64) as usize;
        Ok(region_ids[idx])
    }

    fn maybe_collect_sst_counts(
        &self,
        stats: &mut WorkloadStats,
        kind: SstEffectKind,
    ) -> Option<state_validator::SstCounts> {
        if !stats.should_sample_sst_effect(kind) {
            return None;
        }
        match state_validator::collect_sst_counts(&self.cluster) {
            Ok(counts) => Some(counts),
            Err(err) => {
                warn!(
                    "Failed to collect SST counts for effect sampling";
                    "op" => kind.as_str(),
                    "error" => ?err
                );
                stats.record_sst_error(kind);
                None
            }
        }
    }

    fn finalize_sst_effect(
        &self,
        stats: &mut WorkloadStats,
        kind: SstEffectKind,
        before: Option<state_validator::SstCounts>,
    ) {
        let before = match before {
            Some(counts) => counts,
            None => return,
        };
        match state_validator::collect_sst_counts(&self.cluster) {
            Ok(after) => {
                let changed = before.write != after.write
                    || before.lock != after.lock
                    || before.extra != after.extra
                    || before.total != after.total;
                stats.record_sst_effect(kind, changed);
            }
            Err(err) => {
                warn!(
                    "Failed to collect SST counts after operation";
                    "op" => kind.as_str(),
                    "error" => ?err
                );
                stats.record_sst_error(kind);
            }
        }
    }

    fn flush(&self, stats: &mut WorkloadStats, selector: u64) -> Result<()> {
        let before = self.maybe_collect_sst_counts(stats, SstEffectKind::Flush);
        let region_id = self.select_region_id(selector)?;
        self.cluster.flush(region_id)?;
        self.finalize_sst_effect(stats, SstEffectKind::Flush, before);
        Ok(())
    }

    fn compact(&self, stats: &mut WorkloadStats, selector: u64) -> Result<()> {
        let before = self.maybe_collect_sst_counts(stats, SstEffectKind::Compaction);
        let region_id = self.select_region_id(selector)?;
        self.cluster.compact(region_id)?;
        self.finalize_sst_effect(stats, SstEffectKind::Compaction, before);
        Ok(())
    }

    fn split(&self, stats: &mut WorkloadStats, split_key: Vec<u8>) -> Result<()> {
        let before = self.cluster.get_region_ids()?.len();
        self.cluster.split_region(&split_key)?;
        let after = self.cluster.get_region_ids()?.len();
        stats.record_split_effect(before, after);
        Ok(())
    }

    fn batch_split(&self, stats: &mut WorkloadStats, split_keys: Vec<Vec<u8>>) -> Result<()> {
        let regions = self.cluster.batch_split_regions(&split_keys)?;
        let region_count = regions.len() as u64;
        if region_count > 0 {
            stats.record_batch_split_regions(region_count);
        } else {
            stats.record_batch_split_no_effect();
        }
        Ok(())
    }

    fn merge(
        &self,
        stats: &mut WorkloadStats,
        source_key: Vec<u8>,
        target_key: Vec<u8>,
    ) -> Result<()> {
        let merged = self.cluster.merge_regions(&source_key, &target_key)?;
        stats.record_merge_effect(merged);
        Ok(())
    }

    fn lock_key<'a>(
        key_lock: &'a Option<Arc<KeyLock>>,
        key: &[u8],
    ) -> Option<KeyLockGuard<'a>> {
        key_lock.as_ref().map(|lock| lock.lock_key(key))
    }

    fn lock_keys<'a>(
        key_lock: &'a Option<Arc<KeyLock>>,
        keys: &[Vec<u8>],
    ) -> Option<KeyLockGuard<'a>> {
        key_lock.as_ref().map(|lock| lock.lock_keys(keys))
    }

    fn lock_all<'a>(key_lock: &'a Option<Arc<KeyLock>>) -> Option<KeyLockGuard<'a>> {
        key_lock.as_ref().map(|lock| lock.lock_all())
    }

    // -------------------------------------------------------------------------
    // Write Operations
    // -------------------------------------------------------------------------

    fn put(
        &mut self,
        pending: &PendingTracker,
        stats: &mut WorkloadStats,
        key: Vec<u8>,
        value: Vec<u8>,
        batch_size: usize,
    ) -> Result<()> {
        let base_num = parse_user_key_num(&key).unwrap_or(0);

        let mut batch_keys = Vec::with_capacity(batch_size);
        for i in 0..batch_size {
            batch_keys.push(make_user_key(base_num + i as u64));
        }
        let key_lock = self.key_lock.clone();
        let _guard = Self::lock_keys(&key_lock, &batch_keys);

        let mut mutations = Vec::with_capacity(batch_size);
        let mut batch_kvs = Vec::with_capacity(batch_size);

        for batch_key in &batch_keys {
            pending.set(batch_key);

            let mut mutation = Mutation::default();
            mutation.op = Op::Put;
            mutation.key = Bytes::from(batch_key.clone());
            mutation.value = Bytes::from(value.clone());
            mutations.push(mutation);
            batch_kvs.push((batch_key.clone(), value.clone()));
        }

        let flush_start = Instant::now();
        pending.flush();
        stats.add_pending_flush_time(flush_start.elapsed());

        let kv_start = Instant::now();
        let kv_result = self.client.kv_mutate(mutations);
        stats.add_kv_write_time(kv_start.elapsed());
        kv_result?;

        let refstore_start = Instant::now();
        let ref_result = self.refstore.put_batch(&batch_kvs);
        stats.add_refstore_write_time(refstore_start.elapsed());
        ref_result?;

        stats.add_write_keys(WriteKeyKind::Put, batch_kvs.len() as u64);
        Ok(())
    }

    fn delete(
        &mut self,
        pending: &PendingTracker,
        stats: &mut WorkloadStats,
        key: Vec<u8>,
        batch_size: usize,
    ) -> Result<()> {
        let base_num = parse_user_key_num(&key).unwrap_or(0);

        let mut batch_keys = Vec::with_capacity(batch_size);
        for i in 0..batch_size {
            batch_keys.push(make_user_key(base_num + i as u64));
        }
        let key_lock = self.key_lock.clone();
        let _guard = Self::lock_keys(&key_lock, &batch_keys);

        let mut mutations = Vec::with_capacity(batch_size);
        for batch_key in &batch_keys {
            pending.set(batch_key);

            let mut mutation = Mutation::default();
            mutation.op = Op::Del;
            mutation.key = Bytes::from(batch_key.clone());
            mutations.push(mutation);
        }

        let flush_start = Instant::now();
        pending.flush();
        stats.add_pending_flush_time(flush_start.elapsed());

        let kv_start = Instant::now();
        let kv_result = self.client.kv_mutate(mutations);
        stats.add_kv_write_time(kv_start.elapsed());
        kv_result?;

        let refstore_start = Instant::now();
        let ref_result = self.refstore.delete_batch(&batch_keys);
        stats.add_refstore_write_time(refstore_start.elapsed());
        ref_result?;

        stats.add_write_keys(WriteKeyKind::Delete, batch_keys.len() as u64);
        Ok(())
    }


    fn ingest(
        &mut self,
        pending: &PendingTracker,
        stats: &mut WorkloadStats,
        keys: Vec<Vec<u8>>,
        values: Vec<Vec<u8>>,
    ) -> Result<()> {
        let before = self.maybe_collect_sst_counts(stats, SstEffectKind::Ingest);
        let key_lock = self.key_lock.clone();
        let _guard = Self::lock_keys(&key_lock, &keys);
        for key in &keys {
            pending.set(key);
        }
        let flush_start = Instant::now();
        pending.flush();
        stats.add_pending_flush_time(flush_start.elapsed());

        let ingest_start = Instant::now();
        let sst_meta = self.cluster.write_sst(&keys, &values)?;
        self.cluster.ingest_sst(&sst_meta, &keys[0])?;
        stats.add_kv_write_time(ingest_start.elapsed());

        let kvs: Vec<_> = keys.into_iter().zip(values).collect();
        let refstore_start = Instant::now();
        let ref_result = self.refstore.put_batch(&kvs);
        stats.add_refstore_write_time(refstore_start.elapsed());
        ref_result?;

        stats.add_write_keys(WriteKeyKind::Ingest, kvs.len() as u64);
        self.finalize_sst_effect(stats, SstEffectKind::Ingest, before);
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Verification Operations
    // -------------------------------------------------------------------------

    fn verify_get(&mut self, key: &[u8]) -> Result<()> {
        let key_lock = self.key_lock.clone();
        let _guard = Self::lock_key(&key_lock, key);
        let ts = self.client.get_ts().into_inner();
        let cluster_val = self.client.kv_get(key, ts)?;
        let refstore_val = self.refstore.get(key)?;

        if cluster_val != refstore_val {
            bail!("get mismatch: key={:?}", String::from_utf8_lossy(key));
        }
        Ok(())
    }

    fn verify_batch_get(&mut self, keys: &[Vec<u8>]) -> Result<()> {
        let key_lock = self.key_lock.clone();
        let _guard = Self::lock_keys(&key_lock, keys);
        let ts = self.client.get_ts().into_inner();
        let cluster_vals = self.client.kv_batch_get(keys, ts)?;

        for (key, cluster_val) in keys.iter().zip(cluster_vals.iter()) {
            let refstore_val = self.refstore.get(key)?;
            if cluster_val != &refstore_val {
                bail!("batch-get mismatch: key={:?}", String::from_utf8_lossy(key));
            }
        }
        Ok(())
    }

    fn verify_scan(&self, start_key: &[u8], limit: usize, reverse: bool) -> Result<()> {
        let key_lock = self.key_lock.clone();
        let _guard = Self::lock_all(&key_lock);
        let end_key = scan_end_key(start_key, limit);
        let cluster_kvs = self.cluster.scan(start_key, &end_key, limit, reverse)?;
        let refstore_kvs = if reverse {
            self.refstore
                .scan_range_reverse(start_key, &end_key, limit)?
        } else {
            self.refstore.scan_range(start_key, &end_key, limit)?
        };

        if cluster_kvs == refstore_kvs {
            return Ok(());
        }

        // Find first mismatch for detailed error message
        let max_len = cluster_kvs.len().max(refstore_kvs.len());
        for idx in 0..max_len {
            let left = cluster_kvs.get(idx);
            let right = refstore_kvs.get(idx);
            if left != right {
                let (c_key, c_len) = Self::format_kv_info(left);
                let (r_key, r_len) = Self::format_kv_info(right);
                bail!(
                    "scan mismatch at idx={}: cluster=({:?}, {:?}), refstore=({:?}, {:?}), \
                     start_key={:?}, limit={}, reverse={}, cluster_len={}, ref_len={}",
                    idx,
                    c_key,
                    c_len,
                    r_key,
                    r_len,
                    String::from_utf8_lossy(start_key),
                    limit,
                    reverse,
                    cluster_kvs.len(),
                    refstore_kvs.len()
                );
            }
        }

        bail!(
            "scan mismatch: start_key={:?}, limit={}, reverse={}, cluster_len={}, ref_len={}",
            String::from_utf8_lossy(start_key),
            limit,
            reverse,
            cluster_kvs.len(),
            refstore_kvs.len()
        )
    }

    fn format_kv_info(kv: Option<&(Vec<u8>, Vec<u8>)>) -> (String, Option<usize>) {
        match kv {
            Some((key, val)) => (String::from_utf8_lossy(key).to_string(), Some(val.len())),
            None => ("<missing>".to_string(), None),
        }
    }
}

/// Entry point for worker subprocess.
pub fn worker_main() {
    test_util::init_log_for_test();

    if let Err(e) = run_worker() {
        error!("Worker failed"; "error" => ?e);
        std::process::exit(1);
    }
}
