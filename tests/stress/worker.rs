// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Worker subprocess entry point for stress testing.
//!
//! This module is run as a subprocess by the control process. It starts the
//! cluster, RefStore, and runs workload operations until killed by SIGKILL.

use std::{
    any::Any,
    collections::BTreeMap,
    env,
    panic::{catch_unwind, AssertUnwindSafe},
    path::{Path, PathBuf},
    sync::{mpsc, Arc, Mutex, RwLock},
    thread,
    time::{Duration, Instant},
};

use anyhow::{bail, Error, Result};
use bytes::Bytes;
use cse_ctl::dfsgc::{execute_dfsgc, DfsGcArgs};
use engine_traits::error_injection as engine_error_injection;
use kvproto::kvrpcpb::Op;
use test_cloud_server::{client::ClusterClient, util::Mutation};
use tikv_util::{config::ReadableDuration, sys::thread::StdThreadBuildWrapper};

use crate::{
    cluster::StressCluster,
    config::StressConfig,
    error_injection,
    oracle::{PendingTracker, RefStore},
    workload::{
        generate_value_with_size, get_value_base, make_user_key, parse_user_key_num, Operation,
        WorkloadGenerator, INGEST_RETRY_BACKOFF,
    },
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

/// Gate to serialize RefStore syncs across threads.
type SyncGate = Mutex<()>;

struct SyncMetrics {
    refstore_sync: Duration,
    pending_clear: Duration,
}

const REFSTORE_FATAL_PREFIX: &str = "REFSTORE_FATAL";

fn refstore_fatal(op: &'static str, err: anyhow::Error) -> anyhow::Error {
    anyhow::anyhow!("{}: {}: {}", REFSTORE_FATAL_PREFIX, op, err)
}

fn is_refstore_fatal(err: &anyhow::Error) -> bool {
    err.to_string().contains(REFSTORE_FATAL_PREFIX)
}

/// Sync RefStore and clear pending tracker, holding the gate lock.
///
/// Only clear the calling thread's pending file.
///
/// Why not clear all threads' pending files?
/// - Avoids false positives in Delete/tombstone scenarios: If Thread 1's
///   pending is cleared by Thread 0's sync, and Thread 1's delete creates a
///   tombstone in kvengine but hasn't deleted from RefStore yet, validation
///   would see RefStore has key but kvengine returns None (tombstone) → false
///   positive.
/// - Preserves pending semantics: pending files indicate in-flight operations
///   that may be in inconsistent state. Only the thread that completed its sync
///   should clear its own pending.
///
/// Trade-off: Slightly larger blind spot for keys that were
/// synced by this thread but belong to other threads.
/// This is acceptable because we prioritize avoiding false
/// positives over minimizing blind spot.
fn sync_refstore(
    gate: &SyncGate,
    refstore: &RefStore,
    pending: &PendingTracker,
) -> Result<SyncMetrics> {
    let _guard = gate.lock().unwrap();
    let sync_start = Instant::now();
    refstore.sync().map_err(|e| refstore_fatal("sync", e))?;
    let refstore_sync = sync_start.elapsed();
    let clear_start = Instant::now();
    pending.clear();
    let pending_clear = clear_start.elapsed();
    Ok(SyncMetrics {
        refstore_sync,
        pending_clear,
    })
}

fn sync_refstore_without_clear(gate: &SyncGate, refstore: &RefStore) -> Result<Duration> {
    let _guard = gate.lock().unwrap();
    let sync_start = Instant::now();
    refstore.sync().map_err(|e| refstore_fatal("sync", e))?;
    Ok(sync_start.elapsed())
}

const KEY_LOCK_SHARDS: usize = 1024;

/// Key-level locking to keep shared-keyspace operations ordered per key.
///
/// Uses RwLock to allow concurrent reads while writes are exclusive.
struct KeyLock {
    shards: Vec<RwLock<()>>,
}

struct KeyLockReadGuard<'a> {
    _guards: Vec<std::sync::RwLockReadGuard<'a, ()>>,
}

struct KeyLockWriteGuard<'a> {
    _guards: Vec<std::sync::RwLockWriteGuard<'a, ()>>,
}

fn format_panic(panic: Box<dyn Any + Send>) -> String {
    panic
        .downcast::<String>()
        .map(|s| *s)
        .or_else(|p| p.downcast::<&str>().map(|s| (*s).to_string()))
        .unwrap_or_else(|_| "unknown panic".to_string())
}

fn build_dfs_gc_args(config_path: &Path, config: &StressConfig) -> DfsGcArgs {
    DfsGcArgs {
        config: config_path.to_path_buf(),
        start: None,
        gc_lifetime: config
            .dfs_gc_lifetime
            .map(|duration| ReadableDuration::secs(duration.as_secs())),
        interval: None,
        concurrency: 50,
        start_time_safe_interval: ReadableDuration::secs(
            config.dfs_gc_start_time_safe_interval.as_secs(),
        ),
        file_types_whitelist: vec!["sst".to_string()],
        pd: String::new(),
        cacert: PathBuf::new(),
        cert: PathBuf::new(),
        key: PathBuf::new(),
        removed_files_to_ia: false,
    }
}

fn run_dfs_gc(config_path: &Path, config: &StressConfig) -> Result<()> {
    let args = build_dfs_gc_args(config_path, config);
    let result = catch_unwind(AssertUnwindSafe(|| execute_dfsgc(args)));
    match result {
        Ok(()) => Ok(()),
        Err(panic) => bail!("dfs-gc panicked: {}", format_panic(panic)),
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

    Some(thread::spawn(move || {
        let mut last_gc = Instant::now();
        let mut last_dfs_gc = Instant::now();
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
                }
            }

            if let Some(config_path) = dfsgc_config_path.as_ref() {
                if last_dfs_gc.elapsed() >= config.dfs_gc_interval {
                    info!("Triggering dfs-gc");
                    match run_dfs_gc(config_path, &config) {
                        Ok(()) => {
                            info!("dfs-gc completed");
                            last_dfs_gc = Instant::now();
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
        Self {
            shards: (0..shard_count).map(|_| RwLock::new(())).collect(),
        }
    }

    fn write_keys(&self, keys: &[Vec<u8>]) -> KeyLockWriteGuard<'_> {
        let shard_ids = self.shard_ids_for_keys(keys);
        KeyLockWriteGuard {
            _guards: shard_ids
                .into_iter()
                .map(|idx| self.shards[idx].write().unwrap())
                .collect(),
        }
    }

    fn read_key(&self, key: &[u8]) -> KeyLockReadGuard<'_> {
        let idx = self.shard_for_key(key);
        KeyLockReadGuard {
            _guards: vec![self.shards[idx].read().unwrap()],
        }
    }

    fn read_keys(&self, keys: &[Vec<u8>]) -> KeyLockReadGuard<'_> {
        let shard_ids = self.shard_ids_for_keys(keys);
        KeyLockReadGuard {
            _guards: shard_ids
                .into_iter()
                .map(|idx| self.shards[idx].read().unwrap())
                .collect(),
        }
    }

    /// Read-lock shards for a key range [start_key, end_key).
    ///
    /// Computes which shards are touched by keys in the range and locks only
    /// those. Falls back to read_all() if the range exceeds MAX_RANGE_KEYS to
    /// avoid excessive computation.
    fn read_range(&self, start_key: &[u8], end_key: &[u8]) -> KeyLockReadGuard<'_> {
        const MAX_RANGE_KEYS: u64 = 10000;

        let start_num = parse_user_key_num(start_key).unwrap_or(0);
        let end_num = parse_user_key_num(end_key).unwrap_or(start_num + 1);

        if end_num <= start_num {
            return KeyLockReadGuard {
                _guards: Vec::new(),
            };
        }

        let range_size = end_num - start_num;
        let mut shard_ids: Vec<usize> = if range_size > MAX_RANGE_KEYS {
            let step = (range_size / MAX_RANGE_KEYS).max(1);
            let mut ids = Vec::new();
            let mut num = start_num;
            while num < end_num {
                ids.push(self.shard_for_key(&make_user_key(num)));
                num = num.saturating_add(step);
            }
            ids.push(self.shard_for_key(&make_user_key(end_num.saturating_sub(1))));
            ids
        } else {
            (start_num..end_num)
                .map(|num| self.shard_for_key(&make_user_key(num)))
                .collect()
        };
        shard_ids.sort_unstable();
        shard_ids.dedup();

        KeyLockReadGuard {
            _guards: shard_ids
                .into_iter()
                .map(|idx| self.shards[idx].read().unwrap())
                .collect(),
        }
    }

    fn read_all(&self) -> KeyLockReadGuard<'_> {
        KeyLockReadGuard {
            _guards: self.shards.iter().map(|s| s.read().unwrap()).collect(),
        }
    }

    fn shard_ids_for_keys(&self, keys: &[Vec<u8>]) -> Vec<usize> {
        if keys.is_empty() {
            return Vec::new();
        }
        let mut shard_ids: Vec<usize> = keys.iter().map(|key| self.shard_for_key(key)).collect();
        shard_ids.sort_unstable();
        shard_ids.dedup();
        shard_ids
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
#[derive(Default, Clone, Copy)]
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

const OP_KIND_COUNT: usize = 11;

#[derive(Clone, Copy)]
#[repr(usize)]
enum OpKind {
    Put = 0,
    Delete = 1,
    Get = 2,
    Scan = 3,
    Ingest = 4,
    Flush = 5,
    Compaction = 6,
    Split = 7,
    Merge = 8,
    BatchGet = 9,
    BatchSplit = 10,
}

impl OpKind {
    const ALL: [OpKind; OP_KIND_COUNT] = [
        OpKind::Put,
        OpKind::Delete,
        OpKind::Get,
        OpKind::Scan,
        OpKind::Ingest,
        OpKind::Flush,
        OpKind::Compaction,
        OpKind::Split,
        OpKind::Merge,
        OpKind::BatchGet,
        OpKind::BatchSplit,
    ];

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

/// Error counts indexed by OpKind.
#[derive(Default, Clone, Copy)]
struct ErrorCounters {
    counts: [u64; OP_KIND_COUNT],
}

impl ErrorCounters {
    fn record(&mut self, op_kind: OpKind) {
        self.counts[op_kind as usize] += 1;
    }

    fn merge(&mut self, other: &ErrorCounters) {
        for i in 0..OP_KIND_COUNT {
            self.counts[i] += other.counts[i];
        }
    }

    fn non_zero_pairs(&self) -> Vec<(&'static str, u64)> {
        OpKind::ALL
            .iter()
            .map(|&kind| (kind.as_str(), self.counts[kind as usize]))
            .filter(|(_, count)| *count > 0)
            .collect()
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
        self.add_count(message, 1);
    }

    fn merge(&mut self, other: &ErrorSamples) {
        for (message, count) in &other.counts {
            self.add_count(message.clone(), *count);
        }
    }

    fn add_count(&mut self, message: String, delta: u64) {
        if let Some(count) = self.counts.get_mut(&message) {
            *count += delta;
        } else if self.counts.len() < MAX_ERROR_SAMPLES {
            self.counts.insert(message, delta);
        }
    }

    fn top_samples(&self, limit: usize) -> Vec<(String, u64)> {
        let mut samples: Vec<_> = self.counts.iter().map(|(m, c)| (m.clone(), *c)).collect();
        samples.sort_by(|a, b| b.1.cmp(&a.1));
        samples.truncate(limit);
        samples
    }
}

const WRITE_KEY_KIND_COUNT: usize = 3;

#[derive(Clone, Copy)]
#[repr(usize)]
enum WriteKeyKind {
    Put = 0,
    Delete = 1,
    Ingest = 2,
}

impl WriteKeyKind {
    const ALL: [WriteKeyKind; WRITE_KEY_KIND_COUNT] = [
        WriteKeyKind::Put,
        WriteKeyKind::Delete,
        WriteKeyKind::Ingest,
    ];

    fn as_str(self) -> &'static str {
        match self {
            WriteKeyKind::Put => "put",
            WriteKeyKind::Delete => "delete",
            WriteKeyKind::Ingest => "ingest",
        }
    }
}

#[derive(Default, Clone, Copy)]
struct WriteKeyCounters {
    counts: [u64; WRITE_KEY_KIND_COUNT],
}

impl WriteKeyCounters {
    fn add(&mut self, kind: WriteKeyKind, keys: u64) {
        self.counts[kind as usize] += keys;
    }

    fn get(&self, kind: WriteKeyKind) -> u64 {
        self.counts[kind as usize]
    }

    fn merge(&mut self, other: &WriteKeyCounters) {
        for i in 0..WRITE_KEY_KIND_COUNT {
            self.counts[i] += other.counts[i];
        }
    }
}

/// Runtime statistics for the workload loop.
struct WorkloadStats {
    ops_count: u64,
    errors: u64,
    error_counters: ErrorCounters,
    error_samples: ErrorSamples,
    ops_since_sync: u64,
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
    start_time: std::time::Instant,
}

impl WorkloadStats {
    fn new() -> Self {
        Self {
            ops_count: 0,
            errors: 0,
            error_counters: ErrorCounters::default(),
            error_samples: ErrorSamples::default(),
            ops_since_sync: 0,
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
            start_time: std::time::Instant::now(),
        }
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

    fn reset_sync_counter(&mut self) {
        self.ops_since_sync = 0;
    }

    fn should_sync(&self, threshold: u64) -> bool {
        self.ops_since_sync >= threshold
    }

    fn sync_refstore_if_needed(
        &mut self,
        threshold: u64,
        refstore: &RefStore,
        pending: &PendingTracker,
        sync_gate: &SyncGate,
    ) -> Result<()> {
        if self.should_sync(threshold) {
            self.do_sync(refstore, pending, sync_gate)?;
        }
        Ok(())
    }

    fn do_sync(
        &mut self,
        refstore: &RefStore,
        pending: &PendingTracker,
        sync_gate: &SyncGate,
    ) -> Result<()> {
        let metrics = sync_refstore(sync_gate, refstore, pending)?;
        self.record_sync_time(metrics);
        self.reset_sync_counter();
        Ok(())
    }

    fn do_sync_without_clear(&mut self, refstore: &RefStore, sync_gate: &SyncGate) -> Result<()> {
        let refstore_sync = sync_refstore_without_clear(sync_gate, refstore)?;
        self.refstore_sync_time += refstore_sync;
        self.reset_sync_counter();
        Ok(())
    }

    fn should_log_progress(&self) -> bool {
        self.ops_count % 100 == 0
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
            failpoint_hits: engine_error_injection::failpoint_hits_by_name(),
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
        Operation::Put { .. } | Operation::Delete { .. } | Operation::Ingest { .. } => {
            OpCategory::Write
        }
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
    failpoint_hits: BTreeMap<String, u64>,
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
    failpoint_hits: BTreeMap<String, u64>,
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
            failpoint_hits: BTreeMap::new(),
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
            // All threads share the same global failpoint counters, so the
            // last report's snapshot is the most complete.
            if !report.failpoint_hits.is_empty() {
                totals.failpoint_hits = report.failpoint_hits.clone();
            }
        }

        totals
    }
}

fn format_test_report(config: &StressConfig, reports: &[ThreadReport]) -> String {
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
    lines.push("stress_test_report".to_string());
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
        for (name, count) in totals.error_counters.non_zero_pairs() {
            lines.push(format!("  - {}: {}", name, count));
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
    let op_counts = [
        totals.counters.put,
        totals.counters.delete,
        totals.counters.ingest,
    ];
    for (kind, &ops) in WriteKeyKind::ALL.iter().zip(op_counts.iter()) {
        let keys = totals.write_key_counters.get(*kind);
        lines.push(format!(
            "  - {}: ops={}, keys={}, keys/s={:.1}, keys/op={:.1}",
            kind.as_str(),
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
        (
            "refstore_write",
            refstore_write_ms,
            totals.refstore_write_time,
        ),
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
    if !totals.failpoint_hits.is_empty() {
        let total_hits: u64 = totals.failpoint_hits.values().sum();
        lines.push(format!("failpoint_hits: (total={})", total_hits));
        for (name, count) in &totals.failpoint_hits {
            lines.push(format!("  - {}: {}", name, count));
        }
    }
    lines.push("run_config:".to_string());
    lines.push(format!("  - key_range: {}", config.key_range));
    lines.push(format!("  - shared_key_range: {}", config.shared_key_range));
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
    lines.push(format!(
        "  - op_mix_delete_pct: {}",
        config.op_mix_delete_pct
    ));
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

fn write_worker_report(data_dir: &std::path::Path, report: &str) -> std::io::Result<()> {
    let path = data_dir.join("worker_report.txt");
    std::fs::write(path, report.as_bytes())
}

fn scan_end_key(start_key: &[u8], limit: usize) -> Vec<u8> {
    parse_user_key_num(start_key)
        .map(|start_num| make_user_key(start_num.saturating_add(limit as u64)))
        .unwrap_or_else(|| vec![0xFFu8; 32])
}

fn init_worker_log(config: &StressConfig) -> Result<()> {
    if env::var("LOG_FILE").is_err() {
        std::fs::create_dir_all(&config.data_dir)?;
        let worker_log = config.data_dir.join("worker.log");
        env::set_var("LOG_FILE", worker_log);
        env::set_var("LOG_APPEND", "1");
    }
    test_util::init_log_for_test();
    Ok(())
}

/// Run the worker subprocess.
pub fn run_worker() -> Result<()> {
    let mut config = StressConfig::from_args();
    init_worker_log(&config)?;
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

    let refstore = RefStore::open(&config.refstore_path)?;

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

/// Run workload operations in a loop until process is killed.
fn run_workload_loop(cluster: &StressCluster, refstore: &RefStore, config: &StressConfig) {
    if config.threads == 0 {
        error!(
            "Worker thread count must be >= 1";
            "threads" => config.threads
        );
        return;
    }

    let sync_gate = Arc::new(Mutex::new(()));
    let key_lock = if config.shared_key_range {
        let lock = Arc::new(KeyLock::new(KEY_LOCK_SHARDS));
        info!(
            "Shared key range lock enabled";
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
    let (handles, panic_rx, stats_rx) = spawn_workload_threads(
        cluster, refstore, config, sync_gate, key_lock, stop_at, use_stats,
    );

    // Enable failpoints after grace period (whitebox mode only).
    // Worker threads start immediately but failpoints won't trigger until enabled.
    if config.fault_mode.is_whitebox() {
        std::thread::sleep(config.min_whitebox_interval);
        let seed = config.workload_seed;
        engine_error_injection::reset_failpoint_hits();

        let effective_rate = config.failpoint_error_rate;
        // Enable deterministic gating before configuring failpoints so hits are
        // recorded.
        engine_error_injection::enable_deterministic_with_seed(seed, effective_rate);

        if let Some(ref fp_name) = config.failpoint_only {
            error_injection::configure_single_failpoint(fp_name, config.failpoint_error_rate);
        } else {
            error_injection::configure_deterministic_failpoints(config.failpoint_error_rate);
        }

        info!(
            "Failpoints enabled after grace period";
            "min_whitebox_interval" => ?config.min_whitebox_interval,
            "rate" => config.failpoint_error_rate
        );
    }

    if use_stats {
        let stats_rx = match stats_rx {
            Some(stats_rx) => stats_rx,
            None => {
                warn!("Stats channel missing");
                return;
            }
        };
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
            warn!("No worker report produced");
            return;
        }

        let report = format_test_report(config, &reports);
        if let Err(err) = write_worker_report(&config.data_dir, &report) {
            warn!("Failed to write worker report"; "error" => ?err);
        } else {
            info!("Worker report written"; "path" => ?config.data_dir.join("worker_report.txt"));
        }
        return;
    }

    if let Ok(thread_id) = panic_rx.recv() {
        error!("Worker thread panicked"; "thread" => thread_id);
        std::process::exit(1);
    }
}

fn spawn_workload_threads(
    cluster: &StressCluster,
    refstore: &RefStore,
    config: &StressConfig,
    sync_gate: Arc<SyncGate>,
    key_lock: Option<Arc<KeyLock>>,
    stop_at: Option<Instant>,
    use_stats: bool,
) -> (
    Vec<thread::JoinHandle<()>>,
    mpsc::Receiver<u32>,
    Option<mpsc::Receiver<ThreadReport>>,
) {
    let (stats_tx, stats_rx) = if use_stats {
        let (stats_tx, stats_rx) = mpsc::channel();
        (Some(stats_tx), Some(stats_rx))
    } else {
        (None, None)
    };
    let (panic_tx, panic_rx) = mpsc::channel();
    let mut handles = Vec::new();

    for thread_id in 0..config.threads {
        let thread_cluster = cluster.clone();
        let client = cluster.new_client().expect("failed to create client");
        let thread_refstore = refstore.clone();
        let thread_config = config.clone();
        let thread_sync = sync_gate.clone();
        let thread_key_lock = key_lock.clone();
        let panic_tx = panic_tx.clone();
        let thread_stop_at = stop_at;
        let thread_stats_tx = stats_tx.clone();
        let thread_name = format!("stress-worker-{}", thread_id);

        let handle = std::thread::Builder::new()
            .name(thread_name)
            .spawn_wrapper(move || {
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

    drop(panic_tx);
    drop(stats_tx);

    (handles, panic_rx, stats_rx)
}

fn run_workload_thread(
    thread_id: u32,
    cluster: StressCluster,
    client: ClusterClient,
    refstore: RefStore,
    config: StressConfig,
    sync_gate: Arc<SyncGate>,
    key_lock: Option<Arc<KeyLock>>,
    stop_at: Option<Instant>,
    stats_tx: Option<mpsc::Sender<ThreadReport>>,
) {
    let key_base = if config.shared_key_range {
        0
    } else {
        thread_id as u64 * config.key_range
    };
    let mut executor = OpExecutor::new(
        cluster,
        client,
        refstore.clone(),
        key_lock,
        key_base,
        config.key_range,
    );
    let seed = config.workload_seed;
    let mut context = ThreadContext::new(thread_id, &config, seed);
    let mut stats = WorkloadStats::new();

    if config.fault_mode.is_whitebox() {
        // Match workload RNG seeding for deterministic injection.
        let thread_seed = seed.wrapping_add(1000).wrapping_add(thread_id as u64);
        engine_error_injection::init_thread(thread_seed, config.failpoint_error_rate);
    }

    info!("Worker thread started"; "thread" => thread_id);

    loop {
        if let Some(deadline) = stop_at {
            if Instant::now() >= deadline {
                break;
            }
        }
        let op = context.generator.next_op();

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
            &sync_gate,
            config.ops_per_refstore_sync,
        );
        stats.record_op_latency(category, success, op_start.elapsed());

        if stats.should_log_progress() {
            stats.log_progress(thread_id);
        }
    }

    // FIXME(hhwyt): temporary assertion to ensure whitebox failpoints are
    // actually firing during development. Will be removed before PR merge.
    if config.fault_mode.is_whitebox() && config.failpoint_error_rate > 0.0 {
        let hits = engine_error_injection::failpoint_hits_total();
        if hits == 0 {
            warn!(
                "Whitebox test completed with zero failpoint hits";
                "failpoint_rate" => config.failpoint_error_rate
            );
        }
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
    sync_gate: &SyncGate,
    sync_threshold: u64,
) {
    fn fatal_refstore(err: anyhow::Error) -> ! {
        error!("RefStore fatal error"; "error" => ?err);
        std::process::exit(1);
    }

    match result {
        Ok(()) => {
            stats.record_success(is_write_op);
            if is_write_op {
                if let Err(err) =
                    stats.sync_refstore_if_needed(sync_threshold, refstore, pending, sync_gate)
                {
                    fatal_refstore(err);
                }
            }
        }
        Err(e) => {
            if is_refstore_fatal(&e) {
                fatal_refstore(e);
            }
            let err_msg = e.to_string();
            if err_msg.contains("mismatch") {
                error!(
                    "Verification mismatch detected, aborting worker";
                    "op" => op_kind.as_str(), "error" => %err_msg
                );
                // Sync before exit to preserve refstore state for debugging.
                if let Err(err) = stats.do_sync(refstore, pending, sync_gate) {
                    fatal_refstore(err);
                }
                std::process::exit(2);
            }
            stats.record_error(op_kind, &e);
            warn!("Op failed"; "op" => op_kind.as_str(), "error" => ?e);
            if is_write_op {
                if let Err(err) = stats.do_sync_without_clear(refstore, sync_gate) {
                    fatal_refstore(err);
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
    /// Upper bound (exclusive) of this thread's key number range.
    key_num_limit: u64,
}

impl OpExecutor {
    fn new(
        cluster: StressCluster,
        client: ClusterClient,
        refstore: RefStore,
        key_lock: Option<Arc<KeyLock>>,
        key_base: u64,
        key_span: u64,
    ) -> Self {
        Self {
            cluster,
            client,
            refstore,
            key_lock,
            key_num_limit: key_base + key_span,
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
            Operation::Ingest {
                keys,
                values,
                range_start,
                range_end,
                retry_count,
            } => self.ingest(
                pending,
                stats,
                keys,
                values,
                range_start,
                range_end,
                retry_count,
            ),

            // Read operations (verify against RefStore)
            Operation::Get { key } => self.verify_get(&key),
            Operation::BatchGet { keys } => self.verify_batch_get(&keys),
            Operation::Scan {
                start_key,
                limit,
                reverse,
            } => self.verify_scan(&start_key, limit, reverse),

            // Storage operations
            Operation::Flush { region_selector } => self.flush(region_selector),
            Operation::Compaction { region_selector } => self.compact(region_selector),

            // Region operations
            Operation::Split { split_key } => self.cluster.split_region(&split_key),
            Operation::BatchSplit { split_keys } => self.cluster.batch_split_regions(&split_keys),
            Operation::Merge {
                source_key,
                target_key,
            } => self.cluster.merge_regions(&source_key, &target_key),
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

    fn flush(&self, selector: u64) -> Result<()> {
        let region_id = self.select_region_id(selector)?;
        self.cluster.flush(region_id)
    }

    fn compact(&self, selector: u64) -> Result<()> {
        let region_id = self.select_region_id(selector)?;
        self.cluster.compact(region_id)
    }

    // -------------------------------------------------------------------------
    // Write lock helpers (exclusive)
    // -------------------------------------------------------------------------

    fn build_batch_keys(&self, base_key: &[u8], batch_size: usize) -> Vec<Vec<u8>> {
        let base_num = parse_user_key_num(base_key).unwrap_or(0);
        (0..batch_size)
            .map(|i| base_num + i as u64)
            .take_while(|&n| n < self.key_num_limit)
            .map(make_user_key)
            .collect()
    }

    fn mark_pending_and_flush(
        pending: &PendingTracker,
        stats: &mut WorkloadStats,
        keys: &[Vec<u8>],
    ) {
        for key in keys {
            pending.set(key);
        }
        let flush_start = Instant::now();
        pending.flush();
        stats.add_pending_flush_time(flush_start.elapsed());
    }

    fn build_mutations(keys: &[Vec<u8>], op: Op, value: Option<&[u8]>) -> Vec<Mutation> {
        keys.iter()
            .map(|key| Mutation {
                op,
                key: Bytes::from(key.clone()),
                value: value.map(|v| Bytes::from(v.to_vec())).unwrap_or_default(),
                ..Default::default()
            })
            .collect()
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
        let batch_keys = self.build_batch_keys(&key, batch_size);
        let _guard = self.key_lock.as_ref().map(|l| l.write_keys(&batch_keys));

        // Generate unique values per key to detect value-swap bugs in
        // WriteBatch processing. Each value uses a distinct value_base.
        let base = get_value_base(&value).unwrap_or(0);
        let val_size = value.len();
        let batch_kvs: Vec<_> = batch_keys
            .iter()
            .enumerate()
            .map(|(i, k)| {
                let v = generate_value_with_size(base.wrapping_add(i as u32), val_size);
                (k.clone(), v)
            })
            .collect();

        let mutations: Vec<_> = batch_kvs
            .iter()
            .map(|(k, v)| Mutation {
                op: Op::Put,
                key: Bytes::from(k.clone()),
                value: Bytes::from(v.clone()),
                ..Default::default()
            })
            .collect();

        Self::mark_pending_and_flush(pending, stats, &batch_keys);

        let kv_start = Instant::now();
        let kv_result = self.client.kv_mutate(mutations);
        stats.add_kv_write_time(kv_start.elapsed());
        kv_result?;

        let refstore_start = Instant::now();
        let ref_result = self.refstore.put_batch(&batch_kvs);
        stats.add_refstore_write_time(refstore_start.elapsed());
        if let Err(e) = ref_result {
            return Err(refstore_fatal("put_batch", e));
        }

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
        let batch_keys = self.build_batch_keys(&key, batch_size);
        let _guard = self.key_lock.as_ref().map(|l| l.write_keys(&batch_keys));

        let mutations = Self::build_mutations(&batch_keys, Op::Del, None);
        Self::mark_pending_and_flush(pending, stats, &batch_keys);

        let kv_start = Instant::now();
        let kv_result = self.client.kv_mutate(mutations);
        stats.add_kv_write_time(kv_start.elapsed());
        kv_result?;

        let refstore_start = Instant::now();
        let ref_result = self.refstore.delete_batch(&batch_keys);
        stats.add_refstore_write_time(refstore_start.elapsed());
        if let Err(e) = ref_result {
            return Err(refstore_fatal("delete_batch", e));
        }

        stats.add_write_keys(WriteKeyKind::Delete, batch_keys.len() as u64);
        Ok(())
    }

    fn ingest(
        &mut self,
        pending: &PendingTracker,
        stats: &mut WorkloadStats,
        keys: Vec<Vec<u8>>,
        values: Vec<Vec<u8>>,
        range_start: Vec<u8>,
        range_end: Vec<u8>,
        retry_count: u8,
    ) -> Result<()> {
        let _guard = self.key_lock.as_ref().map(|l| l.write_keys(&keys));
        Self::mark_pending_and_flush(pending, stats, &keys);

        if let Err(err) = self.cluster.split_region(&range_start) {
            warn!("ingest split start failed"; "error" => ?err);
            return Err(err);
        }
        if let Err(err) = self.cluster.split_region(&range_end) {
            warn!("ingest split end failed"; "error" => ?err);
            return Err(err);
        }

        let ingest_start = Instant::now();
        let sst_meta = self.cluster.write_sst(&keys, &values)?;
        let mut last_err = None;
        for attempt in 1..=retry_count.max(1) {
            match self.cluster.ingest_sst_once(&sst_meta, &range_start) {
                Ok(()) => {
                    last_err = None;
                    break;
                }
                Err(err) => {
                    if attempt < retry_count && err.should_retry() {
                        last_err = Some(err);
                        thread::sleep(INGEST_RETRY_BACKOFF);
                        continue;
                    }
                    last_err = Some(err);
                    break;
                }
            }
        }
        if let Some(err) = last_err {
            return Err(anyhow::anyhow!("{}", err));
        }
        stats.add_kv_write_time(ingest_start.elapsed());

        let kvs: Vec<_> = keys.into_iter().zip(values).collect();
        let refstore_start = Instant::now();
        let ref_result = self.refstore.put_batch(&kvs);
        stats.add_refstore_write_time(refstore_start.elapsed());
        if let Err(e) = ref_result {
            return Err(refstore_fatal("ingest_put_batch", e));
        }

        stats.add_write_keys(WriteKeyKind::Ingest, kvs.len() as u64);
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Verification Operations
    // -------------------------------------------------------------------------

    fn verify_get(&mut self, key: &[u8]) -> Result<()> {
        let _guard = self.key_lock.as_ref().map(|l| l.read_key(key));
        let ts = self.client.get_ts().into_inner();
        let cluster_val = self.client.kv_get(key, ts)?;
        let refstore_val = self.refstore.get(key)?;

        if cluster_val != refstore_val {
            bail!("get mismatch: key={:?}", String::from_utf8_lossy(key));
        }
        Ok(())
    }

    fn verify_batch_get(&mut self, keys: &[Vec<u8>]) -> Result<()> {
        let _guard = self.key_lock.as_ref().map(|l| l.read_keys(keys));
        let ts = self.client.get_ts().into_inner();
        let cluster_vals = self.client.kv_batch_get(keys, ts)?;

        if cluster_vals.len() != keys.len() {
            bail!(
                "batch-get length mismatch: requested={}, returned={}",
                keys.len(),
                cluster_vals.len()
            );
        }
        for (key, cluster_val) in keys.iter().zip(cluster_vals.iter()) {
            let refstore_val = self.refstore.get(key)?;
            if cluster_val != &refstore_val {
                bail!("batch-get mismatch: key={:?}", String::from_utf8_lossy(key));
            }
        }
        Ok(())
    }

    fn verify_scan(&self, start_key: &[u8], limit: usize, reverse: bool) -> Result<()> {
        let end_key = scan_end_key(start_key, limit);
        let _guard = self
            .key_lock
            .as_ref()
            .map(|l| l.read_range(start_key, &end_key));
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
    if let Err(e) = run_worker() {
        error!("Worker failed"; "error" => ?e);
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::{is_refstore_fatal, scan_end_key, sync_refstore, SyncGate};
    use crate::{
        oracle::{PendingTracker, RefStore},
        workload::{make_user_key, parse_user_key_num},
    };

    #[test]
    fn test_scan_end_key_basic() {
        let start = make_user_key(10);
        let end = scan_end_key(&start, 5);
        assert_eq!(parse_user_key_num(&end), Some(15));
    }

    #[test]
    fn test_scan_end_key_saturating() {
        let start = make_user_key(u64::MAX - 1);
        let end = scan_end_key(&start, 10);
        assert_eq!(parse_user_key_num(&end), Some(u64::MAX));
    }

    #[test]
    fn test_scan_end_key_invalid_start() {
        let end = scan_end_key(b"invalid_start_key", 10);
        assert_eq!(end, vec![0xFFu8; 32]);
    }

    #[test]
    fn test_refstore_sync_failure_is_fatal() {
        let temp = tempdir().expect("tempdir");
        let refstore = RefStore::open(temp.path()).expect("refstore open");
        let pending_dir = temp.path().join("pending");
        let pending = PendingTracker::new(&pending_dir, 0);
        let gate: SyncGate = std::sync::Mutex::new(());

        std::env::set_var("REFSTORE_FAIL_SYNC", "1");
        let result = sync_refstore(&gate, &refstore, &pending);
        std::env::remove_var("REFSTORE_FAIL_SYNC");

        match result {
            Ok(_) => panic!("expected refstore sync to fail"),
            Err(err) => {
                assert!(
                    is_refstore_fatal(&err),
                    "expected refstore fatal error, got: {}",
                    err
                );
            }
        }
    }
}
