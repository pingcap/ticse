// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Stress test framework for kvengine crash recovery testing.
//!
//! This test framework exercises the kvengine with random workloads and
//! real SIGKILL crash injection to verify data durability and crash recovery.
//!
//! ## Process + Thread Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────────┐
//! │ Control Process (cargo nextest)                                     │
//! │                                                                      │
//! │  [Main Thread]                                                       │
//! │    └─ run_stress_test()                                             │
//! │       ├─ spawn worker subprocess                                    │
//! │       ├─ sleep random interval                                      │
//! │       ├─ SIGKILL worker                                             │
//! │       └─ validate data (test oracle + LSM + logs)                   │
//! └──────────────────────────────────────────────────────────────────────┘
//!          │ fork()
//!          ▼
//! ┌─────────────────────────────────────────────────────────────────────┐
//! │ Worker Subprocess (same binary, STRESS_WORKER=1)                    │
//! │                                                                      │
//! │  [Main Thread] - Test orchestrator                                  │
//! │    └─ run_workload_loop()                                           │
//! │       ├─ for each operation:                                        │
//! │       │   ├─ generator.next_op()           // Seeded RNG            │
//! │       │   ├─ failpoint_scheduler.next()    // Seeded RNG            │
//! │       │   ├─ fail::cfg("fp_name", "return") // Global enable        │
//! │       │   ├─ client.kv_mutate() ───────────┐ // gRPC call          │
//! │       │   ├─ fail::remove("fp_name")       │ // Global disable      │
//! │       │   └─ refstore.put()                │                        │
//! │       │                                     │                        │
//! │  ┌──────────────────────────────────────────┼────────────────────┐ │
//! │  │ TiKV Server (in-process, embedded)      │                    │ │
//! │  │                                          ▼                    │ │
//! │  │  [gRPC Thread Pool] ────────────────────────────────────┐    │ │
//! │  │    └─ handle KvRequest                                  │    │ │
//! │  │       └─ raftstore.propose() ──────────────────┐        │    │ │
//! │  │                                                 │        │    │ │
//! │  │  [RaftWorker Thread] ◄──────────────────────────┘        │    │ │
//! │  │    └─ propose → commit → send to ApplyWorker            │    │ │
//! │  │                          │                               │    │ │
//! │  │  [ApplyWorker Thread] ◄──┘                              │    │ │
//! │  │    └─ apply_batch()                                     │    │ │
//! │  │       └─ kvengine.write()                               │    │ │
//! │  │          └─ memtable.insert()                           │    │ │
//! │  │             └─ if full → trigger flush ────────────┐    │    │ │
//! │  │                                                     │    │    │ │
//! │  │  [Flush Worker Thread] ◄────────────────────────────┘    │    │ │
//! │  │    └─ flush_memtable()                                  │    │ │
//! │  │       ├─ fail_point!("kvengine_sst_write_io_error") ◄───┼────┼──┐
//! │  │       ├─ write SST to DFS                      Check global │   │
//! │  │       └─ fail_point!("kvengine_sst_sync_io_error")  failpoint│ │
//! │  │          └─ if enabled → return Err()                  │    │   │
//! │  │                                                        │    │   │
//! │  │  [Compaction Worker Thread]                           │    │   │
//! │  │    └─ run_compaction()                                │    │   │
//! │  │       ├─ fail_point!("kvengine_file_rename_error") ◄──┼────┼───┤
//! │  │       └─ merge SSTs                            Check global│   │
//! │  │                                                        │    │   │
//! │  │  [IoWorker Thread] (rfengine)                         │    │   │
//! │  │    └─ persist_raft_logs()                             │    │   │
//! │  │       └─ fail_point!("rfengine_wal_sync_io_error") ◄──┼────┼───┤
//! │  │                                                        │    │   │
//! │  └────────────────────────────────────────────────────────┼────┼───┤
//! │                                                           │    │   │
//! │  [RefStore - Test Oracle]                                │    │   │
//! │    └─ RocksDB instance (persistent HashMap)              │    │   │
//! │                                                           │    │   │
//! │  fail-rs Global Registry ◄────────────────────────────────┴────┴───┘
//! │    HashMap<&str, FailpointConfig>                                  │
//! │    ├─ "kvengine_sst_write_io_error" → "return" or None             │
//! │    ├─ "kvengine_sst_sync_io_error"  → None                         │
//! │    └─ ...                                                           │
//! └─────────────────────────────────────────────────────────────────────┘
//! ```
//!
//! ## Key Points
//!
//! 1. **Single Process, Multiple Threads**:
//!    - Worker subprocess embeds TiKV server (not separate process)
//!    - TiKV runs in multiple threads within same process
//!
//! 2. **Global Failpoint Registry**:
//!    - `fail::cfg()` / `fail::remove()` modify global HashMap
//!    - All threads check same global registry at `fail_point!()` sites
//!    - Test thread enables → Server threads check
//!
//! 3. **Thread Boundaries**:
//!    - Test thread: Orchestrates workload, controls failpoints
//!    - gRPC threads: Handle client requests
//!    - RaftWorker/ApplyWorker: Raft consensus + apply mutations
//!    - Flush/Compaction workers: Background LSM maintenance
//!    - IoWorker: Async Raft log persistence
//!
//! 4. **Why Replay Is NOT Deterministic**:
//!    - Test thread execution IS deterministic (seeded RNG, round-robin)
//!    - But server background threads (Flush/Compaction) are triggered by: a.
//!      Memtable size thresholds (deterministic given same writes) b. Thread
//!      scheduling by OS (NON-deterministic) c. Auto-compaction triggers
//!      (partially non-deterministic)
//!    - Failpoint is enabled globally BEFORE client.kv_mutate()
//!    - But background thread may hit it at different times across runs
//!    - Example race: ``` Run 1: fail::cfg("flush_error") → client.put() →
//!      [background flush hits error] Run 2: fail::cfg("flush_error") →
//!      [background flush hits error EARLY] → client.put() ```
//!
//! 5. **Compared to RocksDB db_stress**:
//!    - RocksDB: Similar architecture (test thread + engine threads)
//!    - RocksDB: Also suffers from non-deterministic background thread timing
//!    - Both: Seed controls workload + failpoint decisions
//!    - Both: Cannot control OS thread scheduling
//!
//! ## Reproducibility Scope
//!
//! **Deterministic (controlled by seed)**:
//! - Operation sequence (Put/Get/Delete order)
//! - Key selection
//! - Failpoint injection decisions (which failpoint, when to enable)
//!
//! **Non-deterministic (not controlled by seed)**:
//! - Background thread scheduling
//! - Exact timing of when background thread hits failpoint
//! - Race conditions between test thread and server threads
//! - Auto-compaction/auto-flush triggers (LSM-dependent)
//!
//! ## Module Overview
//!
//! | Module | Purpose |
//! |--------|---------|
//! | `cluster` | TiKV cluster wrapper for start/stop/restart |
//! | `config` | Test configuration parsing and serialization |
//! | `workload` | Random operation generator (seeded RNG) |
//! | `worker` | Worker subprocess entry point and main loop |
//! | `refstore` | Test oracle (RocksDB-backed expected state) |
//! | `pending` | In-flight operation tracking for crash safety |
//! | `validator` | Post-crash verification (oracle + state + logs) |
//! | `error_injection` | Failpoint injection with seeded RNG |
//! | `ingest_helper` | SST write/ingest HTTP client helpers |

#[macro_use]
extern crate slog_global;

mod cluster;
mod config;
mod error_injection;
mod ingest_helper;
mod log_validator;
mod pending;
mod refstore;
mod state_validator;
mod validator;
mod worker;
mod workload;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    process::{Child, Command},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use rand::Rng;
use serde::Deserialize;

use cluster::StressCluster;
use config::StressConfig;
use log_validator::LogValidationResult;
use pending::clear_pending_dir;
use refstore::RefStore;
use state_validator::SstCounts;
use validator::validate_all;

const WORKER_ENV_VAR: &str = "STRESS_WORKER";
const OPS_STATS_DIR_NAME: &str = "ops_stats";
const TEST_REPORT_NAME: &str = "test_report.txt";
const EFFECT_SAMPLE_LIMIT: u64 = 3;

#[derive(Default, Clone, Copy, Deserialize)]
struct OpCountersSnapshot {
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

#[derive(Default, Clone, Copy, Deserialize)]
struct ErrorCountersSnapshot {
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

#[derive(Default, Clone, Copy, Deserialize)]
struct EffectCountersSnapshot {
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

impl EffectCountersSnapshot {
    fn ingest_checks(&self) -> u64 {
        self.ingest_sst_changed + self.ingest_sst_unchanged + self.ingest_sst_errors
    }

    fn flush_checks(&self) -> u64 {
        self.flush_sst_changed + self.flush_sst_unchanged + self.flush_sst_errors
    }

    fn compaction_checks(&self) -> u64 {
        self.compaction_sst_changed + self.compaction_sst_unchanged + self.compaction_sst_errors
    }

    fn merge(&mut self, other: &EffectCountersSnapshot) {
        self.split_effective += other.split_effective;
        self.split_no_effect += other.split_no_effect;
        self.merge_effective += other.merge_effective;
        self.merge_no_effect += other.merge_no_effect;
        self.batch_split_no_effect += other.batch_split_no_effect;
        self.ingest_sst_changed += other.ingest_sst_changed;
        self.ingest_sst_unchanged += other.ingest_sst_unchanged;
        self.ingest_sst_errors += other.ingest_sst_errors;
        self.flush_sst_changed += other.flush_sst_changed;
        self.flush_sst_unchanged += other.flush_sst_unchanged;
        self.flush_sst_errors += other.flush_sst_errors;
        self.compaction_sst_changed += other.compaction_sst_changed;
        self.compaction_sst_unchanged += other.compaction_sst_unchanged;
        self.compaction_sst_errors += other.compaction_sst_errors;
    }
}

#[derive(Deserialize)]
struct OpsStatsSnapshot {
    thread_id: u32,
    elapsed_ms: u64,
    #[serde(default)]
    ops_attempt_total: u64,
    ops_success_total: u64,
    attempts: OpCountersSnapshot,
    errors: ErrorCountersSnapshot,
    #[serde(default)]
    batch_split_region_hist: BTreeMap<u64, u64>,
    #[serde(default)]
    effect_counters: EffectCountersSnapshot,
    #[serde(default)]
    failpoint_hits_total: u64,
    #[serde(default)]
    failpoint_hits_by_name: BTreeMap<String, u64>,
}

#[derive(Deserialize)]
struct GcStatsSnapshot {
    gc_runs: u64,
    dfs_gc_runs: u64,
}

#[derive(Default, Clone)]
struct OpsStatsAggregate {
    threads: u32,
    elapsed_ms: u64,
    ops_attempt_total: u64,
    ops_success_total: u64,
    attempts: OpCountersSnapshot,
    errors: ErrorCountersSnapshot,
    batch_split_region_hist: BTreeMap<u64, u64>,
    effect_counters: EffectCountersSnapshot,
    failpoint_hits_total: u64,
    failpoint_hits_by_name: BTreeMap<String, u64>,
}

impl OpsStatsAggregate {
    fn merge_snapshot(&mut self, snapshot: OpsStatsSnapshot) {
        self.threads += 1;
        self.elapsed_ms = self.elapsed_ms.max(snapshot.elapsed_ms);
        self.ops_attempt_total += snapshot.ops_attempt_total;
        self.ops_success_total += snapshot.ops_success_total;
        self.attempts.put += snapshot.attempts.put;
        self.attempts.delete += snapshot.attempts.delete;
        self.attempts.get += snapshot.attempts.get;
        self.attempts.scan += snapshot.attempts.scan;
        self.attempts.ingest += snapshot.attempts.ingest;
        self.attempts.flush += snapshot.attempts.flush;
        self.attempts.compaction += snapshot.attempts.compaction;
        self.attempts.split += snapshot.attempts.split;
        self.attempts.merge += snapshot.attempts.merge;
        self.attempts.batch_get += snapshot.attempts.batch_get;
        self.attempts.batch_split += snapshot.attempts.batch_split;
        self.errors.put += snapshot.errors.put;
        self.errors.delete += snapshot.errors.delete;
        self.errors.get += snapshot.errors.get;
        self.errors.scan += snapshot.errors.scan;
        self.errors.ingest += snapshot.errors.ingest;
        self.errors.flush += snapshot.errors.flush;
        self.errors.compaction += snapshot.errors.compaction;
        self.errors.split += snapshot.errors.split;
        self.errors.merge += snapshot.errors.merge;
        self.errors.batch_get += snapshot.errors.batch_get;
        self.errors.batch_split += snapshot.errors.batch_split;
        merge_histogram(&mut self.batch_split_region_hist, &snapshot.batch_split_region_hist);
        self.effect_counters.merge(&snapshot.effect_counters);
        self.failpoint_hits_total = self.failpoint_hits_total.max(snapshot.failpoint_hits_total);
        merge_max_map(&mut self.failpoint_hits_by_name, &snapshot.failpoint_hits_by_name);
    }
}

fn merge_histogram(target: &mut BTreeMap<u64, u64>, source: &BTreeMap<u64, u64>) {
    for (regions, count) in source {
        let entry = target.entry(*regions).or_insert(0);
        *entry += count;
    }
}

fn merge_max_map(target: &mut BTreeMap<String, u64>, source: &BTreeMap<String, u64>) {
    for (name, count) in source {
        let entry = target.entry(name.clone()).or_insert(0);
        if *entry < *count {
            *entry = *count;
        }
    }
}

fn batch_split_stats(hist: &BTreeMap<u64, u64>) -> Option<(f64, u64)> {
    let total: u64 = hist.values().sum();
    if total == 0 {
        return None;
    }
    let mut sum = 0u128;
    for (regions, count) in hist {
        sum = sum.saturating_add(*regions as u128 * *count as u128);
    }
    let avg = sum as f64 / total as f64;
    let threshold = (total as f64 * 0.99).ceil() as u64;
    let mut running = 0u64;
    let mut p99 = 0u64;
    for (regions, count) in hist {
        running = running.saturating_add(*count);
        if running >= threshold {
            p99 = *regions;
            break;
        }
    }
    Some((avg, p99))
}

#[derive(Clone, Copy)]
struct DiskUsageStats {
    final_bytes: u64,
    max_bytes: u64,
}

struct OpStatus {
    name: &'static str,
    expected: bool,
    attempts: u64,
    errors: u64,
}

/// Run the stress test main loop (control process).
///
/// Spawns worker subprocess, waits random interval, sends SIGKILL,
/// then verifies data consistency. Repeats until duration expires.
pub fn run_stress_test(args: &[String], config: StressConfig) -> Result<()> {
    config.validate()?;
    if config.fault_mode.is_none() {
        return run_no_fault_test(args, config);
    }

    let start = Instant::now();
    let mut crash_count = 0;
    let mut rng = rand::thread_rng();
    let mut max_region_count = 0u64;
    let mut final_region_count = None;
    let mut max_disk_bytes = 0u64;
    let mut final_disk_bytes = None;
    let mut final_sst_counts: Option<SstCounts> = None;

    info!(
        "Stress test started";
        "duration" => ?config.duration,
        "threads" => config.threads,
        "min_crash_interval" => ?config.min_crash_interval,
        "max_crash_interval" => ?config.max_crash_interval,
        "startup_grace" => ?config.startup_grace,
        "gc_interval" => ?config.gc_interval,
        "dfs_gc_interval" => ?config.dfs_gc_interval,
        "local_file_gc_interval" => ?config.local_file_gc_interval,
        "local_file_gc_timeout" => ?config.local_file_gc_timeout,
        "dfs_gc_start_time_safe_interval" => ?config.dfs_gc_start_time_safe_interval,
        "dfs_gc_lifetime" => ?config.dfs_gc_lifetime
    );

    while start.elapsed() < config.duration {
        // Spawn worker subprocess with passthrough args
        let mut worker = spawn_worker(args, &config.data_dir)?;
        let worker_pid = worker.id();

        info!("Worker spawned"; "pid" => worker_pid, "crash_count" => crash_count);

        if config.fault_mode.is_blackbox() && config.startup_grace > Duration::ZERO {
            std::thread::sleep(config.startup_grace);
        }

        // Black-box: Send SIGKILL after random interval
        if config.fault_mode.is_blackbox() {
            if let Some(status) = worker.try_wait()? {
                info!("Worker exited before crash injection"; "status" => ?status);
            } else {
                let interval_ms = rng.gen_range(
                    config.min_crash_interval.as_millis()..=config.max_crash_interval.as_millis(),
                ) as u64;
                std::thread::sleep(Duration::from_millis(interval_ms));
                if let Some(status) = worker.try_wait()? {
                    info!("Worker exited before SIGKILL"; "status" => ?status);
                } else {
                    // Send SIGKILL to worker using libc
                    let result = unsafe { libc::kill(worker_pid as i32, libc::SIGKILL) };
                    if result != 0 {
                        let err = std::io::Error::last_os_error();
                        if err.raw_os_error() == Some(libc::ESRCH) {
                            info!("Worker already exited before SIGKILL"; "error" => ?err);
                        } else {
                            anyhow::bail!("failed to send SIGKILL: {:?}", err);
                        }
                    } else {
                        info!("Worker killed with SIGKILL"; "interval_ms" => interval_ms);
                    }
                }
            }
        }

        // Wait for worker to exit (SIGKILL or failpoint crash)
        let _ = worker.wait();

        // Restart cluster for verification
        // PD is marked as bootstrapped so TiKV recovers regions from local storage
        let mut cluster = StressCluster::new(&config)?;
        cluster.start_for_restart()?;

        // Load refstore state for verification
        let refstore = RefStore::reopen(&config.refstore_path)?;

        // Run all validations: test oracle + LSM structure + log validation
        validate_all(
            &refstore,
            &cluster,
            &config.pending_dir,
            config.log_allowlist_path.as_deref(),
        )?;

        // Query region count after validation to track region splits
        let region_count = cluster.get_region_ids()?.len();
        max_region_count = max_region_count.max(region_count as u64);
        final_region_count = Some(region_count as u64);

        match dir_size_bytes(&config.data_dir) {
            Ok(size) => {
                max_disk_bytes = max_disk_bytes.max(size);
                final_disk_bytes = Some(size);
            }
            Err(err) => {
                warn!("Failed to compute disk usage"; "error" => ?err);
            }
        }

        match state_validator::collect_sst_counts(&cluster) {
            Ok(counts) => {
                final_sst_counts = Some(counts);
            }
            Err(err) => {
                warn!("Failed to collect SST counts"; "error" => ?err);
            }
        }

        // Stop the verification cluster before the next iteration to avoid port reuse
        // conflicts.
        cluster.stop();
        std::thread::sleep(Duration::from_millis(200));

        crash_count += 1;
        info!(
            "Crash verification completed";
            "crash_count" => crash_count,
            "region_count" => region_count,
            "elapsed" => ?start.elapsed()
        );
    }

    info!(
        "Stress test completed successfully";
        "crash_count" => crash_count
    );
    write_test_report(
        &config,
        final_region_count,
        final_region_count.map(|_| max_region_count),
        final_disk_bytes.map(|bytes| DiskUsageStats {
            final_bytes: bytes,
            max_bytes: max_disk_bytes,
        }),
        final_sst_counts,
        read_perf_report(&config.data_dir),
    )?;
    Ok(())
}

fn run_no_fault_test(args: &[String], config: StressConfig) -> Result<()> {
    config.validate()?;
    info!(
        "No-fault stress test started";
        "duration" => ?config.duration,
        "threads" => config.threads
    );

    let mut worker = spawn_worker(args, &config.data_dir)?;
    let status = worker.wait().context("failed to wait for worker")?;
    if !status.success() {
        anyhow::bail!("worker exited with non-zero status");
    }

    let mut cluster = StressCluster::new(&config)?;
    cluster.start_for_restart()?;

    let refstore = RefStore::reopen(&config.refstore_path)?;
    validate_all(
        &refstore,
        &cluster,
        &config.pending_dir,
        config.log_allowlist_path.as_deref(),
    )?;

    let region_count = cluster.get_region_ids()?.len() as u64;
    let disk_usage = match dir_size_bytes(&config.data_dir) {
        Ok(size) => Some(DiskUsageStats {
            final_bytes: size,
            max_bytes: size,
        }),
        Err(err) => {
            warn!("Failed to compute disk usage"; "error" => ?err);
            None
        }
    };
    let sst_counts = match state_validator::collect_sst_counts(&cluster) {
        Ok(counts) => Some(counts),
        Err(err) => {
            warn!("Failed to collect SST counts"; "error" => ?err);
            None
        }
    };
    let perf_report = read_perf_report(&config.data_dir);
    if let Some(report) = &perf_report {
        info!("Performance report"; "report" => report);
    }

    write_test_report(
        &config,
        Some(region_count),
        Some(region_count),
        disk_usage,
        sst_counts,
        perf_report,
    )?;

    cluster.stop();
    info!("No-fault stress test completed");
    Ok(())
}

/// Collect stress test arguments from command line.
///
/// Returns key=value pairs that should be passed through to worker subprocess.
fn collect_stress_args() -> Vec<String> {
    std::env::args()
        .filter(|arg| arg.contains('='))
        .collect()
}

/// Check if whitebox mode is requested in arguments.
fn is_whitebox_mode(args: &[String]) -> bool {
    args.iter()
        .any(|arg| arg == "fault_mode=whitebox" || arg == "fault_mode=combined")
}

fn read_perf_report(data_dir: &std::path::Path) -> Option<String> {
    let report_path = data_dir.join("perf_report.txt");
    match fs::read_to_string(&report_path) {
        Ok(contents) => Some(contents),
        Err(err) => {
            warn!(
                "Failed to read performance report";
                "path" => ?report_path,
                "error" => ?err
            );
            None
        }
    }
}

fn load_ops_stats(data_dir: &Path) -> Result<Option<OpsStatsAggregate>> {
    let stats_dir = data_dir.join(OPS_STATS_DIR_NAME);
    let entries = match fs::read_dir(&stats_dir) {
        Ok(entries) => entries,
        Err(err) => {
            debug!("Ops stats dir not found"; "path" => ?stats_dir, "error" => ?err);
            return Ok(None);
        }
    };

    let mut aggregate = OpsStatsAggregate::default();
    let mut found = false;

    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let payload = match fs::read(&path) {
            Ok(payload) => payload,
            Err(err) => {
                warn!("Failed to read ops stats file"; "path" => ?path, "error" => ?err);
                continue;
            }
        };
        let snapshot = match serde_json::from_slice::<OpsStatsSnapshot>(&payload) {
            Ok(snapshot) => snapshot,
            Err(err) => {
                warn!("Failed to parse ops stats file"; "path" => ?path, "error" => ?err);
                continue;
            }
        };
        aggregate.merge_snapshot(snapshot);
        found = true;
    }

    Ok(found.then_some(aggregate))
}

fn load_gc_stats(data_dir: &Path) -> Option<GcStatsSnapshot> {
    let path = data_dir.join("gc_stats.json");
    let payload = match fs::read(&path) {
        Ok(payload) => payload,
        Err(err) => {
            debug!("GC stats file not found"; "path" => ?path, "error" => ?err);
            return None;
        }
    };
    match serde_json::from_slice::<GcStatsSnapshot>(&payload) {
        Ok(snapshot) => Some(snapshot),
        Err(err) => {
            warn!("Failed to parse GC stats file"; "path" => ?path, "error" => ?err);
            None
        }
    }
}

fn load_log_stats(
    data_dir: &Path,
    allowlist_path: Option<&Path>,
) -> Option<LogValidationResult> {
    let log_path = data_dir.join("tikv.log");
    let content = match fs::read_to_string(&log_path) {
        Ok(content) => content,
        Err(err) => {
            debug!("Log file not found"; "path" => ?log_path, "error" => ?err);
            return None;
        }
    };
    match log_validator::validate_log_content(&content, allowlist_path) {
        Ok(stats) => Some(stats),
        Err(err) => {
            warn!("Log validation failed while collecting stats"; "error" => ?err);
            None
        }
    }
}

fn dir_size_bytes(path: &Path) -> Result<u64> {
    let metadata = fs::symlink_metadata(path).context("stat failed")?;
    if metadata.is_file() {
        return Ok(metadata.len());
    }
    if !metadata.is_dir() {
        return Ok(0);
    }
    let mut total = 0u64;
    for entry in fs::read_dir(path).context("read_dir failed")? {
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) => {
                warn!("read_dir entry failed"; "path" => ?path, "error" => ?err);
                continue;
            }
        };
        match dir_size_bytes(&entry.path()) {
            Ok(size) => {
                total = total.saturating_add(size);
            }
            Err(err) => {
                warn!("dir size scan failed"; "path" => ?entry.path(), "error" => ?err);
            }
        }
    }
    Ok(total)
}

fn build_op_statuses(
    config: &StressConfig,
    attempts: OpCountersSnapshot,
    errors: ErrorCountersSnapshot,
) -> Vec<OpStatus> {
    let reads_enabled = !config.write_only;
    let scan_expected = reads_enabled && (config.op_mix_scan_pct > 0 || config.scan_one_in > 0);
    let batch_get_expected = reads_enabled
        && (config.op_mix_batch_get_pct > 0 || config.batch_get_one_in > 0);

    vec![
        OpStatus {
            name: "put",
            expected: config.op_mix_put_pct > 0,
            attempts: attempts.put,
            errors: errors.put,
        },
        OpStatus {
            name: "delete",
            expected: config.op_mix_delete_pct > 0,
            attempts: attempts.delete,
            errors: errors.delete,
        },
        OpStatus {
            name: "get",
            expected: reads_enabled && config.op_mix_get_pct > 0,
            attempts: attempts.get,
            errors: errors.get,
        },
        OpStatus {
            name: "scan",
            expected: scan_expected,
            attempts: attempts.scan,
            errors: errors.scan,
        },
        OpStatus {
            name: "batch_get",
            expected: batch_get_expected,
            attempts: attempts.batch_get,
            errors: errors.batch_get,
        },
        OpStatus {
            name: "ingest",
            expected: reads_enabled && config.ingest_one_in > 0,
            attempts: attempts.ingest,
            errors: errors.ingest,
        },
        OpStatus {
            name: "flush",
            expected: reads_enabled && config.flush_one_in > 0,
            attempts: attempts.flush,
            errors: errors.flush,
        },
        OpStatus {
            name: "compaction",
            expected: reads_enabled && config.compaction_one_in > 0,
            attempts: attempts.compaction,
            errors: errors.compaction,
        },
        OpStatus {
            name: "split",
            expected: reads_enabled && config.split_one_in > 0,
            attempts: attempts.split,
            errors: errors.split,
        },
        OpStatus {
            name: "batch_split",
            expected: reads_enabled && config.batch_split_one_in > 0,
            attempts: attempts.batch_split,
            errors: errors.batch_split,
        },
        OpStatus {
            name: "merge",
            expected: reads_enabled && config.merge_one_in > 0,
            attempts: attempts.merge,
            errors: errors.merge,
        },
    ]
}

fn collect_not_triggered_from_statuses(statuses: &[OpStatus]) -> BTreeSet<&'static str> {
    let mut not_triggered = BTreeSet::new();
    for status in statuses {
        if status.expected && status.attempts == 0 {
            not_triggered.insert(status.name);
        }
    }
    not_triggered
}

fn collect_not_triggered(
    config: &StressConfig,
    stats: &OpsStatsAggregate,
) -> BTreeSet<&'static str> {
    let statuses = build_op_statuses(config, stats.attempts, stats.errors);
    collect_not_triggered_from_statuses(&statuses)
}

fn fault_mode_name(config: &StressConfig) -> &'static str {
    if config.fault_mode.is_blackbox() && config.fault_mode.is_whitebox() {
        return "combined";
    }
    if config.fault_mode.is_whitebox_only() {
        return "whitebox";
    }
    if config.fault_mode.is_blackbox_only() {
        return "blackbox";
    }
    "none"
}

fn format_test_report(
    config: &StressConfig,
    max_region_count: Option<u64>,
    final_region_count: Option<u64>,
    ops_stats: Option<OpsStatsAggregate>,
    disk_usage: Option<DiskUsageStats>,
    sst_counts: Option<SstCounts>,
    gc_stats: Option<GcStatsSnapshot>,
    log_stats: Option<LogValidationResult>,
    perf_report: Option<String>,
) -> String {
    let mut lines = Vec::new();
    lines.push("stress_test_report".to_string());
    lines.push("summary:".to_string());
    lines.push(format!("  - duration_s: {}", config.duration.as_secs()));
    lines.push(format!("  - threads: {}", config.threads));
    lines.push(format!("  - fault_mode: {}", fault_mode_name(config)));
    lines.push(format!(
        "  - startup_grace_ms: {}",
        config.startup_grace.as_millis()
    ));
    lines.push(format!(
        "  - require_coverage: {}",
        config.require_coverage
    ));
    lines.push(format!(
        "  - require_multi_region: {}",
        config.require_multi_region
    ));
    lines.push(format!(
        "  - require_failpoint_hits: {}",
        config.require_failpoint_hits
    ));

    lines.push("regions:".to_string());
    match (final_region_count, max_region_count) {
        (Some(final_count), Some(max_count)) => {
            lines.push(format!("  - final: {}", final_count));
            lines.push(format!("  - max: {}", max_count));
            lines.push(format!("  - multi_region_covered: {}", max_count >= 2));
            if max_count < 2 {
                lines.push(
                    "multi_region_hint: increase split/batch_split frequency in a coverage run"
                        .to_string(),
                );
            }
        }
        _ => {
            lines.push("  - final: unknown".to_string());
            lines.push("  - max: unknown".to_string());
            lines.push("  - multi_region_covered: unknown".to_string());
        }
    }

    if let Some(stats) = ops_stats {
        lines.push("ops_stats:".to_string());
        lines.push(format!("  - threads_reported: {}", stats.threads));
        lines.push(format!("  - ops_attempt_total: {}", stats.ops_attempt_total));
        lines.push(format!("  - ops_success_total: {}", stats.ops_success_total));
        lines.push(format!("  - elapsed_ms: {}", stats.elapsed_ms));

        let statuses = build_op_statuses(config, stats.attempts, stats.errors);
        let not_triggered = collect_not_triggered_from_statuses(&statuses);

        lines.push("ops_coverage:".to_string());
        for status in statuses {
            lines.push(format!(
                "  - {}: expected={}, attempts={}, success={}, errors={}",
                status.name,
                status.expected,
                status.attempts,
                status.attempts.saturating_sub(status.errors),
                status.errors
            ));
        }

        if not_triggered.is_empty() {
            lines.push("not_triggered: []".to_string());
        } else {
            lines.push("not_triggered:".to_string());
            for name in &not_triggered {
                lines.push(format!("  - {}", name));
            }
            lines.push(
                "coverage_hint: increase *_one_in frequency or duration in a follow-up run"
                    .to_string(),
            );
        }
        lines.push("batch_split_regions:".to_string());
        match batch_split_stats(&stats.batch_split_region_hist) {
            Some((avg, p99)) => {
                lines.push(format!("  - avg: {:.2}", avg));
                lines.push(format!("  - p99: {}", p99));
            }
            None => {
                lines.push("  - avg: unknown".to_string());
                lines.push("  - p99: unknown".to_string());
            }
        }

        let batch_split_effective: u64 = stats.batch_split_region_hist.values().sum();
        let effects = stats.effect_counters;
        lines.push("effect_stats:".to_string());
        lines.push(format!(
            "  - sst_checks_max_per_thread: {}",
            EFFECT_SAMPLE_LIMIT
        ));
        lines.push(format!("  - split_effective: {}", effects.split_effective));
        lines.push(format!("  - split_no_effect: {}", effects.split_no_effect));
        lines.push(format!("  - merge_effective: {}", effects.merge_effective));
        lines.push(format!("  - merge_no_effect: {}", effects.merge_no_effect));
        lines.push(format!(
            "  - batch_split_effective: {}",
            batch_split_effective
        ));
        lines.push(format!(
            "  - batch_split_no_effect: {}",
            effects.batch_split_no_effect
        ));
        lines.push(format!(
            "  - ingest_sst_changed: {}",
            effects.ingest_sst_changed
        ));
        lines.push(format!(
            "  - ingest_sst_unchanged: {}",
            effects.ingest_sst_unchanged
        ));
        lines.push(format!(
            "  - ingest_sst_errors: {}",
            effects.ingest_sst_errors
        ));
        lines.push(format!(
            "  - flush_sst_changed: {}",
            effects.flush_sst_changed
        ));
        lines.push(format!(
            "  - flush_sst_unchanged: {}",
            effects.flush_sst_unchanged
        ));
        lines.push(format!(
            "  - flush_sst_errors: {}",
            effects.flush_sst_errors
        ));
        lines.push(format!(
            "  - compaction_sst_changed: {}",
            effects.compaction_sst_changed
        ));
        lines.push(format!(
            "  - compaction_sst_unchanged: {}",
            effects.compaction_sst_unchanged
        ));
        lines.push(format!(
            "  - compaction_sst_errors: {}",
            effects.compaction_sst_errors
        ));

        if stats.attempts.split > 0 && effects.split_effective == 0 {
            lines.push(
                "split_effect_hint: no region increase observed; adjust split keys or frequency"
                    .to_string(),
            );
        }
        if stats.attempts.merge > 0 && effects.merge_effective == 0 {
            lines.push(
                "merge_effect_hint: no region merge observed; adjust merge keys or frequency"
                    .to_string(),
            );
        }
        if stats.attempts.ingest > 0
            && effects.ingest_checks() > 0
            && effects.ingest_sst_changed == 0
        {
            lines.push(
                "ingest_effect_hint: no SST delta observed in sampled checks".to_string(),
            );
        }
        if stats.attempts.flush > 0
            && effects.flush_checks() > 0
            && effects.flush_sst_changed == 0
        {
            lines.push(
                "flush_effect_hint: no SST delta observed in sampled checks".to_string(),
            );
        }
        if stats.attempts.compaction > 0
            && effects.compaction_checks() > 0
            && effects.compaction_sst_changed == 0
        {
            lines.push(
                "compaction_effect_hint: no SST delta observed; compaction may be async"
                    .to_string(),
            );
        }

        let failpoints_expected =
            config.fault_mode.is_whitebox() && config.failpoint_error_rate > 0.0;
        lines.push("failpoint_stats:".to_string());
        lines.push(format!("  - expected: {}", failpoints_expected));
        lines.push(format!(
            "  - hits_total: {}",
            stats.failpoint_hits_total
        ));
        if stats.failpoint_hits_by_name.is_empty() {
            lines.push("  - hits_by_name: []".to_string());
        } else {
            lines.push("  - hits_by_name:".to_string());
            for (name, count) in &stats.failpoint_hits_by_name {
                lines.push(format!("    - {}: {}", name, count));
            }
        }
        if failpoints_expected && stats.failpoint_hits_total == 0 {
            lines.push("failpoint_hint: increase failpoint_error_rate or duration".to_string());
        }
    } else {
        lines.push("ops_stats: unavailable".to_string());
    }

    lines.push("disk_usage_bytes:".to_string());
    if let Some(usage) = disk_usage {
        lines.push(format!("  - final: {}", usage.final_bytes));
        lines.push(format!("  - max: {}", usage.max_bytes));
    } else {
        lines.push("  - final: unknown".to_string());
        lines.push("  - max: unknown".to_string());
    }

    lines.push("gc_stats:".to_string());
    lines.push(format!(
        "  - gc_expected: {}",
        config.gc_interval > Duration::ZERO
    ));
    lines.push(format!(
        "  - dfs_gc_expected: {}",
        config.dfs_gc_interval > Duration::ZERO
    ));
    if let Some(stats) = gc_stats {
        lines.push(format!("  - gc_runs: {}", stats.gc_runs));
        lines.push(format!("  - dfs_gc_runs: {}", stats.dfs_gc_runs));
        if config.gc_interval > Duration::ZERO && stats.gc_runs == 0 {
            lines.push("gc_hint: increase duration or verify GC trigger".to_string());
        }
        if config.dfs_gc_interval > Duration::ZERO && stats.dfs_gc_runs == 0 {
            lines.push("dfs_gc_hint: ensure cse-ctl is available and dfs-gc succeeds".to_string());
        }
    } else {
        lines.push("  - gc_runs: unknown".to_string());
        lines.push("  - dfs_gc_runs: unknown".to_string());
        if config.gc_interval > Duration::ZERO {
            lines.push("gc_hint: gc stats missing; verify gc_stats.json written".to_string());
        }
        if config.dfs_gc_interval > Duration::ZERO {
            lines.push("dfs_gc_hint: dfs gc stats missing; verify gc_stats.json written".to_string());
        }
    }

    lines.push("log_validation:".to_string());
    if let Some(stats) = log_stats {
        lines.push(format!("  - total_lines: {}", stats.total_lines));
        lines.push(format!("  - errors_found: {}", stats.errors_found));
        lines.push(format!("  - warnings_found: {}", stats.warnings_found));
        lines.push(format!("  - allowlisted: {}", stats.allowlisted));
        lines.push(format!(
            "  - unexpected: {}",
            stats.unexpected_errors.len()
        ));
    } else {
        lines.push("  - total_lines: unknown".to_string());
        lines.push("  - errors_found: unknown".to_string());
        lines.push("  - warnings_found: unknown".to_string());
        lines.push("  - allowlisted: unknown".to_string());
        lines.push("  - unexpected: unknown".to_string());
    }

    lines.push("sst_counts:".to_string());
    if let Some(counts) = sst_counts {
        lines.push(format!("  - write_cf: {}", counts.write));
        lines.push(format!("  - lock_cf: {}", counts.lock));
        lines.push(format!("  - extra_cf: {}", counts.extra));
        lines.push(format!("  - total: {}", counts.total));
    } else {
        lines.push("  - write_cf: unknown".to_string());
        lines.push("  - lock_cf: unknown".to_string());
        lines.push("  - extra_cf: unknown".to_string());
        lines.push("  - total: unknown".to_string());
    }

    if let Some(report) = perf_report {
        lines.push("perf_report:".to_string());
        for line in report.lines() {
            lines.push(format!("  {}", line));
        }
    } else {
        lines.push("perf_report: unavailable".to_string());
    }

    lines.join("\n")
}

fn write_test_report(
    config: &StressConfig,
    final_region_count: Option<u64>,
    max_region_count: Option<u64>,
    disk_usage: Option<DiskUsageStats>,
    sst_counts: Option<SstCounts>,
    perf_report: Option<String>,
) -> Result<()> {
    let ops_stats = load_ops_stats(&config.data_dir)?;
    let failpoint_hits_total = ops_stats
        .as_ref()
        .map(|stats| stats.failpoint_hits_total);
    let not_triggered = ops_stats
        .as_ref()
        .map(|stats| collect_not_triggered(config, stats));
    let gc_stats = load_gc_stats(&config.data_dir);
    let log_stats = load_log_stats(&config.data_dir, config.log_allowlist_path.as_deref());
    let report = format_test_report(
        config,
        max_region_count,
        final_region_count,
        ops_stats,
        disk_usage,
        sst_counts,
        gc_stats,
        log_stats,
        perf_report,
    );
    let report_path = config.data_dir.join(TEST_REPORT_NAME);
    fs::write(&report_path, report.as_bytes()).context("write test report failed")?;
    info!("Test report written"; "path" => ?report_path);
    if config.require_coverage {
        match not_triggered {
            Some(missing) if !missing.is_empty() => {
                let mut names: Vec<&str> = missing.iter().copied().collect();
                names.sort_unstable();
                let list = names.join(", ");
                anyhow::bail!("coverage requirement failed; not_triggered={}", list);
            }
            None => {
                anyhow::bail!("coverage requirement failed; ops stats missing");
            }
            _ => {}
        }
    }
    if config.require_multi_region {
        match max_region_count {
            Some(max) if max >= 2 => {}
            Some(max) => {
                anyhow::bail!(
                    "multi-region requirement failed; max_region_count={}",
                    max
                );
            }
            None => {
                anyhow::bail!("multi-region requirement failed; region stats missing");
            }
        }
    }
    if config.require_failpoint_hits {
        let expected = config.fault_mode.is_whitebox() && config.failpoint_error_rate > 0.0;
        if !expected {
            anyhow::bail!(
                "require_failpoint_hits set but whitebox disabled or rate=0"
            );
        }
        match failpoint_hits_total {
            Some(total) if total > 0 => {}
            Some(_) => {
                anyhow::bail!("failpoint requirement failed; no hits recorded");
            }
            None => {
                anyhow::bail!("failpoint requirement failed; ops stats missing");
            }
        }
    }
    Ok(())
}

/// Spawn worker subprocess with arguments passed through directly.
fn spawn_worker(args: &[String], data_dir: &std::path::Path) -> Result<Child> {
    let current_exe = std::env::current_exe().context("failed to get current exe")?;

    debug!("Spawning worker"; "exe" => ?current_exe, "args" => ?args);

    let mut cmd = Command::new(&current_exe);

    // Set worker process environment
    cmd.env(WORKER_ENV_VAR, "1");
    if is_whitebox_mode(args) {
        cmd.env("FAIL_POINT", "1");
    }

    // Worker process logs to tikv.log (TiKV runtime logs for validation)
    let tikv_log = data_dir.join("tikv.log");
    cmd.env("LOG_FILE", &tikv_log);
    cmd.env("LOG_APPEND", "1");

    // Test harness arguments
    cmd.args(["--exact", "test_stress", "--nocapture", "--"]);

    // Passthrough original arguments
    cmd.args(args);

    // Suppress worker stdout/stderr - logs go to tikv.log file
    cmd.stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());

    let child = cmd.spawn().context("failed to spawn worker subprocess")?;

    // Give worker time to initialize cluster
    std::thread::sleep(Duration::from_millis(1000));

    Ok(child)
}

/// Create a cluster for verification (restart after crash).
#[allow(dead_code)]
fn create_verification_cluster(config: &StressConfig) -> Result<StressCluster> {
    let mut cluster = StressCluster::new(config)?;
    cluster.start_for_restart()?;
    Ok(cluster)
}

/// Check if we're running as worker subprocess.
pub fn is_worker_process() -> bool {
    std::env::var(WORKER_ENV_VAR)
        .map(|v| v == "1")
        .unwrap_or(false)
}

/// Entry point for stress test.
///
/// Checks if running as worker or control process and dispatches accordingly.
pub fn stress_test_main(config: StressConfig) -> Result<()> {
    if is_worker_process() {
        worker::worker_main();
        Ok(())
    } else {
        // Collect original args for passthrough to worker
        let args = collect_stress_args();

        // Clean up from any previous runs
        let _ = std::fs::remove_dir_all(&config.refstore_path);
        clear_pending_dir(&config.pending_dir);

        // Initialize clean cluster data dir
        let _ = StressCluster::new_clean(&config);

        run_stress_test(&args, config)
    }
}

#[test]
fn test_stress() {
    // Check if running as worker subprocess first
    if is_worker_process() {
        worker::worker_main();
        return;
    }

    // Parse config first to get data_dir for log file path
    let config = StressConfig::from_args();

    // Clean up previous test data
    let _ = std::fs::remove_dir_all(&config.data_dir);
    let _ = std::fs::remove_dir_all(&config.refstore_path);
    clear_pending_dir(&config.pending_dir);

    // Create data_dir so TiKV log file can be written by worker
    std::fs::create_dir_all(&config.data_dir).expect("failed to create data_dir");

    // Control process logs to stdout (default behavior)
    // Worker process logs to tikv.log (configured in spawn_worker)
    test_util::init_log_for_test();

    info!("Stress test starting"; "tikv_log" => ?config.data_dir.join("tikv.log"));

    stress_test_main(config).expect("stress test failed");
}
