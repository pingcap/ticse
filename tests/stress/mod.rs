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
    fs,
    path::Path,
    process::{Child, Command},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use rand::Rng;
use cluster::StressCluster;
use config::StressConfig;
use log_validator::LogValidationResult;
use pending::clear_pending_dir;
use refstore::RefStore;
use validator::{validate_all, ValidationOptions};

const WORKER_ENV_VAR: &str = "STRESS_WORKER";
const TEST_REPORT_NAME: &str = "test_report.txt";

#[derive(Clone, Copy)]
struct DiskUsageStats {
    final_bytes: u64,
    max_bytes: u64,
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
    info!(
        "Stress test started";
        "duration" => ?config.duration,
        "threads" => config.threads,
        "min_blackbox_interval" => ?config.min_blackbox_interval,
        "max_blackbox_interval" => ?config.max_blackbox_interval,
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

        // Black-box: Send SIGKILL after random interval
        if config.fault_mode.is_blackbox() {
            if let Some(status) = worker.try_wait()? {
                info!("Worker exited before crash injection"; "status" => ?status);
            } else {
                let interval_ms = rng.gen_range(
                    config.min_blackbox_interval.as_millis()..=config.max_blackbox_interval.as_millis(),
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
        let validation_options = ValidationOptions {
            allow_locked_skips: config.fault_mode.is_whitebox(),
        };
        validate_all(
            &refstore,
            &cluster,
            &config.pending_dir,
            config.log_allowlist_path.as_deref(),
            &validation_options,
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
    let validation_options = ValidationOptions {
        allow_locked_skips: false,
    };
    validate_all(
        &refstore,
        &cluster,
        &config.pending_dir,
        config.log_allowlist_path.as_deref(),
        &validation_options,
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
    let perf_report = read_perf_report(&config.data_dir);
    if let Some(report) = &perf_report {
        info!("Performance report"; "report" => report);
    }

    write_test_report(
        &config,
        Some(region_count),
        Some(region_count),
        disk_usage,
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
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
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

fn append_summary(lines: &mut Vec<String>, config: &StressConfig) {
    lines.push("summary:".to_string());
    lines.push(format!("  - duration_s: {}", config.duration.as_secs()));
    lines.push(format!("  - threads: {}", config.threads));
    lines.push(format!("  - fault_mode: {}", fault_mode_name(config)));
}

fn append_region_stats(
    lines: &mut Vec<String>,
    final_region_count: Option<u64>,
    max_region_count: Option<u64>,
) {
    lines.push("regions:".to_string());
    match (final_region_count, max_region_count) {
        (Some(final_count), Some(max_count)) => {
            lines.push(format!("  - final: {}", final_count));
            lines.push(format!("  - max: {}", max_count));
            lines.push(format!("  - multi_region_covered: {}", max_count >= 2));
            if max_count < 2 {
                lines.push(
                    "multi_region_hint: increase split/batch_split frequency".to_string(),
                );
            }
        }
        _ => {
            lines.push("  - final: unknown".to_string());
            lines.push("  - max: unknown".to_string());
            lines.push("  - multi_region_covered: unknown".to_string());
        }
    }
}

fn append_disk_usage(lines: &mut Vec<String>, disk_usage: Option<DiskUsageStats>) {
    lines.push("disk_usage_bytes:".to_string());
    if let Some(usage) = disk_usage {
        lines.push(format!("  - final: {}", usage.final_bytes));
        lines.push(format!("  - max: {}", usage.max_bytes));
    } else {
        lines.push("  - final: unknown".to_string());
        lines.push("  - max: unknown".to_string());
    }
}

fn append_log_stats(lines: &mut Vec<String>, log_stats: Option<LogValidationResult>) {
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
}

fn append_perf_report(lines: &mut Vec<String>, perf_report: Option<String>) {
    if let Some(report) = perf_report {
        lines.push("perf_report:".to_string());
        for line in report.lines() {
            lines.push(format!("  {}", line));
        }
    } else {
        lines.push("perf_report: unavailable".to_string());
    }
}

fn format_test_report(
    config: &StressConfig,
    max_region_count: Option<u64>,
    final_region_count: Option<u64>,
    disk_usage: Option<DiskUsageStats>,
    log_stats: Option<LogValidationResult>,
    perf_report: Option<String>,
) -> String {
    let mut lines = Vec::new();
    lines.push("stress_test_report".to_string());
    append_summary(&mut lines, config);
    append_region_stats(&mut lines, final_region_count, max_region_count);
    append_disk_usage(&mut lines, disk_usage);
    append_log_stats(&mut lines, log_stats);
    append_perf_report(&mut lines, perf_report);
    lines.join("\n")
}

fn write_test_report(
    config: &StressConfig,
    final_region_count: Option<u64>,
    max_region_count: Option<u64>,
    disk_usage: Option<DiskUsageStats>,
    perf_report: Option<String>,
) -> Result<()> {
    let log_stats = load_log_stats(&config.data_dir, config.log_allowlist_path.as_deref());
    let report = format_test_report(
        config,
        max_region_count,
        final_region_count,
        disk_usage,
        log_stats,
        perf_report,
    );
    let report_path = config.data_dir.join(TEST_REPORT_NAME);
    fs::write(&report_path, report.as_bytes()).context("write test report failed")?;
    info!("Test report written"; "path" => ?report_path);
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
