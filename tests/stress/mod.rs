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
//! │       ├─ on startup: fail::cfg() all failpoints once                │
//! │       ├─ for each operation:                                        │
//! │       │   ├─ generator.next_op()           // Seeded RNG            │
//! │       │   ├─ client.kv_mutate() ───────────┐ // gRPC call          │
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
//! │  │    └─ flush_memtable()                                          │ │
//! │  │       ├─ fail_point!("kvengine_sst_write_io_error")             │ │
//! │  │       │    └─ should_inject() checks per-thread RNG             │ │
//! │  │       ├─ write SST to DFS                                       │ │
//! │  │       └─ fail_point!("kvengine_sst_sync_io_error")              │ │
//! │  │                                                                  │ │
//! │  │  [Compaction Worker Thread]                                     │ │
//! │  │    └─ run_compaction()                                          │ │
//! │  │       ├─ fail_point!("kvengine_file_rename_error")              │ │
//! │  │       └─ merge SSTs                                             │ │
//! │  │                                                                  │ │
//! │  │  [IoWorker Thread] (rfengine)                                   │ │
//! │  │    └─ persist_raft_logs()                                       │ │
//! │  │       └─ fail_point!("rfengine_wal_sync_io_error")              │ │
//! │  │                                                                  │ │
//! │  └──────────────────────────────────────────────────────────────────┘ │
//! │                                                                       │
//! │  [RefStore - Test Oracle]                                            │
//! │    └─ RocksDB instance (persistent HashMap)                          │
//! │                                                                       │
//! │  [Failpoint Injection Layer]                                         │
//! │    ├─ fail-rs: all failpoints globally enabled ("return")            │
//! │    └─ engine_traits::error_injection: per-thread RNG gating          │
//! │       └─ should_inject() → rng.gen::<f64>() < error_rate             │
//! └───────────────────────────────────────────────────────────────────────┘
//! ```
//!
//! ## Key Points
//!
//! 1. **Single Process, Multiple Threads**:
//!    - Worker subprocess embeds TiKV server (not separate process)
//!    - TiKV runs in multiple threads within same process
//!
//! 2. **Two-Layer Failpoint Injection**:
//!    - Layer 1 (fail-rs): All failpoints globally enabled once at startup
//!    - Layer 2 (engine_traits::error_injection): Per-thread RNG gating
//!    - Each thread's should_inject() uses seeded RNG to decide injection
//!    - No per-operation enable/disable races
//!
//! 3. **Thread Boundaries**:
//!    - Test thread: Orchestrates workload
//!    - gRPC threads: Handle client requests
//!    - RaftWorker/ApplyWorker: Raft consensus + apply mutations
//!    - Flush/Compaction workers: Background LSM maintenance
//!    - IoWorker: Async Raft log persistence
//!
//! 4. **Why Replay Is NOT Deterministic**:
//!    - Per-thread RNG sequences ARE deterministic (same seed → same sequence)
//!    - But server background threads are triggered non-deterministically: a.
//!      Memtable size thresholds (deterministic given same writes) b. Thread
//!      scheduling by OS (NON-deterministic) c. Auto-compaction triggers
//!      (partially non-deterministic)
//!    - Same thread hits same RNG sequence, but which thread runs first varies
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
//! - Per-thread failpoint injection sequence (each thread's RNG is seeded)
//!
//! **Non-deterministic (not controlled by seed)**:
//! - Background thread scheduling (OS-controlled)
//! - Which thread hits a failpoint first across runs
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
mod report;
mod state_validator;
mod validator;
mod value;
mod worker;
mod workload;

use std::{
    process::{Child, Command},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use cluster::StressCluster;
use config::StressConfig;
use pending::clear_pending_dir;
use rand::Rng;
use refstore::RefStore;
use report::{dir_size_bytes, read_worker_report, write_test_report, DiskUsageStats};
use validator::{validate_all, ValidationOptions};

const WORKER_ENV_VAR: &str = "STRESS_WORKER";

/// Statistics tracked across crash iterations.
struct StressTestStats {
    crash_count: u32,
    max_region_count: u64,
    final_region_count: Option<u64>,
    max_disk_bytes: u64,
    final_disk_bytes: Option<u64>,
}

impl StressTestStats {
    fn new() -> Self {
        Self {
            crash_count: 0,
            max_region_count: 0,
            final_region_count: None,
            max_disk_bytes: 0,
            final_disk_bytes: None,
        }
    }

    fn record_iteration(&mut self, region_count: u64, disk_bytes: Option<u64>) {
        self.crash_count += 1;
        self.max_region_count = self.max_region_count.max(region_count);
        self.final_region_count = Some(region_count);
        if let Some(bytes) = disk_bytes {
            self.max_disk_bytes = self.max_disk_bytes.max(bytes);
            self.final_disk_bytes = Some(bytes);
        }
    }

    fn disk_usage(&self) -> Option<DiskUsageStats> {
        self.final_disk_bytes.map(|bytes| DiskUsageStats {
            final_bytes: bytes,
            max_bytes: self.max_disk_bytes,
        })
    }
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
    let mut stats = StressTestStats::new();
    let mut rng = rand::thread_rng();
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
        let mut sigkill_sent = false;

        info!("Worker spawned"; "pid" => worker_pid, "crash_count" => stats.crash_count);

        // Black-box: Send SIGKILL after random interval
        if config.fault_mode.is_blackbox() {
            if let Some(status) = worker.try_wait()? {
                info!("Worker exited before crash injection"; "status" => ?status);
            } else {
                let interval_ms = rng.gen_range(
                    config.min_blackbox_interval.as_millis()
                        ..=config.max_blackbox_interval.as_millis(),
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
                        sigkill_sent = true;
                        info!("Worker killed with SIGKILL"; "interval_ms" => interval_ms);
                    }
                }
            }
        }

        // White-box: failpoints should crash the worker. If not, enforce a max wait.
        // Use max_blackbox_interval as the per-iteration timeout so multiple crash
        // iterations fit within the overall test duration.
        if config.fault_mode.is_whitebox() && !config.fault_mode.is_blackbox() {
            let per_iteration_timeout = config.max_blackbox_interval;
            let deadline = Instant::now() + per_iteration_timeout;
            while Instant::now() < deadline {
                if worker.try_wait()?.is_some() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            if worker.try_wait()?.is_none() {
                let result = unsafe { libc::kill(worker_pid as i32, libc::SIGKILL) };
                if result != 0 {
                    let err = std::io::Error::last_os_error();
                    if err.raw_os_error() == Some(libc::ESRCH) {
                        info!("Worker already exited before SIGKILL"; "error" => ?err);
                    } else {
                        anyhow::bail!("failed to send SIGKILL: {:?}", err);
                    }
                } else {
                    sigkill_sent = true;
                    info!("Worker killed with SIGKILL"; "timeout_ms" => per_iteration_timeout.as_millis() as u64);
                }
            }
        }

        // Wait for worker to exit (SIGKILL or failpoint crash)
        let status = worker.wait().context("failed to wait for worker")?;
        if config.fault_mode.is_blackbox() {
            if !sigkill_sent && !status.success() {
                anyhow::bail!(
                    "worker exited before crash injection with non-zero status: {:?}",
                    status
                );
            }
        } else if !status.success() {
            if !sigkill_sent {
                anyhow::bail!("worker exited with non-zero status: {:?}", status);
            }
        }

        // Restart cluster for verification
        // PD is marked as bootstrapped so TiKV recovers regions from local storage
        let mut cluster = StressCluster::new(&config)?;
        cluster.start_for_restart()?;

        // Load refstore state for verification
        let refstore = RefStore::open(&config.refstore_path)?;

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
        let region_count = cluster.get_region_ids()?.len() as u64;
        let disk_bytes = match dir_size_bytes(&config.data_dir) {
            Ok(size) => Some(size),
            Err(err) => {
                warn!("Failed to compute disk usage"; "error" => ?err);
                None
            }
        };
        stats.record_iteration(region_count, disk_bytes);

        // Stop the verification cluster before the next iteration to avoid port reuse
        // conflicts.
        cluster.stop();
        std::thread::sleep(Duration::from_millis(200));

        info!(
            "Crash verification completed";
            "crash_count" => stats.crash_count,
            "region_count" => region_count,
            "elapsed" => ?start.elapsed()
        );
    }

    info!(
        "Stress test completed successfully";
        "crash_count" => stats.crash_count
    );
    write_test_report(
        &config,
        stats.final_region_count,
        stats.final_region_count.map(|_| stats.max_region_count),
        stats.disk_usage(),
        read_worker_report(&config.data_dir),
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

    let refstore = RefStore::open(&config.refstore_path)?;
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
    let worker_report = read_worker_report(&config.data_dir);
    if let Some(report) = &worker_report {
        info!("Worker report"; "report" => report);
    }

    write_test_report(
        &config,
        Some(region_count),
        Some(region_count),
        disk_usage,
        worker_report,
    )?;

    cluster.stop();
    info!("No-fault stress test completed");
    Ok(())
}

/// Collect stress test arguments from STRESS_ARGS.
///
/// Returns key=value pairs that should be passed through to worker subprocess.
fn collect_stress_args() -> Vec<String> {
    std::env::var("STRESS_ARGS")
        .ok()
        .map(|value| {
            value
                .split_whitespace()
                .map(|arg| arg.strip_prefix("--").unwrap_or(arg).to_string())
                .collect()
        })
        .unwrap_or_default()
}

/// Check if failpoint injection is needed (whitebox, combined, or all modes).
fn is_whitebox_mode(args: &[String]) -> bool {
    args.iter().any(|arg| {
        arg == "fault_mode=whitebox" || arg == "fault_mode=all" || arg == "fault_mode=combined"
    })
}

/// Spawn worker subprocess with arguments passed via STRESS_ARGS env var.
fn spawn_worker(args: &[String], data_dir: &std::path::Path) -> Result<Child> {
    let current_exe = std::env::current_exe().context("failed to get current exe")?;

    debug!("Spawning worker"; "exe" => ?current_exe, "args" => ?args);

    let mut cmd = Command::new(&current_exe);

    // Pass config via STRESS_ARGS environment variable.
    // Worker's from_args() reads from this env var.
    let stress_args = args.join(" ");
    cmd.env("STRESS_ARGS", &stress_args);

    // Set worker process environment
    cmd.env(WORKER_ENV_VAR, "1");
    if is_whitebox_mode(args) {
        cmd.env("FAIL_POINT", "1");
    }

    // Worker process logs to worker.log; TiKV runtime logs stay in tikv.log.
    let worker_log = data_dir.join("worker.log");
    cmd.env("LOG_FILE", &worker_log);
    cmd.env("LOG_APPEND", "1");
    cmd.env("RFENGINE_LOCK_DIAG", "1");

    // Test harness arguments (no config args needed, they're in STRESS_ARGS)
    cmd.args(["--exact", "test_stress", "--nocapture"]);

    // Capture worker stdout/stderr for debugging unexpected exits.
    let worker_stdout = data_dir.join("worker.stdout");
    let worker_stderr = data_dir.join("worker.stderr");
    let stdout_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(worker_stdout)
        .context("failed to open worker stdout log")?;
    let stderr_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(worker_stderr)
        .context("failed to open worker stderr log")?;
    cmd.stdout(stdout_file).stderr(stderr_file);

    let child = cmd.spawn().context("failed to spawn worker subprocess")?;

    // Give worker time to initialize cluster
    std::thread::sleep(Duration::from_millis(1000));

    Ok(child)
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
        if let Err(e) = StressCluster::new_clean(&config) {
            warn!("failed to clean cluster data"; "error" => %e);
        }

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
