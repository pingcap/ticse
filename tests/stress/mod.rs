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
//!    - But server background threads (Flush/Compaction) are triggered by:
//!      a. Memtable size thresholds (deterministic given same writes)
//!      b. Thread scheduling by OS (NON-deterministic)
//!      c. Auto-compaction triggers (partially non-deterministic)
//!    - Failpoint is enabled globally BEFORE client.kv_mutate()
//!    - But background thread may hit it at different times across runs
//!    - Example race:
//!      ```
//!      Run 1: fail::cfg("flush_error") → client.put() → [background flush hits error]
//!      Run 2: fail::cfg("flush_error") → [background flush hits error EARLY] → client.put()
//!      ```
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
//! Architecture:
//! - Control process: spawns worker, sends SIGKILL, verifies data
//! - Worker subprocess: runs cluster + workload until killed

#[macro_use]
extern crate slog_global;

mod cluster;
mod config;
mod error_injection;
mod failpoint;
mod ingest_helper;
mod log_validator;
mod pending;
mod refstore;
mod state_validator;
mod validator;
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
use validator::validate_all;

const WORKER_ENV_VAR: &str = "STRESS_WORKER";

/// Run the stress test main loop (control process).
///
/// Spawns worker subprocess, waits random interval, sends SIGKILL,
/// then verifies data consistency. Repeats until duration expires.
pub fn run_stress_test(config: StressConfig) -> Result<()> {
    let start = Instant::now();
    let mut crash_count = 0;
    let mut rng = rand::thread_rng();
    let mut last_gc = Instant::now();

    info!(
        "Stress test started";
        "duration" => ?config.duration,
        "threads" => config.threads,
        "min_crash_interval" => ?config.min_crash_interval,
        "max_crash_interval" => ?config.max_crash_interval
    );

    while start.elapsed() < config.duration {
        // Spawn worker subprocess
        let worker = spawn_worker(&config)?;
        let worker_pid = worker.id();

        info!("Worker spawned"; "pid" => worker_pid, "crash_count" => crash_count);

        // Black-box: Send SIGKILL after random interval
        if config.fault_mode.is_blackbox() {
            let interval_ms = rng.gen_range(
                config.min_crash_interval.as_millis()..=config.max_crash_interval.as_millis(),
            ) as u64;
            std::thread::sleep(Duration::from_millis(interval_ms));

            // Send SIGKILL to worker using libc
            let result = unsafe { libc::kill(worker_pid as i32, libc::SIGKILL) };
            if result != 0 {
                anyhow::bail!("failed to send SIGKILL");
            }
            info!("Worker killed with SIGKILL"; "interval_ms" => interval_ms);
        }

        // Wait for worker to exit (SIGKILL or failpoint crash)
        let mut worker = worker;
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

        // Trigger GC every 10 minutes for long-running tests
        if last_gc.elapsed() > Duration::from_secs(600) {
            info!("Triggering GC"; "elapsed_since_last_gc" => ?last_gc.elapsed());
            if let Err(e) = cluster.trigger_gc() {
                warn!("GC failed"; "error" => ?e);
            } else {
                last_gc = Instant::now();
                info!("GC completed successfully");
            }
        }

        // Query region count after validation to track region splits
        let region_count = cluster.get_region_ids()?.len();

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
    Ok(())
}

/// Spawn worker subprocess with config passed via command line arguments.
fn spawn_worker(config: &StressConfig) -> Result<Child> {
    let current_exe = std::env::current_exe().context("failed to get current exe")?;

    debug!("Spawning worker"; "exe" => ?current_exe);

    let fault_mode_str = if config.fault_mode.blackbox && config.fault_mode.whitebox {
        "combined"
    } else if config.fault_mode.whitebox {
        "whitebox"
    } else {
        "blackbox"
    };

    let mut cmd = Command::new(&current_exe);
    cmd.env(WORKER_ENV_VAR, "1")
        // For nextest: run exact test name
        .arg("--exact")
        .arg("test_stress")
        .arg("--nocapture")
        .arg("--")
        // Pass all config as command line arguments
        .arg(format!("duration={}", config.duration.as_secs()))
        .arg(format!("threads={}", config.threads))
        .arg(format!("key_range={}", config.key_range))
        .arg(format!("value_size={}", config.value_size))
        .arg(format!("batch_size={}", config.batch_size))
        .arg(format!("data_dir={}", config.data_dir.to_string_lossy()))
        .arg(format!("refstore_path={}", config.refstore_path.to_string_lossy()))
        .arg(format!("pending_dir={}", config.pending_dir.to_string_lossy()))
        .arg(format!("ops_per_refstore_sync={}", config.ops_per_refstore_sync))
        .arg(format!("ingest_one_in={}", config.ingest_one_in))
        .arg(format!("flush_one_in={}", config.flush_one_in))
        .arg(format!("compaction_one_in={}", config.compaction_one_in))
        .arg(format!("split_one_in={}", config.split_one_in))
        .arg(format!("merge_one_in={}", config.merge_one_in))
        .arg(format!("delete_range_one_in={}", config.delete_range_one_in))
        .arg(format!("delete_range_width={}", config.delete_range_width))
        .arg(format!("scan_one_in={}", config.scan_one_in))
        .arg(format!("scan_max_limit={}", config.scan_max_limit))
        .arg(format!("batch_get_one_in={}", config.batch_get_one_in))
        .arg(format!("batch_get_size={}", config.batch_get_size))
        .arg(format!("batch_split_one_in={}", config.batch_split_one_in))
        .arg(format!("batch_split_size={}", config.batch_split_size))
        .arg(format!("fault_mode={}", fault_mode_str))
        .arg(format!("failpoint_rate={}", config.failpoint_error_rate))
        // Inherit stdout/stderr for debugging
        .stdout(std::process::Stdio::inherit())
        .stderr(std::process::Stdio::inherit());

    if let Some(seed) = config.seed {
        cmd.arg(format!("seed={}", seed));
    }

    if let Some(ref path) = config.log_allowlist_path {
        cmd.arg(format!("log_allowlist={}", path.to_string_lossy()));
    }

    if config.fault_mode.is_whitebox() {
        cmd.env("FAIL_POINT", "1");
    }

    let child = cmd.spawn().context("failed to spawn worker subprocess")?;

    // Give worker time to initialize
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
pub fn stress_test_main(mut config: StressConfig) -> Result<()> {
    if is_worker_process() {
        worker::worker_main();
        Ok(())
    } else {
        // Generate seed if not set
        if config.seed.is_none() {
            use std::time::SystemTime;
            let seed = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            config.seed = Some(seed);
            info!("Generated seed from timestamp"; "seed" => seed);
        }

        // Clean up from any previous runs BEFORE saving config
        let _ = std::fs::remove_dir_all(&config.refstore_path);
        clear_pending_dir(&config.pending_dir);

        // Initialize clean cluster data dir
        let _ = StressCluster::new_clean(&config);

        // Save config to TOML file AFTER data_dir is created
        let timestamp = chrono::Local::now().format("%Y%m%d-%H%M%S");
        let config_path = config
            .data_dir
            .join(format!("stress-test-{}.toml", timestamp));

        if let Err(e) = config.save_toml(&config_path) {
            warn!("Failed to save config to TOML"; "error" => ?e);
        } else {
            info!("Config saved"; "path" => ?config_path);
        }

        run_stress_test(config)
    }
}

#[test]
fn test_stress() {
    // Check if running as worker subprocess first
    if is_worker_process() {
        worker::worker_main();
        return;
    }

    // Initialize logger for debugging
    test_util::init_log_for_test();

    // Parse config from command line arguments
    let config = StressConfig::from_args();

    // Clean up previous test data
    let _ = std::fs::remove_dir_all(&config.data_dir);
    let _ = std::fs::remove_dir_all(&config.refstore_path);
    clear_pending_dir(&config.pending_dir);

    stress_test_main(config).expect("stress test failed");
}
