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
    config.validate()?;
    if config.fault_mode.is_none() {
        return run_no_fault_test(config);
    }

    let start = Instant::now();
    let mut crash_count = 0;
    let mut rng = rand::thread_rng();

    info!(
        "Stress test started";
        "duration" => ?config.duration,
        "threads" => config.threads,
        "min_crash_interval" => ?config.min_crash_interval,
        "max_crash_interval" => ?config.max_crash_interval,
        "gc_interval" => ?config.gc_interval,
        "dfs_gc_interval" => ?config.dfs_gc_interval,
        "local_file_gc_interval" => ?config.local_file_gc_interval,
        "local_file_gc_timeout" => ?config.local_file_gc_timeout,
        "dfs_gc_start_time_safe_interval" => ?config.dfs_gc_start_time_safe_interval,
        "dfs_gc_lifetime" => ?config.dfs_gc_lifetime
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

        // Query region count after validation to track region splits
        let region_count = cluster.get_region_ids()?.len();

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
    Ok(())
}

fn run_no_fault_test(config: StressConfig) -> Result<()> {
    config.validate()?;
    info!(
        "No-fault stress test started";
        "duration" => ?config.duration,
        "threads" => config.threads
    );

    let mut worker = spawn_worker(&config)?;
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

    if let Some(report) = read_perf_report(&config.data_dir) {
        info!("Performance report"; "report" => report);
    }

    cluster.stop();
    info!("No-fault stress test completed");
    Ok(())
}

/// Build config arguments for worker subprocess.
fn build_config_args(config: &StressConfig) -> Vec<String> {
    let fault_mode_str = match (config.fault_mode.blackbox, config.fault_mode.whitebox) {
        (true, true) => "combined",
        (false, true) => "whitebox",
        (true, false) => "blackbox",
        _ => "none",
    };

    let mut args = vec![
        // Test settings
        format!("duration={}", config.duration.as_secs()),
        format!("gc_interval_secs={}", config.gc_interval.as_secs()),
        format!("dfs_gc_interval_secs={}", config.dfs_gc_interval.as_secs()),
        format!(
            "local_file_gc_interval_secs={}",
            config.local_file_gc_interval.as_secs()
        ),
        format!(
            "local_file_gc_timeout_secs={}",
            config.local_file_gc_timeout.as_secs()
        ),
        format!(
            "dfs_gc_start_time_safe_interval_secs={}",
            config.dfs_gc_start_time_safe_interval.as_secs()
        ),
        format!(
            "dfs_gc_lifetime_secs={}",
            config.dfs_gc_lifetime.map(|d| d.as_secs()).unwrap_or(0)
        ),
        format!("threads={}", config.threads),
        format!("key_range={}", config.key_range),
        format!("shared_keyspace={}", config.shared_keyspace),
        format!(
            "key_distribution={}",
            config.key_distribution.as_str()
        ),
        format!("hot_key_percent={}", config.hot_key_percent),
        format!("hot_op_percent={}", config.hot_op_percent),
        format!("zipf_exponent={}", config.zipf_exponent),
        format!("enable_blob={}", config.enable_blob),
        format!("value_size_min={}", config.value_size_min),
        format!("value_size_max={}", config.value_size_max),
        format!("batch_size={}", config.batch_size),
        format!("write_batch_min={}", config.write_batch_min),
        format!("write_batch_max={}", config.write_batch_max),
        format!("ops_per_refstore_sync={}", config.ops_per_refstore_sync),
        // Paths
        format!("data_dir={}", config.data_dir.to_string_lossy()),
        format!("refstore_path={}", config.refstore_path.to_string_lossy()),
        format!("pending_dir={}", config.pending_dir.to_string_lossy()),
        // Background operation frequencies
        format!("ingest_one_in={}", config.ingest_one_in),
        format!("flush_one_in={}", config.flush_one_in),
        format!("compaction_one_in={}", config.compaction_one_in),
        format!("split_one_in={}", config.split_one_in),
        format!("merge_one_in={}", config.merge_one_in),
        format!("scan_one_in={}", config.scan_one_in),
        format!("scan_max_limit={}", config.scan_max_limit),
        format!("batch_get_one_in={}", config.batch_get_one_in),
        format!("batch_get_size={}", config.batch_get_size),
        format!("batch_split_one_in={}", config.batch_split_one_in),
        format!("batch_split_size={}", config.batch_split_size),
        format!("write_only={}", config.write_only),
        format!("op_mix_put_pct={}", config.op_mix_put_pct),
        format!("op_mix_get_pct={}", config.op_mix_get_pct),
        format!("op_mix_delete_pct={}", config.op_mix_delete_pct),
        format!("op_mix_scan_pct={}", config.op_mix_scan_pct),
        format!("op_mix_batch_get_pct={}", config.op_mix_batch_get_pct),
        // Fault injection
        format!("fault_mode={}", fault_mode_str),
        format!("failpoint_rate={}", config.failpoint_error_rate),
    ];

    if let Some(seed) = config.seed {
        args.push(format!("seed={}", seed));
    }
    if let Some(ref path) = config.log_allowlist_path {
        args.push(format!("log_allowlist={}", path.to_string_lossy()));
    }

    args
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

/// Spawn worker subprocess with config passed via command line arguments.
fn spawn_worker(config: &StressConfig) -> Result<Child> {
    let current_exe = std::env::current_exe().context("failed to get current exe")?;

    debug!("Spawning worker"; "exe" => ?current_exe);

    let mut cmd = Command::new(&current_exe);

    // Set worker process environment
    cmd.env(WORKER_ENV_VAR, "1");
    if config.fault_mode.is_whitebox() {
        cmd.env("FAIL_POINT", "1");
    }

    // Worker process logs to tikv.log (TiKV runtime logs for validation)
    // Note: TiKV's internal logging is configured via conf.log.file.filename in
    // cluster.rs
    let tikv_log = config.data_dir.join("tikv.log");
    cmd.env("LOG_FILE", &tikv_log);
    cmd.env("LOG_APPEND", "1");

    // Test harness arguments
    cmd.args(["--exact", "test_stress", "--nocapture", "--"]);

    // Config arguments (passed after --)
    cmd.args(build_config_args(config));

    // Suppress worker stdout/stderr - logs go to tikv.log file
    // Control process stdout remains clean for framework logs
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

        if !config.enable_blob_overridden {
            let seed = config.seed.unwrap_or(0);
            config.enable_blob = seed % 2 == 0;
            config.enable_blob_overridden = true;
            info!(
                "Randomized blob table setting";
                "enable_blob" => config.enable_blob,
                "seed" => seed
            );
        }

        // Clean up from any previous runs BEFORE saving config
        let _ = std::fs::remove_dir_all(&config.refstore_path);
        clear_pending_dir(&config.pending_dir);

        // Initialize clean cluster data dir
        let _ = StressCluster::new_clean(&config);

        // Save config to TOML file AFTER data_dir is created
        let timestamp = chrono::Local::now().format("%Y%m%d-%H%M%S");
        let current_path = config.data_dir.join("stress-test.toml");
        let archive_path = config
            .data_dir
            .join(format!("stress-test-{}.toml", timestamp));

        if let Err(e) = config.save_toml(&current_path) {
            warn!("Failed to save config to TOML"; "error" => ?e, "path" => ?current_path);
        } else {
            info!("Config saved"; "path" => ?current_path);
        }

        if let Err(e) = config.save_toml(&archive_path) {
            warn!("Failed to save archived config"; "error" => ?e, "path" => ?archive_path);
        } else {
            info!("Archived config saved"; "path" => ?archive_path);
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
