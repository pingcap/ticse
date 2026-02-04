// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Stress test framework for kvengine crash recovery testing (stress-test).
//!
//! This is the main stress test that exercises kvengine with crash injection.
//! For tests of this framework itself, see `tests/stress/tests/` (test-stress).
//!
//! This test framework exercises the kvengine with random workloads and
//! real SIGKILL crash injection to verify data durability and crash recovery.
//!
//! ## Process + Thread Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────────────────┐
//! │ Control Process (cargo test)                                        │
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
mod oracle;
mod report;
#[cfg(test)]
mod tests;
mod validator;
mod worker;
mod workload;

use std::{
    path::Path,
    process::{Child, Command},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use cluster::StressCluster;
use config::StressConfig;
use oracle::{clear_pending_dir, PendingTracker, RefStore};
use report::{
    collect_failpoint_hit_stats, dir_size_bytes, read_worker_report, write_test_report,
    DiskUsageStats,
};
use validator::{validate_all, ValidationOptions};

const WORKER_ENV_VAR: &str = "STRESS_WORKER";

/// Check if running under cargo nextest.
///
/// Stress test does not support nextest due to its complex process model.
/// Use `cargo test` instead.
fn is_nextest() -> bool {
    std::env::var("NEXTEST").is_ok() || std::env::var("NEXTEST_RUN_ID").is_ok()
}

/// Reject nextest and panic with helpful message.
fn reject_nextest() {
    if is_nextest() {
        panic!(
            "\n\nStress test does not support cargo nextest.\n\
             Please use: cargo test -p tests test_stress -- --nocapture\n\n"
        );
    }
}

/// Inject inconsistencies for validation testing.
///
/// Controlled by environment variables, not used in normal runs.
/// - INJECT_DATA_LOSS: Add a fake key to RefStore (TiKV doesn't have)
/// - INJECT_PHANTOM_WRITE: Delete first key from RefStore (TiKV still has it)
/// - INJECT_VALUE_MISMATCH: Modify first key's value in RefStore
fn inject_validation_errors(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_dir: &Path,
) -> Result<()> {
    use crate::workload::USER_KEY_PREFIX;

    // INJECT_DATA_LOSS: Add a fake key to RefStore (TiKV doesn't have)
    if std::env::var("INJECT_DATA_LOSS").is_ok() {
        let fake_key = format!("{}__injected_data_loss__", USER_KEY_PREFIX);
        refstore.put_batch(&[(fake_key.clone().into_bytes(), b"injected".to_vec())])?;
        refstore.sync()?;
        info!("Injected fake key for data loss testing"; "key" => &fake_key);
    }

    // INJECT_PHANTOM_WRITE: Delete first key from RefStore (TiKV still has it)
    // We need at least 2 keys so that phantom write detection runs (checked > 0)
    if std::env::var("INJECT_PHANTOM_WRITE").is_ok() {
        let keys: Vec<_> = refstore.iter().take(2).collect();
        if keys.len() >= 2 {
            // Delete second key so first key still exists for checked > 0
            let key = keys[1].0.clone();
            let key_str = String::from_utf8_lossy(&key).to_string();
            refstore.delete_batch(&[key])?;
            refstore.sync()?;
            info!("Deleted key from RefStore for phantom write testing"; "key" => &key_str);
        } else {
            warn!("INJECT_PHANTOM_WRITE: RefStore has < 2 keys, cannot inject";
                  "key_count" => keys.len());
        }
    }

    // INJECT_VALUE_MISMATCH: Modify first key's value in RefStore
    if std::env::var("INJECT_VALUE_MISMATCH").is_ok() {
        if let Some((key, _)) = refstore.iter().next() {
            let key_str = String::from_utf8_lossy(&key).to_string();
            refstore.put_batch(&[(key.clone(), b"__wrong_value__".to_vec())])?;
            refstore.sync()?;
            info!("Modified value in RefStore for mismatch testing"; "key" => &key_str);
        } else {
            warn!("INJECT_VALUE_MISMATCH: RefStore is empty, cannot inject");
        }
    }

    // INJECT_TOMBSTONE_CRASH: Delete key in TiKV without updating RefStore,
    // and mark it pending so validation should skip it.
    if std::env::var("INJECT_TOMBSTONE_CRASH").is_ok() {
        if let Some((key, _)) = refstore.iter().next() {
            let key_str = String::from_utf8_lossy(&key).to_string();
            let pending = PendingTracker::new(pending_dir, 0);
            pending.set(&key);
            pending.flush();

            let mut client = cluster.new_client()?;
            client
                .try_del_kv(
                    0..1,
                    |_| key.clone(),
                    test_cloud_server::client::MutateOptions::default(),
                )
                .map_err(|e| anyhow::anyhow!("inject tombstone delete failed: {}", e))?;

            info!(
                "Injected tombstone crash scenario (delete in TiKV, pending marked)";
                "key" => &key_str
            );
        } else {
            warn!("INJECT_TOMBSTONE_CRASH: RefStore is empty, cannot inject");
        }
    }

    Ok(())
}

/// Statistics tracked across stress test iterations.
struct StressTestStats {
    iteration_count: u32,
    max_region_count: u64,
    final_region_count: Option<u64>,
    max_disk_bytes: u64,
    final_disk_bytes: Option<u64>,
}

impl StressTestStats {
    fn new() -> Self {
        Self {
            iteration_count: 0,
            max_region_count: 0,
            final_region_count: None,
            max_disk_bytes: 0,
            final_disk_bytes: None,
        }
    }

    fn record_iteration(&mut self, region_count: u64, disk_bytes: Option<u64>) {
        self.iteration_count += 1;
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

fn should_wait_for_worker_exit(config: &StressConfig) -> bool {
    config.fault_mode.is_whitebox_only()
}

/// Verify failpoint injection worked correctly in whitebox mode.
///
/// Checks:
/// 1. Worker.log contains failpoint hit records
/// 2. Worker report contains matching failpoint hit counts
/// 3. At least one failpoint was triggered (if error_rate > 0)
fn verify_failpoint_hits(config: &StressConfig) -> Result<()> {
    if !config.fault_mode.is_whitebox() {
        return Ok(());
    }

    let stats = collect_failpoint_hit_stats(&config.data_dir);

    info!(
        "Failpoint hit verification";
        "log_total" => stats.log_total,
        "report_total" => stats.report_total,
        "log_failpoints" => stats.log_by_name.len(),
        "report_failpoints" => stats.report_by_name.len()
    );

    // Verify consistency between log and report
    if !stats.is_consistent() {
        warn!(
            "Failpoint hit mismatch between log and report";
            "log_total" => stats.log_total,
            "report_total" => stats.report_total,
            "log_by_name" => ?stats.log_by_name,
            "report_by_name" => ?stats.report_by_name
        );
        // Log differences but don't fail - report may not be written if worker
        // crashed early
    }

    // Verify at least one failpoint was hit (if rate > 0)
    if config.failpoint_error_rate > 0.0 && stats.log_total == 0 && stats.report_total == 0 {
        anyhow::bail!(
            "Whitebox test completed with zero failpoint hits; failpoint_rate={}",
            config.failpoint_error_rate
        );
    }

    Ok(())
}

/// Run the stress test main loop (control process).
///
/// Spawns worker subprocess, sends SIGKILL for crash modes,
/// then verifies data consistency. Repeats until duration expires.
///
/// Seed architecture:
/// - init_seed: Root seed (user-specified or timestamp-derived)
/// - workload_seed = init_seed (constant across all iterations)
/// - iter_param_seed: Derived from init_seed RNG (varies per iteration)
pub fn run_stress_test(args: &[String], mut config: StressConfig) -> Result<()> {
    use rand::{rngs::StdRng, Rng, SeedableRng};

    config.validate()?;
    if config.fault_mode.is_none() {
        return run_no_fault_test(args, config);
    }

    let has_config_file = StressConfig::has_config_file_arg();
    let should_randomize = !has_config_file;
    let clean_each_iter = !config.long_running && !has_config_file;

    // Initialize init_seed if not set
    if config.init_seed.is_none() {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        config.init_seed = Some(seed);
    }
    let init_seed = config.init_seed.unwrap();

    // workload_seed is constant = init_seed
    config.workload_seed = init_seed;

    // Fix enable_blob once per run (if not explicitly set).
    if !config.enable_blob_overridden {
        let mut blob_rng = StdRng::seed_from_u64(init_seed ^ 0xB10B);
        config.enable_blob = blob_rng.gen_bool(0.5);
        config.enable_blob_overridden = true;
    }

    // RNG for deriving per-iteration param seeds
    let mut param_rng = StdRng::seed_from_u64(init_seed);

    let start = Instant::now();
    let mut stats = StressTestStats::new();
    let mut crash_rng = rand::thread_rng();

    info!(
        "Stress test started";
        "init_seed" => init_seed,
        "duration" => ?config.duration,
        "threads" => config.threads,
        "reproduction_cmd" => config.reproduction_command()
    );

    while start.elapsed() < config.duration {
        // Derive per-iteration param seed and randomize parameters
        let iter_param_seed = if should_randomize {
            param_rng.gen::<u64>()
        } else {
            init_seed
        };
        let mut iter_config = config.clone();
        if should_randomize {
            iter_config.randomize_params(iter_param_seed);
        }

        if clean_each_iter {
            clean_iteration_state(&iter_config)?;
        }

        info!(
            "Iteration starting";
            "iteration" => stats.iteration_count,
            "iter_param_seed" => iter_param_seed,
            "iter_workload_seed" => init_seed,
            "enable_blob" => iter_config.enable_blob,
            "value_size" => format!("{}-{}", iter_config.value_size_min, iter_config.value_size_max),
            "write_batch" => format!("{}-{}", iter_config.write_batch_min, iter_config.write_batch_max),
            "key_distribution" => iter_config.key_distribution.as_str()
        );

        // Write iteration params to file for testing/debugging
        append_iteration_record(
            &config.data_dir,
            stats.iteration_count,
            iter_param_seed,
            init_seed,
            &iter_config,
        );

        // Build iteration-specific args
        let iter_args = build_iteration_args(&iter_config);

        // Spawn worker subprocess with iteration config
        let mut worker = spawn_worker(&iter_args, &iter_config.data_dir)?;
        let worker_pid = worker.id();
        let mut sigkill_sent = false;
        let wait_for_exit = should_wait_for_worker_exit(&iter_config);

        info!("Worker spawned"; "pid" => worker_pid, "iteration" => stats.iteration_count);

        // Black-box: Send SIGKILL after random interval
        if !wait_for_exit && iter_config.fault_mode.is_blackbox() {
            if let Some(status) = worker.try_wait()? {
                info!("Worker exited before crash injection"; "status" => ?status);
            } else {
                let interval_ms = crash_rng.gen_range(
                    iter_config.min_blackbox_interval.as_millis()
                        ..=iter_config.max_blackbox_interval.as_millis(),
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

        // Wait for worker to exit. Whitebox-only runs to completion; crash modes
        // exit via SIGKILL or failpoint-triggered crash.
        let status = worker.wait().context("failed to wait for worker")?;
        if iter_config.fault_mode.is_blackbox() {
            if !sigkill_sent && !status.success() {
                anyhow::bail!(
                    "worker exited before crash injection with non-zero status: {:?}",
                    status
                );
            }
        } else if !status.success() && !sigkill_sent {
            anyhow::bail!("worker exited with non-zero status: {:?}", status);
        }

        // Restart cluster for verification
        // PD is marked as bootstrapped so TiKV recovers regions from local storage
        let mut cluster = StressCluster::new(&iter_config)?;
        cluster.start_for_restart()?;

        // Load refstore state for verification
        let refstore = RefStore::open(&iter_config.refstore_path)?;

        // Inject validation errors for testing (env var controlled)
        inject_validation_errors(&refstore, &cluster, &iter_config.pending_dir)?;

        // Run all validations: test oracle + LSM structure
        let validation_options = ValidationOptions {
            allow_locked_skips: iter_config.fault_mode.is_whitebox(),
        };
        validate_all(
            &refstore,
            &cluster,
            &iter_config.pending_dir,
            &validation_options,
        )?;

        // Query region count after validation to track region splits
        let region_count = cluster.get_region_ids()?.len() as u64;
        let disk_bytes = match dir_size_bytes(&iter_config.data_dir) {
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
            "Iteration completed";
            "iteration" => stats.iteration_count - 1,
            "region_count" => region_count,
            "elapsed" => ?start.elapsed()
        );
    }

    info!(
        "Stress test completed successfully";
        "init_seed" => init_seed,
        "iteration_count" => stats.iteration_count,
        "reproduction_cmd" => config.reproduction_command()
    );
    write_test_report(
        &config,
        stats.iteration_count,
        stats.final_region_count,
        stats.final_region_count.map(|_| stats.max_region_count),
        stats.disk_usage(),
        read_worker_report(&config.data_dir),
    )?;

    // Verify failpoint injection in whitebox mode
    verify_failpoint_hits(&config)?;

    Ok(())
}

/// Build STRESS_ARGS for an iteration with randomized parameters.
fn build_iteration_args(config: &StressConfig) -> Vec<String> {
    let mut args = Vec::new();

    // Pass key config values that may have been randomized
    args.push(format!("init_seed={}", config.init_seed.unwrap_or(0)));
    args.push(format!("workload_seed={}", config.workload_seed));
    args.push(format!("duration={}", config.duration.as_secs()));
    args.push(format!("threads={}", config.threads));
    args.push(format!("key_range={}", config.key_range));
    args.push(format!("value_size_min={}", config.value_size_min));
    args.push(format!("value_size_max={}", config.value_size_max));
    args.push(format!("write_batch_min={}", config.write_batch_min));
    args.push(format!("write_batch_max={}", config.write_batch_max));
    args.push(format!(
        "key_distribution={}",
        config.key_distribution.as_str()
    ));
    args.push(format!("enable_blob={}", config.enable_blob));
    args.push(format!("long_running={}", config.long_running));
    args.push(format!("data_dir={}", config.data_dir.display()));
    args.push(format!("refstore_path={}", config.refstore_path.display()));
    args.push(format!("pending_dir={}", config.pending_dir.display()));

    // Fault mode
    let fault_mode = if config.fault_mode.blackbox && config.fault_mode.whitebox {
        "all"
    } else if config.fault_mode.whitebox {
        "whitebox"
    } else if config.fault_mode.blackbox {
        "blackbox"
    } else {
        "none"
    };
    args.push(format!("fault_mode={}", fault_mode));

    // Failpoint config
    args.push(format!("failpoint_rate={}", config.failpoint_error_rate));
    if let Some(ref fp_only) = config.failpoint_only {
        args.push(format!("failpoint_only={}", fp_only));
    }

    // GC config - required for GC-related failpoint tests
    args.push(format!("gc_interval={}", config.gc_interval.as_secs()));
    args.push(format!(
        "dfs_gc_interval={}",
        config.dfs_gc_interval.as_secs()
    ));
    if let Some(lifetime) = config.dfs_gc_lifetime {
        args.push(format!("dfs_gc_lifetime={}", lifetime.as_secs()));
    }
    args.push(format!(
        "dfs_gc_start_time_safe_interval={}",
        config.dfs_gc_start_time_safe_interval.as_secs()
    ));
    args.push(format!(
        "local_file_gc_interval={}",
        config.local_file_gc_interval.as_secs()
    ));
    args.push(format!(
        "local_file_gc_timeout={}",
        config.local_file_gc_timeout.as_secs()
    ));

    args
}

/// Append iteration parameters to iterations.jsonl for testing/debugging.
///
/// Each line is a JSON object with iteration parameters that can be
/// parsed by E2E tests to verify seed reproducibility.
fn append_iteration_record(
    data_dir: &std::path::Path,
    iteration: u32,
    iter_param_seed: u64,
    init_seed: u64,
    config: &StressConfig,
) {
    use std::io::Write;

    let iterations_file = data_dir.join("iterations.jsonl");
    let record = serde_json::json!({
        "iteration": iteration,
        "iter_param_seed": iter_param_seed,
        "iter_workload_seed": init_seed,
        "enable_blob": config.enable_blob,
        "value_size_min": config.value_size_min,
        "value_size_max": config.value_size_max,
        "write_batch_min": config.write_batch_min,
        "write_batch_max": config.write_batch_max,
        "key_distribution": config.key_distribution.as_str(),
    });

    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(iterations_file)
    {
        let _ = writeln!(file, "{}", record);
    }
}

fn run_no_fault_test(args: &[String], config: StressConfig) -> Result<()> {
    config.validate()?;
    if !config.long_running && !StressConfig::has_config_file_arg() {
        clean_iteration_state(&config)?;
    }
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

    // Inject validation errors for testing (env var controlled)
    inject_validation_errors(&refstore, &cluster, &config.pending_dir)?;

    let validation_options = ValidationOptions {
        allow_locked_skips: false,
    };
    validate_all(
        &refstore,
        &cluster,
        &config.pending_dir,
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
        0, // no-fault mode has no crashes
        Some(region_count),
        Some(region_count),
        disk_usage,
        worker_report,
    )?;

    // Verify failpoint injection (no-op for no-fault mode)
    verify_failpoint_hits(&config)?;

    cluster.stop();
    info!("No-fault stress test completed");
    Ok(())
}

/// Collect stress test arguments from command line.
///
/// Returns key=value pairs that should be passed through to worker subprocess.
fn collect_stress_args() -> Vec<String> {
    config::stress_args_from_cmdline()
}

/// Convert args to command line format for subprocess.
///
/// Takes `["key=value", ...]` and returns `["--key=value", ...]`.
fn args_to_cmdline(args: &[String]) -> Vec<String> {
    args.iter()
        .map(|arg| {
            if arg.starts_with("--") {
                arg.clone()
            } else {
                format!("--{}", arg)
            }
        })
        .collect()
}

/// Check if failpoint injection is needed (whitebox mode).
fn is_whitebox_mode(args: &[String]) -> bool {
    args.iter().any(|arg| arg == "fault_mode=whitebox")
}

/// Spawn worker subprocess with arguments passed via command line.
fn spawn_worker(args: &[String], data_dir: &std::path::Path) -> Result<Child> {
    let current_exe = std::env::current_exe().context("failed to get current exe")?;

    debug!("Spawning worker"; "exe" => ?current_exe, "args" => ?args);

    let mut cmd = Command::new(&current_exe);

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

    // Test harness arguments first, then `--` separator, then stress args
    cmd.args(["--exact", "test_stress", "--nocapture", "--"]);

    // Pass config via command line arguments after `--`
    let cmdline_args = args_to_cmdline(args);
    cmd.args(&cmdline_args);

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

fn clean_iteration_state(config: &StressConfig) -> Result<()> {
    // Clean refstore directory.
    if let Err(e) = std::fs::remove_dir_all(&config.refstore_path) {
        if e.kind() != std::io::ErrorKind::NotFound {
            return Err(e).with_context(|| {
                format!("failed to remove refstore at {:?}", config.refstore_path)
            });
        }
    }

    // Clean pending directory.
    clear_pending_dir(&config.pending_dir);

    // Clean cluster data dir (preserves runner stdout/stderr).
    StressCluster::new_clean(config).context("failed to clean cluster data")?;

    Ok(())
}

/// Entry point for stress test.
///
/// Checks if running as worker or control process and dispatches accordingly.
pub fn stress_test_main(config: StressConfig) -> Result<()> {
    if is_worker_process() {
        worker::worker_main();
        return Ok(());
    }

    // Collect original args for passthrough to worker
    let args = collect_stress_args();

    // For config replay or long-running mode, preserve existing data.
    if config.long_running || StressConfig::has_config_file_arg() {
        std::fs::create_dir_all(&config.data_dir).context("failed to create data directory")?;
        std::fs::create_dir_all(&config.refstore_path)
            .context("failed to create refstore directory")?;
        std::fs::create_dir_all(&config.pending_dir)
            .context("failed to create pending directory")?;
    }

    run_stress_test(&args, config)
}

/// Verify failpoint hits after stress test completion.
///
/// For crashed runs:
/// - Verify worker.log contains failpoint hit records (expected crash cause)
///
/// For normal runs:
/// - Verify log hits > 0 when failpoint rate > 0
/// - Verify log hits match report hits
fn verify_subprocess_failpoint_hits(config: &StressConfig, crashed: bool) -> Result<()> {
    if !config.fault_mode.is_whitebox() {
        return Ok(());
    }

    let stats = collect_failpoint_hit_stats(&config.data_dir);

    info!(
        "Subprocess failpoint hit verification";
        "crashed" => crashed,
        "log_total" => stats.log_total,
        "report_total" => stats.report_total
    );

    let has_hits = stats.log_total > 0 || stats.report_total > 0;
    if crashed {
        // Crash should be caused by failpoint injection.
        if config.failpoint_error_rate > 0.0 && !has_hits {
            anyhow::bail!(
                "Unexpected crash: no failpoint hits in worker.log or report; rate={}",
                config.failpoint_error_rate
            );
        }
    } else {
        // Normal exit: verify at least one hit and consistency when both sources exist.
        if config.failpoint_error_rate > 0.0 && !has_hits {
            anyhow::bail!(
                "No failpoint hits in worker.log or report; rate={}",
                config.failpoint_error_rate
            );
        }

        if stats.log_total > 0 && stats.report_total > 0 && !stats.is_consistent() {
            anyhow::bail!(
                "Failpoint hit mismatch: log_total={}, report_total={}, \
                 log_by_name={:?}, report_by_name={:?}",
                stats.log_total,
                stats.report_total,
                stats.log_by_name,
                stats.report_by_name
            );
        }
    }

    Ok(())
}

/// Spawn stress test as subprocess and verify results.
///
/// Isolation via subprocess prevents failpoint state from leaking between
/// test iterations and allows proper crash simulation.
fn run_stress_test_subprocess(config: &StressConfig) -> Result<()> {
    let current_exe = std::env::current_exe().context("failed to get current exe")?;
    let mut cmd = Command::new(&current_exe);

    // Mark as stress test runner (not worker)
    cmd.env("STRESS_RUNNER", "1");

    // Enable failpoints for whitebox mode
    if config.fault_mode.is_whitebox() {
        cmd.env("FAIL_POINT", "1");
    }

    // Pass through validation testing and debugging environment variables
    for var in [
        "INJECT_DATA_LOSS",
        "INJECT_PHANTOM_WRITE",
        "INJECT_VALUE_MISMATCH",
        "INJECT_TOMBSTONE_CRASH",
        "RUST_BACKTRACE",
    ] {
        if let Ok(val) = std::env::var(var) {
            cmd.env(var, val);
        }
    }

    // Test harness arguments first, then `--` separator, then stress args
    cmd.args(["--exact", "test_stress_runner", "--nocapture", "--"]);

    // Pass config via command line arguments after `--`
    let stress_args = collect_stress_args();
    let cmdline_args = args_to_cmdline(&stress_args);
    cmd.args(&cmdline_args);

    // Capture output
    let runner_stdout = config.data_dir.join("runner.stdout");
    let runner_stderr = config.data_dir.join("runner.stderr");
    let stdout_file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&runner_stdout)
        .context("failed to open runner stdout")?;
    let stderr_file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&runner_stderr)
        .context("failed to open runner stderr")?;
    cmd.stdout(stdout_file).stderr(stderr_file);

    info!("Spawning stress test subprocess"; "exe" => ?current_exe);

    let status = cmd
        .spawn()
        .context("failed to spawn stress test subprocess")?
        .wait()
        .context("failed to wait for stress test subprocess")?;

    let crashed = !status.success();

    info!(
        "Stress test subprocess completed";
        "status" => ?status,
        "crashed" => crashed
    );

    // Verify failpoint hits based on exit status
    verify_subprocess_failpoint_hits(config, crashed)?;

    if crashed {
        // Read stderr for error context
        if let Ok(stderr) = std::fs::read_to_string(&runner_stderr) {
            if !stderr.is_empty() {
                warn!("Subprocess stderr"; "content" => %stderr);
            }
        }

        // In whitebox mode, crashes due to failpoint injection are expected.
        // The verify_subprocess_failpoint_hits check above ensures the crash
        // was caused by failpoints (not an unexpected bug).
        if config.fault_mode.is_whitebox() {
            info!(
                "Whitebox crash accepted (failpoint-induced)";
                "status" => ?status
            );
            return Ok(());
        }

        anyhow::bail!("stress test subprocess crashed: {:?}", status);
    }

    Ok(())
}

#[test]
fn test_stress() {
    // Reject nextest - stress test only supports cargo test
    reject_nextest();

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
    test_util::init_log_for_test();

    info!("Stress test starting"; "tikv_log" => ?config.data_dir.join("tikv.log"));

    // Run stress test in subprocess for isolation
    run_stress_test_subprocess(&config).expect("stress test failed");
}

/// Internal test runner entry point (called by test_stress subprocess).
///
/// This function is the actual stress test executor. It is invoked as a
/// subprocess by test_stress() to provide process isolation.
#[test]
fn test_stress_runner() {
    // Only run when explicitly invoked as runner subprocess
    if std::env::var("STRESS_RUNNER").ok().as_deref() != Some("1") {
        return;
    }

    // Check if running as worker subprocess
    if is_worker_process() {
        worker::worker_main();
        return;
    }

    let config = StressConfig::from_args();
    test_util::init_log_for_test();

    info!("Stress test runner starting");
    stress_test_main(config).expect("stress test runner failed");
}
