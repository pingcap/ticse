// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Stress test framework for kvengine crash recovery testing.
//!
//! This test framework exercises the kvengine with random workloads and
//! real SIGKILL crash injection to verify data durability and crash recovery.
//!
//! Architecture:
//! - Control process: spawns worker, sends SIGKILL, verifies data
//! - Worker subprocess: runs cluster + workload until killed

#[macro_use]
extern crate slog_global;

mod cluster;
mod config;
mod pending;
mod refstore;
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
use validator::verify_data;

const WORKER_ENV_VAR: &str = "STRESS_WORKER";

/// Run the stress test main loop (control process).
///
/// Spawns worker subprocess, waits random interval, sends SIGKILL,
/// then verifies data consistency. Repeats until duration expires.
pub fn run_stress_test(config: StressConfig) -> Result<()> {
    let start = Instant::now();
    let mut crash_count = 0;
    let mut rng = rand::thread_rng();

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

        info!("Worker spawned"; "pid" => worker_pid);

        // Random sleep before crash
        let interval_ms = rng.gen_range(
            config.min_crash_interval.as_millis()..=config.max_crash_interval.as_millis(),
        ) as u64;
        std::thread::sleep(Duration::from_millis(interval_ms));

        // Send SIGKILL to worker using libc
        let result = unsafe { libc::kill(worker_pid as i32, libc::SIGKILL) };
        if result != 0 {
            anyhow::bail!("failed to send SIGKILL");
        }

        // Wait for worker to exit
        let mut worker = worker;
        let _ = worker.wait();

        info!("Worker killed"; "interval_ms" => interval_ms);

        // Restart cluster for verification
        // PD is marked as bootstrapped so TiKV recovers regions from local storage
        let mut cluster = StressCluster::new(&config)?;
        cluster.start_for_restart()?;

        // Load refstore state for verification
        let refstore = RefStore::reopen(&config.refstore_path)?;

        // Verify data consistency: refstore vs cluster
        let result = verify_data(&refstore, &cluster, &config.pending_dir)?;

        crash_count += 1;
        info!(
            "Crash verification completed";
            "crash_count" => crash_count,
            "checked" => result.checked,
            "skipped" => result.skipped,
            "mismatches" => result.mismatches.len(),
            "elapsed" => ?start.elapsed()
        );
    }

    info!(
        "Stress test completed successfully";
        "crash_count" => crash_count
    );
    Ok(())
}

/// Spawn worker subprocess with config passed via environment variables.
fn spawn_worker(config: &StressConfig) -> Result<Child> {
    let current_exe = std::env::current_exe().context("failed to get current exe")?;

    debug!("Spawning worker"; "exe" => ?current_exe);

    let child = Command::new(&current_exe)
        .env(WORKER_ENV_VAR, "1")
        .env("STRESS_DURATION", config.duration.as_secs().to_string())
        .env("STRESS_THREADS", config.threads.to_string())
        .env("STRESS_KEY_RANGE", config.key_range.to_string())
        .env("STRESS_VALUE_SIZE", config.value_size.to_string())
        .env("STRESS_MIN_CRASH_INTERVAL", config.min_crash_interval.as_secs().to_string())
        .env("STRESS_MAX_CRASH_INTERVAL", config.max_crash_interval.as_secs().to_string())
        .env("STRESS_DATA_DIR", config.data_dir.to_string_lossy().to_string())
        .env("STRESS_REFSTORE_PATH", config.refstore_path.to_string_lossy().to_string())
        .env("STRESS_PENDING_DIR", config.pending_dir.to_string_lossy().to_string())
        // For nextest: run exact test name
        .arg("--exact")
        .arg("test_stress")
        .arg("--nocapture")
        // Inherit stdout/stderr for debugging
        .stdout(std::process::Stdio::inherit())
        .stderr(std::process::Stdio::inherit())
        .spawn()
        .context("failed to spawn worker subprocess")?;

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
pub fn stress_test_main(config: StressConfig) -> Result<()> {
    if is_worker_process() {
        worker::worker_main();
        Ok(())
    } else {
        // Clean up from any previous runs
        let _ = std::fs::remove_dir_all(&config.refstore_path);
        clear_pending_dir(&config.pending_dir);

        // Initialize clean cluster data dir
        let _ = StressCluster::new_clean(&config);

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
