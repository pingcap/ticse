// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Minimal stress test framework for kvengine crash recovery.
//!
//! Architecture:
//! - Control process (this binary): spawns worker subprocesses, SIGKILLs them,
//!   restarts cluster, validates via RefStore + phantom scan, writes report.
//! - Worker subprocess: embeds TiKV, runs Put/Delete workload, updates
//!   RefStore.

#[macro_use]
extern crate slog_global;

mod cluster;
mod config;
mod oracle;
mod validator;
mod worker;
mod workload;

use std::{
    fs,
    process::{Child, Command},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use rand::{rngs::StdRng, Rng, SeedableRng};

use crate::{
    cluster::StressCluster,
    config::StressConfig,
    oracle::{clear_pending_dir, RefStore},
    validator::{validate_all, ValidationResult},
};

const WORKER_ENV_VAR: &str = "STRESS_WORKER";

fn is_worker_process() -> bool {
    std::env::var(WORKER_ENV_VAR).is_ok()
}

fn init_control_log(config: &StressConfig) -> Result<()> {
    if std::env::var("LOG_FILE").is_err() {
        fs::create_dir_all(config.logs_dir())?;
        let log_path = config.logs_dir().join("control_process.log");
        std::env::set_var("LOG_FILE", &log_path);
        std::env::set_var("LOG_APPEND", "1");
    }
    test_util::init_log_for_test();
    Ok(())
}

fn clean_all_state(config: &StressConfig) -> Result<()> {
    let _ = fs::remove_dir_all(&config.base_dir);
    Ok(())
}

fn generate_seed() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_secs(0))
        .as_nanos();
    (nanos & u64::MAX as u128) as u64
}

fn build_worker_args(config: &StressConfig) -> Vec<String> {
    let mut args = Vec::new();
    args.push(format!("--duration={}", config.duration.as_secs()));
    args.push(format!("--threads={}", config.threads));
    args.push(format!("--key_range={}", config.key_range));
    args.push(format!("--value_size={}", config.value_size));
    args.push(format!(
        "--min_blackbox_interval={}",
        config.min_blackbox_interval.as_secs()
    ));
    args.push(format!(
        "--max_blackbox_interval={}",
        config.max_blackbox_interval.as_secs()
    ));
    args.push(format!("--base_dir={}", config.base_dir.display()));
    if let Some(seed) = config.init_seed {
        args.push(format!("--init_seed={}", seed));
    }
    if config.workload_seed != 0 {
        args.push(format!("--workload_seed={}", config.workload_seed));
    }
    args.push(format!("--enable_blob={}", config.enable_blob));
    args.push(format!(
        "--local_file_gc_interval={}",
        config.local_file_gc_interval.as_secs()
    ));
    args.push(format!(
        "--local_file_gc_timeout={}",
        config.local_file_gc_timeout.as_secs()
    ));
    args
}

fn spawn_worker(config: &StressConfig) -> Result<Child> {
    let exe = std::env::current_exe().context("failed to get current exe")?;
    let mut cmd = Command::new(exe);
    cmd.env(WORKER_ENV_VAR, "1");
    for arg in build_worker_args(config) {
        cmd.arg(arg);
    }
    cmd.spawn().context("failed to spawn worker")
}

fn kill_worker(child: &mut Child) -> Result<()> {
    if let Some(status) = child.try_wait().context("failed to poll worker")? {
        warn!("worker exited before crash"; "status" => ?status);
        return Ok(());
    }
    child.kill().context("failed to SIGKILL worker")?;
    let status = child.wait().context("failed to wait worker")?;
    if !status.success() {
        warn!("worker exited with non-zero status"; "status" => ?status);
    }
    Ok(())
}

fn validate_once(config: &StressConfig) -> Result<ValidationResult> {
    let refstore = RefStore::open(&config.refstore_dir())?;
    let mut cluster = StressCluster::new(config)?;
    cluster.start_for_restart()?;
    let result = validate_all(&refstore, &cluster, &config.pending_dir())?;
    cluster.stop();
    clear_pending_dir(&config.pending_dir());
    Ok(result)
}

fn run_stress_test(config: &StressConfig) -> Result<RunReport> {
    let mut rng = StdRng::seed_from_u64(config.init_seed.unwrap_or(0));
    let start = Instant::now();
    let stop_at = start + config.duration;

    let mut iterations = 0u64;
    let mut last_validation = None;
    let mut last_crash_after = None;

    while Instant::now() < stop_at {
        iterations += 1;
        info!("starting iteration"; "iteration" => iterations);

        let mut worker = spawn_worker(config)?;

        let remaining = stop_at.saturating_duration_since(Instant::now());
        let min_interval = config.min_blackbox_interval.min(remaining);
        let max_interval = config.max_blackbox_interval.min(remaining);
        let crash_after = if max_interval <= min_interval {
            max_interval
        } else {
            let secs = rng.gen_range(min_interval.as_secs()..=max_interval.as_secs());
            Duration::from_secs(secs)
        };

        std::thread::sleep(crash_after);
        kill_worker(&mut worker)?;

        let validation = validate_once(config)?;
        if !validation.mismatches.is_empty() {
            return Err(anyhow::anyhow!("validation failed with mismatches"));
        }
        info!(
            "iteration validated";
            "iteration" => iterations,
            "checked" => validation.checked,
            "skipped" => validation.skipped,
            "phantom_checked" => validation.phantom_checked
        );

        last_validation = Some(validation);
        last_crash_after = Some(crash_after);
    }

    Ok(RunReport {
        iterations,
        elapsed: start.elapsed(),
        last_validation,
        last_crash_after,
    })
}

struct RunReport {
    iterations: u64,
    elapsed: Duration,
    last_validation: Option<ValidationResult>,
    last_crash_after: Option<Duration>,
}

fn write_report(config: &StressConfig, report: &RunReport) -> Result<()> {
    fs::create_dir_all(config.report_dir())?;
    let path = config.report_dir().join("test_report.txt");

    let mut content = String::new();
    content.push_str("stress_test_report:\n");
    content.push_str(&format!("  init_seed: {:?}\n", config.init_seed));
    content.push_str(&format!("  duration_secs: {}\n", config.duration.as_secs()));
    content.push_str(&format!("  threads: {}\n", config.threads));
    content.push_str(&format!("  key_range: {}\n", config.key_range));
    content.push_str(&format!("  value_size: {}\n", config.value_size));
    content.push_str(&format!("  iterations: {}\n", report.iterations));
    content.push_str(&format!("  elapsed_secs: {}\n", report.elapsed.as_secs()));
    if let Some(crash_after) = report.last_crash_after {
        content.push_str(&format!(
            "  last_crash_after_secs: {}\n",
            crash_after.as_secs()
        ));
    }
    if let Some(ref validation) = report.last_validation {
        content.push_str("  validation:\n");
        content.push_str(&format!("    checked: {}\n", validation.checked));
        content.push_str(&format!("    skipped: {}\n", validation.skipped));
        content.push_str(&format!(
            "    phantom_checked: {}\n",
            validation.phantom_checked
        ));
        content.push_str(&format!(
            "    mismatches: {}\n",
            validation.mismatches.len()
        ));
    }
    content.push_str(&format!(
        "  reproduction: {}\n",
        config.reproduction_command()
    ));

    fs::write(&path, content)?;
    Ok(())
}

fn main() {
    if is_worker_process() {
        worker::worker_process_main();
        return;
    }

    let mut config = StressConfig::from_args();
    let seed_from_args = config.init_seed.is_some();
    if config.init_seed.is_none() {
        config.init_seed = Some(generate_seed());
    }
    if config.workload_seed == 0 {
        config.workload_seed = config.init_seed.unwrap_or(0);
    }
    config
        .validate()
        .expect("invalid stress test configuration");

    if !seed_from_args {
        clean_all_state(&config).expect("failed to clean test state");
    }
    init_control_log(&config).expect("failed to init control log");

    info!("stress test starting"; "seed" => ?config.init_seed);
    let report = run_stress_test(&config).expect("stress test failed");
    write_report(&config, &report).expect("failed to write report");
}
