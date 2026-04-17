// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Minimal stress test framework for kvengine crash recovery.
//!
//! Architecture:
//! - Control process (this binary): spawns worker subprocesses, SIGKILLs them,
//!   restarts cluster, validates via RefStore + extra key scan (unexpected key
//!   detection), writes report.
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
    validator::{canary_check, validate_all, ValidationResult},
};

const WORKER_ENV_VAR: &str = "STRESS_WORKER";

fn is_worker_process() -> bool {
    std::env::var(WORKER_ENV_VAR).is_ok()
}

// Must be called before spawning any threads.
// `set_var` is not thread-safe; concurrent env reads cause UB.
fn init_control_process_log(config: &StressConfig) -> Result<()> {
    if std::env::var("LOG_FILE").is_err() {
        fs::create_dir_all(&config.base_dir)?;
        let log_path = config.base_dir.join("tikv.log");
        std::env::set_var("LOG_FILE", log_path);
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
    nanos as u64
}

fn build_worker_args(config: &StressConfig) -> Vec<String> {
    let mut args = Vec::new();
    args.push(format!("--duration={}", config.duration.as_secs()));
    args.push(format!("--threads={}", config.threads));
    args.push(format!("--key_range={}", config.key_range));
    args.push(format!("--value_size={}", config.value_size));
    args.push(format!(
        "--ops_per_refstore_sync={}",
        config.ops_per_refstore_sync
    ));
    args.push(format!("--write_batch_min={}", config.write_batch_min));
    args.push(format!("--write_batch_max={}", config.write_batch_max));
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
    args.push(format!(
        "--dfs_gc_interval={}",
        config.dfs_gc_interval.as_secs()
    ));
    if let Some(lifetime) = config.dfs_gc_lifetime {
        args.push(format!("--dfs_gc_lifetime={}", lifetime.as_secs()));
    }
    args.push(format!(
        "--dfs_gc_start_time_safe_interval={}",
        config.dfs_gc_start_time_safe_interval.as_secs()
    ));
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

fn reproducing_command_from_args(config: &StressConfig) -> String {
    // Print what the user explicitly specified (plus the effective init_seed),
    // so it's easy to reproduce the run without having to copy defaults.
    let args = config::stress_args_from_cmdline();
    let mut parts = Vec::with_capacity(args.len() + 4);
    parts.push("./scripts/stress-test".to_string());
    parts.push(format!("--init_seed={}", config.init_seed.unwrap_or(0)));
    for a in args {
        if a.is_empty() {
            continue;
        }
        if a.starts_with("init_seed=") {
            continue;
        }
        if a == "nocapture" {
            continue;
        }
        parts.push(format!("--{}", a));
    }
    parts.join(" ")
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
        return Err(anyhow::anyhow!(
            "worker exited before crash; status={:?}",
            status
        ));
    }
    child.kill().context("failed to SIGKILL worker")?;
    let _ = child.wait().context("failed to wait worker")?;
    Ok(())
}

fn validate_once(config: &StressConfig, iteration: u64) -> Result<ValidationResult> {
    let refstore = RefStore::open(&config.refstore_dir())?;
    let mut cluster = StressCluster::new(config)?;
    cluster.start_for_restart()?;
    let result = validate_all(&refstore, &cluster, &config.pending_dir())?;
    // Reconcile RefStore with TiKV actual values for pending keys before
    // clearing pending markers. Without this, stale RefStore data from
    // partial WAL recovery would cause false mismatches in the next
    // iteration.
    reconcile_pending_keys(&refstore, &result.pending_resolved)?;
    // H5: Canary check — point-GET early keys after successful validation
    // to catch data loss that the merge-join scan might miss.
    if result.mismatches.is_empty() {
        canary_check(&refstore, &cluster, &config.pending_dir(), iteration)?;
    }
    cluster.stop();
    clear_pending_dir(&config.pending_dir());
    Ok(result)
}

/// Write TiKV actual values for pending keys into RefStore.
///
/// The validation scan already read these values — this just persists them
/// so RefStore matches TiKV before we clear the pending markers.
fn reconcile_pending_keys(
    refstore: &RefStore,
    resolved: &[(Vec<u8>, Option<Vec<u8>>)],
) -> Result<()> {
    if resolved.is_empty() {
        return Ok(());
    }
    let mut puts = Vec::new();
    let mut deletes = Vec::new();
    for (key, value) in resolved {
        match value {
            Some(v) => puts.push((key.clone(), v.clone())),
            None => deletes.push(key.clone()),
        }
    }
    if !puts.is_empty() {
        refstore.put_batch(&puts)?;
    }
    if !deletes.is_empty() {
        refstore.delete_batch(&deletes)?;
    }
    refstore.sync()?;
    info!("pending keys reconciled"; "put" => puts.len(), "delete" => deletes.len());
    Ok(())
}

fn format_mismatch(validation: &ValidationResult) -> String {
    use crate::workload::parse_user_key_num;

    let mut lines = Vec::new();
    lines.push(format!(
        "validation failed: {} mismatch(es), checked={}, skipped={}, extra_keys_checked={}",
        validation.mismatches.len(),
        validation.checked,
        validation.skipped,
        validation.extra_keys_checked
    ));
    for (i, m) in validation.mismatches.iter().enumerate() {
        let key_display = parse_user_key_num(&m.key)
            .map(|n| format!("key_num={}", n))
            .unwrap_or_else(|| format!("raw={}", log_wrappers::hex_encode_upper(&m.key)));
        let expected = match &m.expected {
            Some(v) => format!("Some({} bytes)", v.len()),
            None => "None".to_string(),
        };
        let actual = match &m.actual {
            Some(v) => format!("Some({} bytes)", v.len()),
            None => "None".to_string(),
        };
        lines.push(format!(
            "  mismatch[{}]: {} expected={} actual={}",
            i, key_display, expected, actual
        ));
    }
    lines.join("\n")
}

fn run_no_fault(config: &StressConfig) -> Result<RunReport> {
    info!("blackbox disabled; running worker to completion");
    let start = Instant::now();
    let mut worker = spawn_worker(config)?;
    let status = worker.wait().context("failed to wait worker")?;
    if !status.success() {
        return Err(anyhow::anyhow!("worker exited with status {:?}", status));
    }
    let validation = validate_once(config, 1)?;
    if !validation.mismatches.is_empty() {
        return Err(anyhow::anyhow!("{}", format_mismatch(&validation)));
    }
    Ok(RunReport {
        iterations: 1,
        elapsed: start.elapsed(),
        last_validation: Some(validation),
    })
}

/// Remove stale LOCK files so the next process can acquire fresh locks.
///
/// After validate_once, the control process's cluster.stop() may not fully
/// release rfengine's flock because RfEngine uses Arc<RfEngineCore> — if any
/// cloned Arc outlives stop(), the inner LockFile isn't dropped and the flock
/// stays held. Deleting the LOCK file forces the next open to create a new
/// inode, bypassing the stale flock on the old inode.
fn remove_stale_lock_files(config: &StressConfig) {
    let cluster_dir = config.cluster_dir();
    for name in &["LOCK", "raft/LOCK"] {
        let _ = fs::remove_file(cluster_dir.join(name));
    }
    // Clean up panic_region files to prevent cross-iteration accumulation.
    // These files are created by the panic hook when the control process
    // panics (e.g. validation failure). The hook reads a stale
    // current_region thread-local, so the file does not indicate a real
    // region panic. If left across iterations the count can exceed 1 and
    // trigger the region blacklist.
    if let Ok(entries) = fs::read_dir(&cluster_dir) {
        for entry in entries.flatten() {
            if entry
                .file_name()
                .to_string_lossy()
                .starts_with("panic_region_")
            {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
}

fn run_blackbox(config: &StressConfig) -> Result<RunReport> {
    let mut rng = StdRng::seed_from_u64(config.init_seed.unwrap_or(0));
    let start = Instant::now();
    let stop_at = start + config.duration;

    let mut iterations = 0u64;
    let mut last_validation = None;

    while Instant::now() < stop_at {
        iterations += 1;
        info!("starting iteration"; "iteration" => iterations);

        remove_stale_lock_files(config);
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

        let validation = validate_once(config, iterations)?;
        if !validation.mismatches.is_empty() {
            return Err(anyhow::anyhow!(
                "iteration {}: {}",
                iterations,
                format_mismatch(&validation)
            ));
        }
        info!(
            "iteration validated";
            "iteration" => iterations,
            "checked" => validation.checked,
            "skipped" => validation.skipped,
            "extra_keys_checked" => validation.extra_keys_checked
        );

        last_validation = Some(validation);
    }

    Ok(RunReport {
        iterations,
        elapsed: start.elapsed(),
        last_validation,
    })
}

struct RunReport {
    iterations: u64,
    elapsed: Duration,
    last_validation: Option<ValidationResult>,
}

fn read_worker_report(config: &StressConfig) -> Option<String> {
    let path = config.base_dir.join("worker_report.txt");
    match fs::read_to_string(&path) {
        Ok(contents) => {
            let _ = fs::remove_file(&path);
            Some(contents)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => {
            warn!("Failed to read worker report"; "path" => ?path, "error" => ?err);
            None
        }
    }
}

fn write_report(config: &StressConfig, report: &RunReport) -> Result<()> {
    let path = config.report_path();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut content = String::new();
    content.push_str("stress_test_report:\n");
    content.push_str(&format!("  init_seed: {}\n", config.init_seed.unwrap_or(0)));
    content.push_str(&format!(
        "  total_run_time_secs: {}\n",
        report.elapsed.as_secs()
    ));
    content.push_str(&format!("  duration: {}\n", config.duration.as_secs()));
    content.push_str(&format!("  threads: {}\n", config.threads));
    content.push_str(&format!("  key_range: {}\n", config.key_range));
    content.push_str(&format!("  value_size: {}\n", config.value_size));
    let crashes = if config.blackbox_enabled() {
        report.iterations.saturating_sub(1)
    } else {
        0
    };
    content.push_str(&format!(
        "  iterations: {} ({} crashes)\n",
        report.iterations, crashes
    ));
    if let Some(ref validation) = report.last_validation {
        content.push_str("  last_validation:\n");
        content.push_str(&format!("    keys_checked: {}\n", validation.checked));
        content.push_str(&format!(
            "    extra_keys_checked: {}\n",
            validation.extra_keys_checked
        ));
        content.push_str(&format!(
            "    pending_keys_skipped: {}\n",
            validation.skipped
        ));
        content.push_str(&format!(
            "    mismatches: {}\n",
            validation.mismatches.len()
        ));
    }
    if let Some(worker_report) = read_worker_report(config) {
        content.push_str("  worker_report:\n");
        for line in worker_report.lines() {
            content.push_str(&format!("    {}\n", line));
        }
    } else {
        content.push_str("  worker_report: unavailable\n");
    }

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
    config.auto_adjust_blackbox();
    config
        .validate()
        .expect("invalid stress test configuration");

    if !seed_from_args {
        clean_all_state(&config).expect("failed to clean test state");
    }
    init_control_process_log(&config).expect("failed to init control log");

    info!("stress test starting"; "seed" => ?config.init_seed);
    info!("reproducing command"; "cmd" => reproducing_command_from_args(&config));
    let report = if config.blackbox_enabled() {
        run_blackbox(&config)
    } else {
        run_no_fault(&config)
    }
    .expect("stress test failed");
    write_report(&config, &report).expect("failed to write report");
}
