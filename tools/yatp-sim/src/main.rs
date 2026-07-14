// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

mod config;
mod matrix;
mod metrics;
mod pool;
mod report;
mod workload;

use std::{path::PathBuf, thread};

use anyhow::Result;
use clap::Parser;

use crate::{
    config::SimulatorConfig,
    metrics::{KeyspaceMetricStore, ReportData},
    pool::SimulatorReadPool,
};

#[derive(Debug, Parser)]
#[clap(name = "yatp-sim")]
#[clap(about = "Generate controlled workloads on a real YATP read pool")]
struct Args {
    /// Path to the workload TOML file. Relative paths fall back to the
    /// yatp-sim crate root when they do not exist in the working directory.
    #[clap(long, value_name = "PATH")]
    config: PathBuf,
    /// Run every built-in scenario in both fair-global and legacy-global mode.
    #[clap(long)]
    paired_matrix: bool,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let config = SimulatorConfig::load(&args.config)?;
    if args.paired_matrix {
        let mut reports = Vec::new();
        for config in matrix::paired_configs(&config)? {
            reports.push(run_once(config)?);
        }
        matrix::write_paired_report(&reports)?;
        return Ok(());
    }
    run_once(config).map(|_| ())
}

fn run_once(config: SimulatorConfig) -> Result<ReportData> {
    let metric_store = KeyspaceMetricStore::new()?;
    let read_pool = SimulatorReadPool::new(
        &config.read_pool,
        config.keyspace_count(),
        metric_store.keyspace_metrics(),
    )?;
    let handle = read_pool.handle();
    let legacy_read_limiter = read_pool.legacy_read_limiter();

    println!(
        "starting workload: duration={:?}, workers={}, fairness={}, cpu_admission={:?}",
        config.duration.0,
        config.read_pool.workers,
        config.read_pool.keyspace_fairness.enabled,
        config.read_pool.cpu_admission_mode,
    );
    let result = workload::run(&config, &handle, legacy_read_limiter, metric_store);
    // workload::run finalizes all report snapshots before returning. Keep the
    // pool alive during cooldown without extending any reported interval.
    if result.is_ok() && !config.cooldown_duration.0.is_zero() {
        println!(
            "workload metrics finished; waiting {:?} before shutdown",
            config.cooldown_duration.0
        );
        thread::sleep(config.cooldown_duration.0);
    }
    drop(handle);
    read_pool.shutdown();
    let report_data = result?;
    report::write_reports(&report_data)?;
    metrics::print_run_summary(&report_data);
    println!("workload finished");
    Ok(report_data)
}
