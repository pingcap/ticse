// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Worker subprocess entry point for stress testing.
//!
//! This module is run as a subprocess by the control process. It starts the
//! cluster, RefStore, and runs workload operations until killed by SIGKILL.

use anyhow::Result;

use crate::{
    cluster::StressCluster,
    config::StressConfig,
    pending::PendingTracker,
    refstore::RefStore,
    workload::{Operation, WorkloadGenerator},
};

/// Run the worker subprocess.
///
/// This function:
/// 1. Reads config from environment variables
/// 2. Starts the cluster (detects if restart needed)
/// 3. Opens/reopens RefStore
/// 4. Runs workload operations on the main thread
/// 5. Runs until killed by SIGKILL
pub fn run_worker() -> Result<()> {
    let config = StressConfig::from_env();

    // Check if we have existing data (restart scenario)
    let has_existing_data = config.data_dir.join("db").exists();

    // Start cluster - use appropriate mode based on existing data
    let mut cluster = StressCluster::new(&config)?;
    if has_existing_data {
        // Restart mode: PD marked as bootstrapped, TiKV recovers regions
        cluster.start_for_restart()?;
    } else {
        // Fresh start: normal bootstrap
        cluster.start()?;
    }

    // Open RefStore (reopen if exists from previous crash)
    let refstore = RefStore::new_or_reopen(&config.refstore_path)?;

    info!(
        "Worker started";
        "threads" => config.threads,
        "key_range" => config.key_range,
        "value_size" => config.value_size
    );

    info!("Worker: starting workload loop");

    // Single-threaded workload loop for MVP
    // Multiple threads cause issues because ServerCluster is not Send
    run_workload_loop(&cluster, &refstore, &config);

    info!("Worker: workload loop ended");

    Ok(())
}

/// Run workload operations in a loop until process is killed.
fn run_workload_loop(cluster: &StressCluster, refstore: &RefStore, config: &StressConfig) {
    let mut ops_count: u64 = 0;
    let mut errors: u64 = 0;

    // Run operations for all configured threads (round-robin)
    let mut generators: Vec<_> = (0..config.threads)
        .map(|tid| {
            (
                WorkloadGenerator::new(tid, config),
                PendingTracker::new(&config.pending_dir, tid),
            )
        })
        .collect();

    info!("Worker: generators created, starting ops");

    let mut current_thread = 0;

    loop {
        let (ref mut generator, ref pending) = generators[current_thread];
        let op = generator.next_op();

        // Debug first few ops
        if ops_count < 3 {
            debug!("Worker: executing op"; "op_count" => ops_count, "op" => ?op);
        }

        match execute_op(cluster, refstore, pending, op) {
            Ok(_) => ops_count += 1,
            Err(e) => {
                errors += 1;
                warn!("Workload error"; "error" => ?e);
            }
        }

        current_thread = (current_thread + 1) % generators.len();

        // Print progress occasionally
        if ops_count % 1000 == 0 && ops_count > 0 {
            info!("Progress"; "ops" => ops_count, "errors" => errors);
        }
    }
}

/// Execute an operation with crash consistency tracking.
fn execute_op(
    cluster: &StressCluster,
    refstore: &RefStore,
    pending: &PendingTracker,
    op: Operation,
) -> Result<()> {
    match op {
        Operation::Put { key, value } => {
            pending.set(&key);
            if cluster.put(&key, &value).is_ok() {
                let _ = refstore.put(&key, &value);
            }
            pending.clear();
        }
        Operation::Delete { key } => {
            pending.set(&key);
            if cluster.delete(&key).is_ok() {
                let _ = refstore.delete(&key);
            }
            pending.clear();
        }
        Operation::Get { key } => {
            let cluster_val = cluster.get(&key).ok().flatten();
            let refstore_val = refstore.get(&key).ok().flatten();
            assert_eq!(
                cluster_val,
                refstore_val,
                "runtime mismatch: key={:?}",
                String::from_utf8_lossy(&key)
            );
        }
    }
    Ok(())
}

/// Entry point for worker subprocess.
///
/// Called when the binary is run with STRESS_WORKER=1 environment variable.
pub fn worker_main() {
    // Initialize logger for worker subprocess
    test_util::init_log_for_test();

    if let Err(e) = run_worker() {
        error!("Worker failed"; "error" => ?e);
        std::process::exit(1);
    }
}
