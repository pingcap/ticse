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
    let mut state = WorkloadState::new(config.ops_per_refstore_sync);
    let mut generators = create_generators(config);

    info!("Worker: generators created, starting ops");

    loop {
        let (ref mut generator, ref pending) = generators[state.current_thread];
        let op = generator.next_op();

        state.count_operation(&op);

        if state.ops_count < 3 {
            debug!("Worker: executing op"; "op_count" => state.ops_count, "op" => ?op);
        }

        match execute_op(cluster, refstore, pending, op) {
            Ok(_) => state.record_success(),
            Err(e) => state.record_error(e),
        }

        if state.should_sync() {
            perform_batch_sync(refstore, &generators, state.batch_ops_count);
            state.reset_batch();
        }

        state.current_thread = (state.current_thread + 1) % generators.len();

        if state.should_report() {
            state.report_progress();
        }
    }
}

/// Workload execution state tracking.
struct WorkloadState {
    ops_count: u64,
    errors: u64,
    put_count: u64,
    delete_count: u64,
    get_count: u64,
    batch_ops_count: u64,
    ops_per_refstore_sync: u64,
    current_thread: usize,
    start_time: std::time::Instant,
    last_report_time: std::time::Instant,
    last_report_ops: u64,
}

impl WorkloadState {
    fn new(ops_per_refstore_sync: u64) -> Self {
        let now = std::time::Instant::now();
        Self {
            ops_count: 0,
            errors: 0,
            put_count: 0,
            delete_count: 0,
            get_count: 0,
            batch_ops_count: 0,
            ops_per_refstore_sync,
            current_thread: 0,
            start_time: now,
            last_report_time: now,
            last_report_ops: 0,
        }
    }

    fn count_operation(&mut self, op: &Operation) {
        match op {
            Operation::Put { .. } => self.put_count += 1,
            Operation::Delete { .. } => self.delete_count += 1,
            Operation::Get { .. } => self.get_count += 1,
        }
    }

    fn record_success(&mut self) {
        self.ops_count += 1;
        self.batch_ops_count += 1;
    }

    fn record_error(&mut self, e: anyhow::Error) {
        self.errors += 1;
        warn!("Workload error"; "error" => ?e);
    }

    fn should_sync(&self) -> bool {
        self.batch_ops_count >= self.ops_per_refstore_sync
    }

    fn reset_batch(&mut self) {
        self.batch_ops_count = 0;
    }

    fn should_report(&mut self) -> bool {
        let now = std::time::Instant::now();
        let interval_ops = self.ops_count - self.last_report_ops;
        interval_ops >= 5000 || now.duration_since(self.last_report_time).as_secs() >= 60
    }

    fn report_progress(&mut self) {
        let now = std::time::Instant::now();
        let interval_ops = self.ops_count - self.last_report_ops;
        let elapsed = now.duration_since(self.start_time).as_secs_f64();
        let interval_secs = now.duration_since(self.last_report_time).as_secs_f64();
        let current_ops = interval_ops as f64 / interval_secs;
        let avg_ops = self.ops_count as f64 / elapsed;

        info!(
            "Progress";
            "total_ops" => self.ops_count,
            "put" => self.put_count,
            "delete" => self.delete_count,
            "get" => self.get_count,
            "errors" => self.errors,
            "current_ops" => format!("{:.1}", current_ops),
            "avg_ops" => format!("{:.1}", avg_ops),
            "elapsed_s" => format!("{:.1}", elapsed)
        );

        self.last_report_time = now;
        self.last_report_ops = self.ops_count;
    }
}

fn create_generators(config: &StressConfig) -> Vec<(WorkloadGenerator, PendingTracker)> {
    (0..config.threads)
        .map(|tid| {
            (
                WorkloadGenerator::new(tid, config),
                PendingTracker::new(&config.pending_dir, tid),
            )
        })
        .collect()
}

fn perform_batch_sync(
    refstore: &RefStore,
    generators: &[(WorkloadGenerator, PendingTracker)],
    batch_ops: u64,
) {
    if let Err(e) = refstore.sync() {
        warn!("Failed to sync refstore"; "error" => ?e);
        return;
    }

    for (_, pending) in generators {
        pending.clear();
    }

    debug!("Periodic sync completed"; "batch_ops" => batch_ops);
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
            // Mark key as pending before write
            pending.set(&key);

            debug!("PUT START"; "key" => ?String::from_utf8_lossy(&key), "value_len" => value.len());
            if cluster.put(&key, &value).is_ok() {
                let _ = refstore.put(&key, &value);
                debug!("PUT SUCCESS"; "key" => ?String::from_utf8_lossy(&key));
            } else {
                warn!("PUT FAILED"; "key" => ?String::from_utf8_lossy(&key));
            }
            // Pending cleared in batch after refstore sync
        }
        Operation::Delete { key } => {
            // Mark key as pending before delete
            pending.set(&key);

            debug!("DELETE START"; "key" => ?String::from_utf8_lossy(&key));
            if cluster.delete(&key).is_ok() {
                let _ = refstore.delete(&key);
                debug!("DELETE SUCCESS"; "key" => ?String::from_utf8_lossy(&key));
            } else {
                warn!("DELETE FAILED"; "key" => ?String::from_utf8_lossy(&key));
            }
            // Pending cleared in batch after refstore sync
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
