// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Worker subprocess entry point for stress testing.
//!
//! This module is run as a subprocess by the control process. It starts the
//! cluster, RefStore, and runs workload operations until killed by SIGKILL.

use anyhow::{bail, Result};
use bytes::Bytes;
use kvproto::kvrpcpb::Op;
use test_cloud_server::{client::ClusterClient, util::Mutation};

use crate::{
    cluster::StressCluster,
    config::StressConfig,
    error_injection,
    pending::PendingTracker,
    refstore::RefStore,
    workload::{make_user_key, parse_user_key_num, Operation, WorkloadGenerator},
};

// =============================================================================
// Types
// =============================================================================

/// Per-thread workload context.
///
/// Groups the generator and pending tracker for a single thread.
struct ThreadContext {
    generator: WorkloadGenerator,
    pending: PendingTracker,
}

impl ThreadContext {
    fn new(thread_id: u32, config: &StressConfig, seed: u64) -> Self {
        Self {
            generator: WorkloadGenerator::new(thread_id, config, seed),
            pending: PendingTracker::new(&config.pending_dir, thread_id),
        }
    }
}

/// Tracks operation counts for progress reporting.
#[derive(Default)]
struct OpCounters {
    put: u64,
    delete: u64,
    get: u64,
    delete_range: u64,
    scan: u64,
    ingest: u64,
    flush: u64,
    compaction: u64,
    split: u64,
    merge: u64,
    batch_get: u64,
    batch_split: u64,
}

impl OpCounters {
    /// Record an operation and return its name if this is the first occurrence.
    fn record(&mut self, op: &Operation) -> Option<&'static str> {
        match op {
            Operation::Put { .. } => Self::bump(&mut self.put, "Put"),
            Operation::Delete { .. } => Self::bump(&mut self.delete, "Delete"),
            Operation::Get { .. } => Self::bump(&mut self.get, "Get"),
            Operation::DeleteRange { .. } => Self::bump(&mut self.delete_range, "DeleteRange"),
            Operation::Scan { .. } => Self::bump(&mut self.scan, "Scan"),
            Operation::Ingest { .. } => Self::bump(&mut self.ingest, "Ingest"),
            Operation::Flush => Self::bump(&mut self.flush, "Flush"),
            Operation::Compaction => Self::bump(&mut self.compaction, "Compaction"),
            Operation::Split { .. } => Self::bump(&mut self.split, "Split"),
            Operation::BatchSplit { .. } => Self::bump(&mut self.batch_split, "BatchSplit"),
            Operation::Merge { .. } => Self::bump(&mut self.merge, "Merge"),
            Operation::BatchGet { .. } => Self::bump(&mut self.batch_get, "BatchGet"),
        }
    }

    fn bump(counter: &mut u64, name: &'static str) -> Option<&'static str> {
        let first = *counter == 0;
        *counter += 1;
        first.then_some(name)
    }

    fn total_keys(&self, batch_size: u64) -> u64 {
        self.put * batch_size + self.delete * batch_size
    }

    /// Log progress report.
    fn log_progress(&self, total_ops: u64, errors: u64, elapsed: f64, batch_size: u64) {
        let total_keys = self.total_keys(batch_size);
        let keys_per_sec = total_keys as f64 / elapsed;

        info!(
            "Progress";
            "total_ops" => total_ops,
            "put_ops" => self.put,
            "delete_ops" => self.delete,
            "get_ops" => self.get,
            "delete_range_ops" => self.delete_range,
            "scan_ops" => self.scan,
            "ingest_ops" => self.ingest,
            "flush_ops" => self.flush,
            "compaction_ops" => self.compaction,
            "split_ops" => self.split,
            "batch_split_ops" => self.batch_split,
            "merge_ops" => self.merge,
            "batch_get_ops" => self.batch_get,
            "errors" => errors,
            "keys_per_sec" => format!("{:.0}", keys_per_sec),
            "elapsed_s" => format!("{:.1}", elapsed)
        );
    }
}

/// Runtime statistics for the workload loop.
struct WorkloadStats {
    ops_count: u64,
    errors: u64,
    ops_since_sync: u64,
    counters: OpCounters,
    start_time: std::time::Instant,
}

impl WorkloadStats {
    fn new() -> Self {
        Self {
            ops_count: 0,
            errors: 0,
            ops_since_sync: 0,
            counters: OpCounters::default(),
            start_time: std::time::Instant::now(),
        }
    }

    fn record_success(&mut self, is_write_op: bool) {
        self.ops_count += 1;
        if is_write_op {
            self.ops_since_sync += 1;
        }
    }

    fn record_error(&mut self) {
        self.errors += 1;
    }

    fn reset_sync_counter(&mut self) {
        self.ops_since_sync = 0;
    }

    fn should_sync(&self, threshold: u64) -> bool {
        self.ops_since_sync >= threshold
    }

    fn should_log_progress(&self) -> bool {
        self.ops_count % 100 == 0
    }

    fn log_progress(&self, batch_size: u64) {
        let elapsed = self.start_time.elapsed().as_secs_f64();
        self.counters
            .log_progress(self.ops_count, self.errors, elapsed, batch_size);
    }
}

fn op_updates_refstore(op: &Operation) -> bool {
    matches!(
        op,
        Operation::Put { .. }
            | Operation::Delete { .. }
            | Operation::DeleteRange { .. }
            | Operation::Ingest { .. }
    )
}

fn scan_end_key(start_key: &[u8], limit: usize) -> Vec<u8> {
    parse_user_key_num(start_key)
        .map(|start_num| make_user_key(start_num.saturating_add(limit as u64)))
        .unwrap_or_else(|| vec![0xFFu8; 32])
}

/// Run the worker subprocess.
pub fn run_worker() -> Result<()> {
    let config = StressConfig::from_args();

    let has_existing_data = config.data_dir.join("db").exists();

    let mut cluster = StressCluster::new(&config)?;
    if has_existing_data {
        cluster.start_for_restart()?;
    } else {
        cluster.start()?;
    }

    let refstore = RefStore::new_or_reopen(&config.refstore_path)?;

    info!(
        "Worker started";
        "threads" => config.threads,
        "batch_size" => config.batch_size
    );

    run_workload_loop(&cluster, &refstore, &config);

    Ok(())
}

/// Sync RefStore and clear pending files for all thread contexts.
fn sync_and_clear_pending(refstore: &RefStore, contexts: &[ThreadContext]) -> bool {
    match refstore.sync() {
        Ok(()) => {
            for ctx in contexts {
                ctx.pending.clear();
            }
            true
        }
        Err(e) => {
            warn!("RefStore sync failed"; "error" => ?e);
            false
        }
    }
}

/// Run workload operations in a loop until process is killed.
fn run_workload_loop(cluster: &StressCluster, refstore: &RefStore, config: &StressConfig) {
    let mut client = cluster.new_client().expect("failed to create client");
    let mut executor = OpExecutor::new(cluster, &mut client, refstore, config.batch_size);
    let mut stats = WorkloadStats::new();

    // Initialize per-thread error injection for whitebox testing
    if config.fault_mode.is_whitebox() {
        let seed = config.seed.unwrap_or(1000);
        error_injection::init_error_context(seed, config.failpoint_error_rate);
        info!("Error injection initialized"; "seed" => seed, "rate" => config.failpoint_error_rate);
    }

    // Create per-thread contexts (round-robin execution)
    let seed = config.seed.unwrap_or(1000);
    let mut contexts: Vec<_> = (0..config.threads)
        .map(|tid| ThreadContext::new(tid, config, seed))
        .collect();

    info!("Worker started"; "thread_count" => contexts.len());

    let mut current_thread = 0;

    loop {
        let ctx = &mut contexts[current_thread];
        let op = ctx.generator.next_op();

        // Log first occurrence of each operation type
        if let Some(op_name) = stats.counters.record(&op) {
            info!("First occurrence"; "op" => op_name);
        }

        // Maybe inject failpoint for whitebox testing
        let maybe_fp = config
            .fault_mode
            .is_whitebox()
            .then(error_injection::maybe_inject)
            .flatten();

        if let Some(fp) = maybe_fp {
            error_injection::enable_failpoint(fp);
        }

        // Execute operation
        let is_write_op = op_updates_refstore(&op);
        let result = executor.execute(&ctx.pending, op);

        // Handle result and sync logic
        match result {
            Ok(_) => {
                stats.record_success(is_write_op);
                if is_write_op && stats.should_sync(config.ops_per_refstore_sync) {
                    if sync_and_clear_pending(refstore, &contexts) {
                        stats.reset_sync_counter();
                    }
                }
            }
            Err(e) => {
                stats.record_error();
                warn!("Op failed"; "error" => ?e);
                // On error, force sync to ensure RefStore reflects durable state
                if is_write_op && sync_and_clear_pending(refstore, &contexts) {
                    stats.reset_sync_counter();
                }
            }
        }

        // Disable failpoint after operation
        if let Some(fp) = maybe_fp {
            error_injection::disable_failpoint(fp);
        }

        // Round-robin to next thread's context
        current_thread = (current_thread + 1) % contexts.len();

        // Report progress periodically
        if stats.should_log_progress() {
            stats.log_progress(config.batch_size as u64);
        }
    }
}

// =============================================================================
// Operation Executor
// =============================================================================

/// Executes operations against the cluster with RefStore tracking.
///
/// Groups together the cluster, client, refstore, and batch_size to reduce
/// parameter passing in operation methods.
struct OpExecutor<'a> {
    cluster: &'a StressCluster,
    client: &'a mut ClusterClient,
    refstore: &'a RefStore,
    batch_size: usize,
}

impl<'a> OpExecutor<'a> {
    fn new(
        cluster: &'a StressCluster,
        client: &'a mut ClusterClient,
        refstore: &'a RefStore,
        batch_size: usize,
    ) -> Self {
        Self {
            cluster,
            client,
            refstore,
            batch_size,
        }
    }

    /// Execute an operation with crash consistency tracking.
    fn execute(&mut self, pending: &PendingTracker, op: Operation) -> Result<()> {
        match op {
            // Write operations (update RefStore)
            Operation::Put { key, value } => self.put(pending, key, value),
            Operation::Delete { key } => self.delete(pending, key),
            Operation::DeleteRange { start_key, end_key } => {
                self.delete_range(pending, &start_key, &end_key)
            }
            Operation::Ingest { keys, values } => self.ingest(pending, keys, values),

            // Read operations (verify against RefStore)
            Operation::Get { key } => self.verify_get(&key),
            Operation::BatchGet { keys } => self.verify_batch_get(&keys),
            Operation::Scan { start_key, limit } => self.verify_scan(&start_key, limit),

            // Storage operations
            Operation::Flush => self.cluster.flush(),
            Operation::Compaction => self.cluster.compact(),

            // Region operations
            Operation::Split { split_key } => self.cluster.split_region(&split_key),
            Operation::BatchSplit { split_keys } => self.cluster.batch_split_regions(&split_keys),
            Operation::Merge {
                source_key,
                target_key,
            } => self.cluster.merge_regions(&source_key, &target_key),
        }
    }

    // -------------------------------------------------------------------------
    // Write Operations
    // -------------------------------------------------------------------------

    fn put(&mut self, pending: &PendingTracker, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        let base_num = parse_user_key_num(&key).unwrap_or(0);

        let mut mutations = Vec::with_capacity(self.batch_size);
        let mut batch_kvs = Vec::with_capacity(self.batch_size);

        for i in 0..self.batch_size {
            let batch_key = make_user_key(base_num + i as u64);
            pending.set(&batch_key);

            let mut mutation = Mutation::default();
            mutation.op = Op::Put;
            mutation.key = Bytes::from(batch_key.clone());
            mutation.value = Bytes::from(value.clone());
            mutations.push(mutation);
            batch_kvs.push((batch_key, value.clone()));
        }

        pending.flush();
        self.client.kv_mutate(mutations)?;
        self.refstore.put_batch(&batch_kvs)
    }

    fn delete(&mut self, pending: &PendingTracker, key: Vec<u8>) -> Result<()> {
        let base_num = parse_user_key_num(&key).unwrap_or(0);

        let mut mutations = Vec::with_capacity(self.batch_size);
        let mut batch_keys = Vec::with_capacity(self.batch_size);

        for i in 0..self.batch_size {
            let batch_key = make_user_key(base_num + i as u64);
            pending.set(&batch_key);

            let mut mutation = Mutation::default();
            mutation.op = Op::Del;
            mutation.key = Bytes::from(batch_key.clone());
            mutations.push(mutation);
            batch_keys.push(batch_key);
        }

        pending.flush();
        self.client.kv_mutate(mutations)?;
        self.refstore.delete_batch(&batch_keys)
    }

    fn delete_range(
        &mut self,
        pending: &PendingTracker,
        start_key: &[u8],
        end_key: &[u8],
    ) -> Result<()> {
        let pending_keys = self.refstore.scan_range_keys(start_key, end_key)?;
        if pending_keys.is_empty() {
            return Ok(());
        }

        for key in &pending_keys {
            pending.set(key);
        }
        pending.flush();

        let mutations: Vec<_> = pending_keys
            .iter()
            .map(|key| {
                let mut m = Mutation::default();
                m.op = Op::Del;
                m.key = Bytes::from(key.clone());
                m
            })
            .collect();

        self.client.kv_mutate(mutations)?;
        self.refstore.delete_batch(&pending_keys)
    }

    fn ingest(
        &mut self,
        pending: &PendingTracker,
        keys: Vec<Vec<u8>>,
        values: Vec<Vec<u8>>,
    ) -> Result<()> {
        for key in &keys {
            pending.set(key);
        }
        pending.flush();

        let sst_meta = self.cluster.write_sst(&keys, &values)?;
        self.cluster.ingest_sst(&sst_meta, &keys[0])?;

        let kvs: Vec<_> = keys.into_iter().zip(values).collect();
        self.refstore.put_batch(&kvs)
    }

    // -------------------------------------------------------------------------
    // Verification Operations
    // -------------------------------------------------------------------------

    fn verify_get(&mut self, key: &[u8]) -> Result<()> {
        let ts = self.client.get_ts().into_inner();
        let cluster_val = self.client.kv_get(key, ts)?;
        let refstore_val = self.refstore.get(key)?;

        if cluster_val != refstore_val {
            bail!("get mismatch: key={:?}", String::from_utf8_lossy(key));
        }
        Ok(())
    }

    fn verify_batch_get(&mut self, keys: &[Vec<u8>]) -> Result<()> {
        let ts = self.client.get_ts().into_inner();
        let cluster_vals = self.client.kv_batch_get(keys, ts)?;

        for (key, cluster_val) in keys.iter().zip(cluster_vals.iter()) {
            let refstore_val = self.refstore.get(key)?;
            if cluster_val != &refstore_val {
                bail!("batch-get mismatch: key={:?}", String::from_utf8_lossy(key));
            }
        }
        Ok(())
    }

    fn verify_scan(&self, start_key: &[u8], limit: usize) -> Result<()> {
        let end_key = scan_end_key(start_key, limit);
        let cluster_kvs = self.cluster.scan(start_key, &end_key, limit)?;
        let refstore_kvs = self.refstore.scan_range(start_key, &end_key, limit)?;

        if cluster_kvs == refstore_kvs {
            return Ok(());
        }

        // Find first mismatch for detailed error message
        let max_len = cluster_kvs.len().max(refstore_kvs.len());
        for idx in 0..max_len {
            let left = cluster_kvs.get(idx);
            let right = refstore_kvs.get(idx);
            if left != right {
                let (c_key, c_len) = Self::format_kv_info(left);
                let (r_key, r_len) = Self::format_kv_info(right);
                bail!(
                    "scan mismatch at idx={}: cluster=({:?}, {:?}), refstore=({:?}, {:?}), \
                     start_key={:?}, limit={}, cluster_len={}, ref_len={}",
                    idx,
                    c_key,
                    c_len,
                    r_key,
                    r_len,
                    String::from_utf8_lossy(start_key),
                    limit,
                    cluster_kvs.len(),
                    refstore_kvs.len()
                );
            }
        }

        bail!(
            "scan mismatch: start_key={:?}, limit={}, cluster_len={}, ref_len={}",
            String::from_utf8_lossy(start_key),
            limit,
            cluster_kvs.len(),
            refstore_kvs.len()
        )
    }

    fn format_kv_info(kv: Option<&(Vec<u8>, Vec<u8>)>) -> (String, Option<usize>) {
        match kv {
            Some((key, val)) => (String::from_utf8_lossy(key).to_string(), Some(val.len())),
            None => ("<missing>".to_string(), None),
        }
    }
}

/// Entry point for worker subprocess.
pub fn worker_main() {
    test_util::init_log_for_test();

    if let Err(e) = run_worker() {
        error!("Worker failed"; "error" => ?e);
        std::process::exit(1);
    }
}
