// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Worker subprocess entry point for stress testing.
//!
//! This module is run as a subprocess by the control process. It starts the
//! cluster, RefStore, and runs workload operations until killed by SIGKILL.

use anyhow::Result;
use bytes::Bytes;
use kvproto::kvrpcpb::Op;
use test_cloud_server::{client::ClusterClient, util::Mutation};

use crate::{
    cluster::StressCluster,
    config::StressConfig,
    error_injection,
    pending::PendingTracker,
    refstore::RefStore,
    workload::{Operation, WorkloadGenerator},
};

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

/// Run workload operations in a loop until process is killed.
fn run_workload_loop(cluster: &StressCluster, refstore: &RefStore, config: &StressConfig) {
    let mut ops_count: u64 = 0;
    let mut errors: u64 = 0;
    let mut put_count: u64 = 0;
    let mut delete_count: u64 = 0;
    let mut get_count: u64 = 0;
    let start_time = std::time::Instant::now();

    let mut client = cluster.new_client().expect("failed to create client");

    // Initialize per-thread error injection for whitebox testing
    if config.fault_mode.is_whitebox() {
        let seed = config.seed.unwrap_or(1000);
        error_injection::init_error_context(seed, config.failpoint_error_rate);
        info!("Per-thread error injection initialized"; "seed" => seed, "rate" => config.failpoint_error_rate);
    }

    // Create generators for all threads
    let mut generators: Vec<_> = (0..config.threads)
        .map(|tid| {
            let seed = config.seed.unwrap_or(1000);
            (
                WorkloadGenerator::new(tid, config, seed),
                PendingTracker::new(&config.pending_dir, tid),
            )
        })
        .collect();

    info!("Worker: generators created, starting ops");

    let mut current_thread = 0;

    loop {
        let (ref mut generator, ref pending) = generators[current_thread];
        let op = generator.next_op();

        match &op {
            Operation::Put { .. } => put_count += 1,
            Operation::Delete { .. } => delete_count += 1,
            Operation::Get { .. } => get_count += 1,
            _ => {}
        }

        // Maybe inject failpoint for whitebox testing
        let maybe_fp = if config.fault_mode.is_whitebox() {
            error_injection::maybe_inject()
        } else {
            None
        };

        if let Some(fp) = maybe_fp {
            error_injection::enable_failpoint(fp);
        }

        match execute_op(cluster, &mut client, refstore, pending, config, op) {
            Ok(_) => ops_count += 1,
            Err(e) => {
                errors += 1;
                warn!("Workload error"; "error" => ?e);
            }
        }

        if let Some(fp) = maybe_fp {
            error_injection::disable_failpoint(fp);
        }

        current_thread = (current_thread + 1) % generators.len();

        // Report progress every 100 ops
        if ops_count % 100 == 0 {
            let elapsed = start_time.elapsed().as_secs_f64();
            let total_keys = put_count * config.batch_size as u64
                           + delete_count * config.batch_size as u64;
            let keys_per_sec = total_keys as f64 / elapsed;

            info!(
                "Progress";
                "total_ops" => ops_count,
                "put_ops" => put_count,
                "delete_ops" => delete_count,
                "get_ops" => get_count,
                "errors" => errors,
                "keys_per_sec" => format!("{:.0}", keys_per_sec),
                "elapsed_s" => format!("{:.1}", elapsed)
            );
        }
    }
}

/// Execute an operation with crash consistency tracking and batch support.
///
/// Per-thread failpoint injection is handled by fail::cfg_callback,
/// no manual enable/disable needed here.
fn execute_op(
    cluster: &StressCluster,
    client: &mut ClusterClient,
    refstore: &RefStore,
    pending: &PendingTracker,
    config: &StressConfig,
    op: Operation,
) -> Result<()> {
    match op {
        Operation::Put { key, value } => {
            let batch_size = config.batch_size;

            // Parse base key number
            let base_key_str = String::from_utf8_lossy(&key);
            let base_num = if let Some(num_str) = base_key_str.strip_prefix("xstress_") {
                num_str.parse::<u64>().unwrap_or(0)
            } else {
                0
            };

            // Generate batch of mutations
            let mut mutations = Vec::with_capacity(batch_size);
            let mut batch_kvs = Vec::with_capacity(batch_size);

            for i in 0..batch_size {
                let batch_key = format!("xstress_{:016}", base_num + i as u64).into_bytes();
                pending.set(&batch_key);

                let mut mutation = Mutation::default();
                mutation.op = Op::Put;
                mutation.key = Bytes::from(batch_key.clone());
                mutation.value = Bytes::from(value.clone());
                mutations.push(mutation);

                batch_kvs.push((batch_key, value.clone()));
            }

            pending.flush();

            // Execute batch
            client.kv_mutate(mutations)?;

            // Update RefStore
            refstore.put_batch(&batch_kvs)?;
            pending.clear();
            Ok(())
        }
        Operation::Delete { key } => {
            let batch_size = config.batch_size;

            // Parse base key number
            let base_key_str = String::from_utf8_lossy(&key);
            let base_num = if let Some(num_str) = base_key_str.strip_prefix("xstress_") {
                num_str.parse::<u64>().unwrap_or(0)
            } else {
                0
            };

            // Generate batch of delete mutations
            let mut mutations = Vec::with_capacity(batch_size);
            let mut batch_keys = Vec::with_capacity(batch_size);

            for i in 0..batch_size {
                let batch_key = format!("xstress_{:016}", base_num + i as u64).into_bytes();
                pending.set(&batch_key);

                let mut mutation = Mutation::default();
                mutation.op = Op::Del;
                mutation.key = Bytes::from(batch_key.clone());
                mutations.push(mutation);

                batch_keys.push(batch_key);
            }

            pending.flush();

            // Execute batch
            client.kv_mutate(mutations)?;

            // Update RefStore
            refstore.delete_batch(&batch_keys)?;
            pending.clear();
            Ok(())
        }
        Operation::Get { key } => {
            let ts = client.get_ts().into_inner();
            let cluster_val = client.kv_get(&key, ts).ok().flatten();
            let refstore_val = refstore.get(&key).ok().flatten();
            assert_eq!(
                cluster_val,
                refstore_val,
                "runtime mismatch: key={:?}",
                String::from_utf8_lossy(&key)
            );
            Ok(())
        }
        Operation::DeleteRange { start_key, end_key } => {
            pending.set(&start_key);
            pending.set(&end_key);
            pending.flush();

            crate::cluster::StressCluster::unsafe_destroy_range(
                &cluster,
                &start_key,
                &end_key,
            )?;

            refstore.delete_range(&start_key, &end_key)?;
            pending.clear();
            Ok(())
        }
        Operation::Scan { start_key, limit } => {
            let cluster_kvs = cluster.scan(&start_key, limit)?;
            let refstore_kvs = refstore.scan(&start_key, limit)?;
            assert_eq!(
                cluster_kvs,
                refstore_kvs,
                "scan mismatch: start_key={:?}, limit={}",
                String::from_utf8_lossy(&start_key),
                limit
            );
            Ok(())
        }
        Operation::Ingest { keys, values } => {
            for key in &keys {
                pending.set(key);
            }
            pending.flush();

            let sst_meta = cluster.write_sst(&keys, &values)?;
            let target_key = &keys[0];
            cluster.ingest_sst(&sst_meta, target_key)?;

            let kvs: Vec<_> = keys.into_iter().zip(values).collect();
            refstore.put_batch(&kvs)?;
            pending.clear();
            Ok(())
        }
        Operation::Flush => {
            cluster.flush()?;
            Ok(())
        }
        Operation::Compaction => {
            cluster.compact()?;
            Ok(())
        }
        Operation::Split { split_key } => {
            cluster.split_region(&split_key)?;
            Ok(())
        }
        Operation::Merge {
            source_key,
            target_key,
        } => {
            cluster.merge_regions(&source_key, &target_key)?;
            Ok(())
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
