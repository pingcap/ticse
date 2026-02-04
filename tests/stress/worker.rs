// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Worker subprocess entry point for stress testing.
//!
//! This module is run as a subprocess by the control process. It starts the
//! cluster, RefStore, and runs workload operations until killed by SIGKILL.

use std::{
    panic::{catch_unwind, AssertUnwindSafe},
    thread,
    time::Instant,
};

use anyhow::{Context, Result};
use kvproto::kvrpcpb::Op;
use test_cloud_server::util::Mutation;

use crate::{
    cluster::StressCluster,
    config::StressConfig,
    oracle::{PendingTracker, RefStore},
    workload::{Operation, WorkloadGenerator},
};

fn init_worker_log(config: &StressConfig) -> Result<()> {
    if std::env::var("LOG_FILE").is_err() {
        std::fs::create_dir_all(config.logs_dir())?;
        let log_path = config.logs_dir().join("worker.log");
        std::env::set_var("LOG_FILE", &log_path);
        std::env::set_var("LOG_APPEND", "1");
    }
    test_util::init_log_for_test();
    Ok(())
}

pub fn worker_process_main() {
    let mut config = StressConfig::from_args();
    if config.workload_seed == 0 {
        config.workload_seed = config.init_seed.unwrap_or(0);
    }

    if let Err(err) = init_worker_log(&config) {
        eprintln!("failed to init worker log: {err:?}");
        std::process::exit(1);
    }

    let result = catch_unwind(AssertUnwindSafe(|| worker_main(config)));
    match result {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
            error!("worker failed"; "error" => ?err);
            std::process::exit(1);
        }
        Err(panic) => {
            let msg = if let Some(s) = panic.downcast_ref::<String>() {
                s.clone()
            } else if let Some(s) = panic.downcast_ref::<&str>() {
                s.to_string()
            } else {
                "unknown panic".to_string()
            };
            error!("worker panicked"; "panic" => msg);
            std::process::exit(1);
        }
    }
}

fn worker_main(config: StressConfig) -> Result<()> {
    config.validate()?;
    std::fs::create_dir_all(config.pending_dir())?;
    std::fs::create_dir_all(config.refstore_dir())?;

    let mut cluster = StressCluster::new(&config)?;
    cluster.start()?;

    let refstore = RefStore::open(&config.refstore_dir())?;
    let stop_at = Instant::now() + config.duration;

    let mut handles = Vec::new();
    for thread_id in 0..config.threads {
        let cluster = cluster.clone();
        let config = config.clone();
        let refstore = refstore.clone();
        let handle =
            thread::spawn(move || run_thread(thread_id, &config, cluster, refstore, stop_at));
        handles.push(handle);
    }

    for handle in handles {
        match handle.join() {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(err),
            Err(panic) => {
                let msg = if let Some(s) = panic.downcast_ref::<String>() {
                    s.clone()
                } else if let Some(s) = panic.downcast_ref::<&str>() {
                    s.to_string()
                } else {
                    "unknown panic".to_string()
                };
                return Err(anyhow::anyhow!("worker thread panicked: {}", msg));
            }
        }
    }

    cluster.stop();
    Ok(())
}

fn run_thread(
    thread_id: u32,
    config: &StressConfig,
    cluster: StressCluster,
    refstore: RefStore,
    stop_at: Instant,
) -> Result<()> {
    let mut client = cluster.new_client()?;
    let mut generator = WorkloadGenerator::new(thread_id, config, config.workload_seed);
    let pending = PendingTracker::new(&config.pending_dir(), thread_id);

    while Instant::now() < stop_at {
        match generator.next_op() {
            Operation::Put { key, value } => {
                pending.set(&key);
                pending.flush();

                let mut mutation = Mutation::default();
                mutation.set_op(Op::Put);
                mutation.set_key(key.clone());
                mutation.set_value(value.clone());

                client
                    .kv_mutate(vec![mutation])
                    .with_context(|| "kv_mutate put failed")?;

                refstore.put_batch(&[(key, value)])?;
                refstore.sync()?;
                pending.clear();
            }
            Operation::Delete { key } => {
                pending.set(&key);
                pending.flush();

                let mut mutation = Mutation::default();
                mutation.set_op(Op::Del);
                mutation.set_key(key.clone());
                mutation.set_value(Vec::new());

                client
                    .kv_mutate(vec![mutation])
                    .with_context(|| "kv_mutate delete failed")?;

                refstore.delete_batch(&[key])?;
                refstore.sync()?;
                pending.clear();
            }
        }
    }

    Ok(())
}
