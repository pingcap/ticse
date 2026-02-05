// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Worker subprocess entry point for stress testing.
//!
//! This module is run as a subprocess by the control process. It starts the
//! cluster, RefStore, and runs workload operations until killed by SIGKILL.

use std::{
    any::Any,
    panic::{catch_unwind, AssertUnwindSafe},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use cse_ctl::dfsgc::{execute_dfsgc, DfsGcArgs};
use kvproto::kvrpcpb::Op;
use rand::{rngs::StdRng, SeedableRng};
use test_cloud_server::util::Mutation;
use tikv_util::config::ReadableDuration;

use crate::{
    cluster::StressCluster,
    config::StressConfig,
    oracle::{PendingTracker, RefStore},
    workload::{
        generate_value_with_size, make_user_key, parse_user_key_num, Operation, WorkloadGenerator,
    },
};

#[derive(Default)]
struct GcStats {
    dfs_gc_triggers: AtomicU64,
}

impl GcStats {
    fn record_dfs_gc(&self) {
        self.dfs_gc_triggers.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> u64 {
        self.dfs_gc_triggers.load(Ordering::Relaxed)
    }
}

struct ThreadReport {
    elapsed: Duration,
    ops: u64,
    errors: u64,
    put_ops: u64,
    delete_ops: u64,
    put_keys: u64,
    delete_keys: u64,
    op_time: Duration,
    // Write path timing breakdown
    pending_flush_time: Duration,
    kv_write_time: Duration,
    refstore_write_time: Duration,
    refstore_sync_time: Duration,
    pending_clear_time: Duration,
}

fn format_panic(panic: Box<dyn Any + Send>) -> String {
    panic
        .downcast::<String>()
        .map(|s| *s)
        .or_else(|p| p.downcast::<&str>().map(|s| (*s).to_string()))
        .unwrap_or_else(|_| "unknown panic".to_string())
}

fn build_dfs_gc_args(config_path: &Path, config: &StressConfig) -> DfsGcArgs {
    DfsGcArgs {
        config: config_path.to_path_buf(),
        start: None,
        gc_lifetime: config
            .dfs_gc_lifetime_secs
            .map(|duration| ReadableDuration::secs(duration.as_secs())),
        interval: None,
        concurrency: 50,
        start_time_safe_interval: ReadableDuration::secs(
            config.dfs_gc_start_time_safe_interval_secs.as_secs(),
        ),
        file_types_whitelist: vec!["sst".to_string()],
        pd: String::new(),
        cacert: PathBuf::new(),
        cert: PathBuf::new(),
        key: PathBuf::new(),
        removed_files_to_ia: false,
    }
}

fn run_dfs_gc(config_path: &Path, config: &StressConfig) -> Result<()> {
    let args = build_dfs_gc_args(config_path, config);
    let result = catch_unwind(AssertUnwindSafe(|| execute_dfsgc(args)));
    match result {
        Ok(()) => Ok(()),
        Err(panic) => Err(anyhow::anyhow!("dfs-gc panicked: {}", format_panic(panic))),
    }
}

fn spawn_gc_background(
    cluster: StressCluster,
    config: StressConfig,
    stop_at: Instant,
    stats: Arc<GcStats>,
) -> Option<thread::JoinHandle<()>> {
    if config.dfs_gc_interval_secs == Duration::ZERO {
        return None;
    }

    let dfsgc_config_path = if config.dfs_gc_interval_secs > Duration::ZERO {
        let path = config.base_dir.join("dfsgc.toml");
        match cluster.write_dfsgc_config(&path) {
            Ok(()) => Some(path),
            Err(err) => {
                warn!("Failed to write dfsgc config"; "error" => ?err);
                None
            }
        }
    } else {
        None
    };

    Some(thread::spawn(move || {
        let mut last_dfs_gc = Instant::now();
        let mut first_gc = true;
        loop {
            if Instant::now() >= stop_at {
                break;
            }

            if let Some(config_path) = dfsgc_config_path.as_ref() {
                // Fire the first GC immediately, then respect the interval.
                if first_gc || last_dfs_gc.elapsed() >= config.dfs_gc_interval_secs {
                    first_gc = false;
                    info!("Triggering dfs-gc");
                    match run_dfs_gc(config_path, &config) {
                        Ok(()) => {
                            stats.record_dfs_gc();
                            last_dfs_gc = Instant::now();
                        }
                        Err(err) => {
                            warn!("dfs-gc failed"; "error" => ?err);
                        }
                    }
                }
            }

            thread::sleep(Duration::from_secs(1));
        }
        info!("gc background thread exit");
    }))
}

fn format_worker_report(
    config: &StressConfig,
    reports: &[ThreadReport],
    stats: &GcStats,
) -> String {
    let mut elapsed = Duration::ZERO;
    let mut total_ops = 0u64;
    let mut total_errors = 0u64;
    let mut put_ops = 0u64;
    let mut delete_ops = 0u64;
    let mut put_keys = 0u64;
    let mut delete_keys = 0u64;
    let mut op_time = Duration::ZERO;
    let mut pending_flush_time = Duration::ZERO;
    let mut kv_write_time = Duration::ZERO;
    let mut refstore_write_time = Duration::ZERO;
    let mut refstore_sync_time = Duration::ZERO;
    let mut pending_clear_time = Duration::ZERO;

    for report in reports {
        if report.elapsed > elapsed {
            elapsed = report.elapsed;
        }
        total_ops += report.ops;
        total_errors += report.errors;
        put_ops += report.put_ops;
        delete_ops += report.delete_ops;
        put_keys += report.put_keys;
        delete_keys += report.delete_keys;
        op_time += report.op_time;
        pending_flush_time += report.pending_flush_time;
        kv_write_time += report.kv_write_time;
        refstore_write_time += report.refstore_write_time;
        refstore_sync_time += report.refstore_sync_time;
        pending_clear_time += report.pending_clear_time;
    }

    let elapsed_s = elapsed.as_secs_f64().max(0.000_001);
    let ops_per_sec = |ops: u64| ops as f64 / elapsed_s;
    let keys_per_sec = |keys: u64| keys as f64 / elapsed_s;
    let avg_op_ms = if total_ops == 0 {
        0.0
    } else {
        op_time.as_secs_f64() * 1000.0 / total_ops as f64
    };
    let write_keys = put_keys + delete_keys;
    let write_op_time = pending_flush_time
        + kv_write_time
        + refstore_write_time
        + refstore_sync_time
        + pending_clear_time;
    let percent = |part: Duration, total: Duration| {
        if total.is_zero() {
            0.0
        } else {
            part.as_secs_f64() * 100.0 / total.as_secs_f64()
        }
    };
    let dfs_gc_triggers = stats.snapshot();

    let mut lines = Vec::new();
    lines.push("stress_test_report".to_string());
    lines.push("summary:".to_string());
    lines.push(format!("  - duration_s: {:.1}", elapsed_s));
    lines.push(format!("  - threads: {}", config.threads));
    lines.push(format!(
        "  - total_ops: {} ({:.1} ops/s)",
        total_ops,
        ops_per_sec(total_ops)
    ));
    lines.push(format!(
        "  - write_keys: {} ({:.1} keys/s)",
        write_keys,
        keys_per_sec(write_keys)
    ));
    lines.push(format!("  - errors: {}", total_errors));
    lines.push(format!("  - avg_op_ms: {:.3}", avg_op_ms));
    lines.push("throughput:".to_string());
    lines.push(format!(
        "  - put: ops={}, keys={} ({:.1} keys/s)",
        put_ops,
        put_keys,
        keys_per_sec(put_keys)
    ));
    lines.push(format!(
        "  - delete: ops={}, keys={} ({:.1} keys/s)",
        delete_ops,
        delete_keys,
        keys_per_sec(delete_keys)
    ));
    lines.push("write_path_ms:".to_string());
    lines.push(format!(
        "  - pending_flush: {:.1} ({:.1}%)",
        pending_flush_time.as_secs_f64() * 1000.0,
        percent(pending_flush_time, write_op_time)
    ));
    lines.push(format!(
        "  - kv_write: {:.1} ({:.1}%)",
        kv_write_time.as_secs_f64() * 1000.0,
        percent(kv_write_time, write_op_time)
    ));
    lines.push(format!(
        "  - refstore_write: {:.1} ({:.1}%)",
        refstore_write_time.as_secs_f64() * 1000.0,
        percent(refstore_write_time, write_op_time)
    ));
    lines.push(format!(
        "  - refstore_sync: {:.1} ({:.1}%)",
        refstore_sync_time.as_secs_f64() * 1000.0,
        percent(refstore_sync_time, write_op_time)
    ));
    lines.push(format!(
        "  - pending_clear: {:.1} ({:.1}%)",
        pending_clear_time.as_secs_f64() * 1000.0,
        percent(pending_clear_time, write_op_time)
    ));
    lines.push("gc:".to_string());
    lines.push(format!("  - dfs_gc_triggers: {}", dfs_gc_triggers));
    lines.push("run_config:".to_string());
    lines.push(format!("  - key_range: {}", config.key_range));
    lines.push(format!("  - value_size_bytes: {}", config.value_size_bytes));
    lines.push(format!(
        "  - ops_per_refstore_sync: {}",
        config.ops_per_refstore_sync
    ));
    lines.push(format!("  - write_batch_min: {}", config.write_batch_min));
    lines.push(format!("  - write_batch_max: {}", config.write_batch_max));
    lines.push(format!(
        "  - min_blackbox_interval_secs: {}",
        config.min_blackbox_interval_secs.as_secs()
    ));
    lines.push(format!(
        "  - max_blackbox_interval_secs: {}",
        config.max_blackbox_interval_secs.as_secs()
    ));
    lines.push(format!(
        "  - dfs_gc_interval_secs: {}",
        config.dfs_gc_interval_secs.as_secs()
    ));
    lines.push(format!(
        "  - dfs_gc_start_time_safe_interval_secs: {}",
        config.dfs_gc_start_time_safe_interval_secs.as_secs()
    ));
    lines.push(format!(
        "  - dfs_gc_lifetime_secs: {}",
        config
            .dfs_gc_lifetime_secs
            .map(|d| d.as_secs().to_string())
            .unwrap_or_else(|| "None".to_string())
    ));
    lines.push(format!(
        "  - local_file_gc_interval_secs: {}",
        config.local_file_gc_interval_secs.as_secs()
    ));
    lines.push(format!(
        "  - local_file_gc_timeout_secs: {}",
        config.local_file_gc_timeout_secs.as_secs()
    ));
    lines.join("\n")
}

fn write_worker_report(base_dir: &std::path::Path, report: &str) -> std::io::Result<()> {
    let path = base_dir.join("worker_report.txt");
    std::fs::write(path, report.as_bytes())
}

fn init_worker_process_log(config: &StressConfig) -> Result<()> {
    if std::env::var("LOG_FILE").is_err() {
        std::fs::create_dir_all(&config.base_dir)?;
        let log_path = config.base_dir.join("tikv.log");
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

    if let Err(err) = init_worker_process_log(&config) {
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
    let stop_at = Instant::now() + config.duration_secs;
    let gc_stats = Arc::new(GcStats::default());
    let gc_handle = spawn_gc_background(cluster.clone(), config.clone(), stop_at, gc_stats.clone());

    let mut handles = Vec::new();
    for thread_id in 0..config.threads {
        let cluster = cluster.clone();
        let config = config.clone();
        let refstore = refstore.clone();
        let handle =
            thread::spawn(move || run_thread(thread_id, &config, cluster, refstore, stop_at));
        handles.push(handle);
    }

    let mut reports = Vec::with_capacity(config.threads as usize);
    for handle in handles {
        match handle.join() {
            Ok(Ok(report)) => reports.push(report),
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

    if let Some(handle) = gc_handle {
        let _ = handle.join();
    }

    if !reports.is_empty() {
        let report = format_worker_report(&config, &reports, &gc_stats);
        if let Err(err) = write_worker_report(&config.base_dir, &report) {
            warn!("Failed to write worker report"; "error" => ?err);
        } else {
            info!("Worker report written"; "path" => ?config.base_dir.join("worker_report.txt"));
        }
    }

    cluster.stop();
    Ok(())
}

/// Build batch keys starting from a given key.
fn build_batch_keys(
    start_key: &[u8],
    batch_size: usize,
    key_base: u64,
    key_span: u64,
) -> Vec<Vec<u8>> {
    let span = if key_span == 0 { 1 } else { key_span };
    let start_num = parse_user_key_num(start_key).unwrap_or(key_base);
    let start_offset = start_num.wrapping_sub(key_base) % span;
    if batch_size <= 1 {
        return vec![make_user_key(key_base + start_offset)];
    }
    (0..batch_size)
        .map(|i| {
            let offset = (start_offset + i as u64) % span;
            make_user_key(key_base + offset)
        })
        .collect()
}

fn run_thread(
    thread_id: u32,
    config: &StressConfig,
    cluster: StressCluster,
    refstore: RefStore,
    stop_at: Instant,
) -> Result<ThreadReport> {
    let mut client = cluster.new_client()?;
    let mut generator = WorkloadGenerator::new(thread_id, config, config.workload_seed);
    let pending = PendingTracker::new(&config.pending_dir(), thread_id);
    let key_base = thread_id as u64 * config.key_range;
    let key_span = config.key_range;
    let start = Instant::now();
    let mut ops = 0u64;
    let mut put_ops = 0u64;
    let mut delete_ops = 0u64;
    let mut put_keys = 0u64;
    let mut delete_keys = 0u64;
    let mut op_time = Duration::ZERO;
    let mut pending_flush_time = Duration::ZERO;
    let mut kv_write_time = Duration::ZERO;
    let mut refstore_write_time = Duration::ZERO;
    let mut refstore_sync_time = Duration::ZERO;
    let mut pending_clear_time = Duration::ZERO;
    let mut ops_since_refstore_sync = 0u64;

    // RNG for generating unique values per batch key
    let mut value_rng = StdRng::seed_from_u64(config.workload_seed.wrapping_add(thread_id as u64));

    while Instant::now() < stop_at {
        let op_start = Instant::now();
        match generator.next_op() {
            Operation::Put {
                key,
                value,
                batch_size,
            } => {
                let batch_keys = build_batch_keys(&key, batch_size, key_base, key_span);

                // Mark all keys as pending
                for k in &batch_keys {
                    pending.set(k);
                }
                let t0 = Instant::now();
                pending.flush();
                pending_flush_time += t0.elapsed();

                // Generate unique values per key
                let val_size = value.len();
                let batch_kvs: Vec<_> = batch_keys
                    .iter()
                    .map(|k| {
                        let v = generate_value_with_size(&mut value_rng, val_size);
                        (k.clone(), v)
                    })
                    .collect();

                // Build mutations
                let mutations: Vec<_> = batch_kvs
                    .iter()
                    .map(|(k, v)| {
                        let mut m = Mutation::default();
                        m.set_op(Op::Put);
                        m.set_key(k.clone());
                        m.set_value(v.clone());
                        m
                    })
                    .collect();

                let t1 = Instant::now();
                client
                    .kv_mutate(mutations)
                    .with_context(|| "kv_mutate put failed")?;
                kv_write_time += t1.elapsed();

                let t2 = Instant::now();
                refstore.put_batch(&batch_kvs)?;
                refstore_write_time += t2.elapsed();

                ops_since_refstore_sync += 1;
                if ops_since_refstore_sync >= config.ops_per_refstore_sync {
                    let t3 = Instant::now();
                    refstore.sync()?;
                    refstore_sync_time += t3.elapsed();

                    let t4 = Instant::now();
                    pending.clear();
                    pending_clear_time += t4.elapsed();

                    ops_since_refstore_sync = 0;
                }

                put_ops += 1;
                put_keys += batch_size as u64;
            }
            Operation::Delete { key, batch_size } => {
                let batch_keys = build_batch_keys(&key, batch_size, key_base, key_span);

                // Mark all keys as pending
                for k in &batch_keys {
                    pending.set(k);
                }
                let t0 = Instant::now();
                pending.flush();
                pending_flush_time += t0.elapsed();

                // Build mutations
                let mutations: Vec<_> = batch_keys
                    .iter()
                    .map(|k| {
                        let mut m = Mutation::default();
                        m.set_op(Op::Del);
                        m.set_key(k.clone());
                        m.set_value(Vec::new());
                        m
                    })
                    .collect();

                let t1 = Instant::now();
                client
                    .kv_mutate(mutations)
                    .with_context(|| "kv_mutate delete failed")?;
                kv_write_time += t1.elapsed();

                let t2 = Instant::now();
                refstore.delete_batch(&batch_keys)?;
                refstore_write_time += t2.elapsed();

                ops_since_refstore_sync += 1;
                if ops_since_refstore_sync >= config.ops_per_refstore_sync {
                    let t3 = Instant::now();
                    refstore.sync()?;
                    refstore_sync_time += t3.elapsed();

                    let t4 = Instant::now();
                    pending.clear();
                    pending_clear_time += t4.elapsed();

                    ops_since_refstore_sync = 0;
                }

                delete_ops += 1;
                delete_keys += batch_size as u64;
            }
        }
        ops += 1;
        op_time += op_start.elapsed();
    }

    if ops_since_refstore_sync > 0 {
        let t3 = Instant::now();
        refstore.sync()?;
        refstore_sync_time += t3.elapsed();

        let t4 = Instant::now();
        pending.clear();
        pending_clear_time += t4.elapsed();
    }

    Ok(ThreadReport {
        elapsed: start.elapsed(),
        ops,
        errors: 0, // Currently fail-fast on error, so always 0 if we reach here
        put_ops,
        delete_ops,
        put_keys,
        delete_keys,
        op_time,
        pending_flush_time,
        kv_write_time,
        refstore_write_time,
        refstore_sync_time,
        pending_clear_time,
    })
}
