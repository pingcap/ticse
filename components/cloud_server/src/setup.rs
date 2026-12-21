// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::ToOwned,
    io,
    num::ParseIntError,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{
        Once,
        atomic::{AtomicBool, Ordering},
    },
};

use chrono::Local;
use clap::ArgMatches;
use collections::HashMap;
use tikv::config::{
    MEMORY_USAGE_THROTTLING_RATE, MetricConfig, TikvConfig, check_critical_config, persist_config,
};
use tikv_util::{
    self, config,
    config::{ReadableDuration, ReadableSize},
    logger,
    sys::{SysQuota, register_memory_usage_throttling_level},
};

// A workaround for checking if log is initialized.
pub static LOG_INITIALIZED: AtomicBool = AtomicBool::new(false);

// The info log file names does not end with ".log" since it conflict with
// rocksdb WAL files.
pub const DEFAULT_ROCKSDB_LOG_FILE: &str = "rocksdb.info";
pub const DEFAULT_RAFTDB_LOG_FILE: &str = "raftdb.info";

#[macro_export]
macro_rules! fatal {
    ($lvl:expr $(, $arg:expr)*) => ({
        if $crate::setup::LOG_INITIALIZED.load(::std::sync::atomic::Ordering::SeqCst) {
            crit!($lvl $(, $arg)*);
        } else {
            eprintln!($lvl $(, $arg)*);
        }
        slog_global::clear_global();
        panic!("fatal");
    })
}

// TODO: There is a very small chance that duplicate files will be generated if
// there are a lot of logs written in a very short time. Consider rename the
// rotated file with a version number while rotate by size.
//
// The file name format after rotated is as follows: "{original
// name}.{"%Y-%m-%dT%H-%M-%S%.3f"}"
fn rename_by_timestamp(path: &Path) -> io::Result<PathBuf> {
    let mut new_path = path.parent().unwrap().to_path_buf();
    let mut new_fname = path.file_stem().unwrap().to_os_string();
    let dt = Local::now().format("%Y-%m-%dT%H-%M-%S%.3f");
    new_fname.push(format!("-{}", dt));
    if let Some(ext) = path.extension() {
        new_fname.push(".");
        new_fname.push(ext);
    };
    new_path.push(new_fname);
    Ok(new_path)
}

fn make_engine_log_path(path: &str, sub_path: &str, filename: &str) -> String {
    let mut path = Path::new(path).to_path_buf();
    if !sub_path.is_empty() {
        path = path.join(Path::new(sub_path));
    }
    let path = path.to_str().unwrap_or_else(|| {
        fatal!(
            "failed to construct engine log dir {:?}, {:?}",
            path,
            sub_path
        );
    });
    config::ensure_dir_exist(path).unwrap_or_else(|e| {
        fatal!("failed to create engine log dir: {}", e);
    });
    config::canonicalize_log_dir(path, filename).unwrap_or_else(|e| {
        fatal!("failed to canonicalize engine log dir {:?}: {}", path, e);
    })
}

#[allow(dead_code)]
pub fn initial_logger(config: &TikvConfig) {
    let rocksdb_info_log_path = if !config.rocksdb.info_log_dir.is_empty() {
        make_engine_log_path(&config.rocksdb.info_log_dir, "", DEFAULT_ROCKSDB_LOG_FILE)
    } else {
        // Don't use `DEFAULT_ROCKSDB_SUB_DIR`, because of the logic of
        // `RocksEngine::exists`.
        make_engine_log_path(&config.storage.data_dir, "", DEFAULT_ROCKSDB_LOG_FILE)
    };
    let raftdb_info_log_path = if !config.raftdb.info_log_dir.is_empty() {
        make_engine_log_path(&config.raftdb.info_log_dir, "", DEFAULT_RAFTDB_LOG_FILE)
    } else {
        make_engine_log_path(&config.storage.data_dir, "", DEFAULT_RAFTDB_LOG_FILE)
    };
    let rocksdb = logger::file_writer(
        &rocksdb_info_log_path,
        config.log.file.max_size,
        config.log.file.max_backups,
        config.log.file.max_days,
        rename_by_timestamp,
    )
    .unwrap_or_else(|e| {
        fatal!(
            "failed to initialize rocksdb log with file {}: {}",
            rocksdb_info_log_path,
            e
        );
    });

    let raftdb = logger::file_writer(
        &raftdb_info_log_path,
        config.log.file.max_size,
        config.log.file.max_backups,
        config.log.file.max_days,
        rename_by_timestamp,
    )
    .unwrap_or_else(|e| {
        fatal!(
            "failed to initialize raftdb log with file {}: {}",
            raftdb_info_log_path,
            e
        );
    });

    let slow_log_writer = if config.slow_log_file.is_empty() {
        None
    } else {
        let slow_log_writer = logger::file_writer(
            &config.slow_log_file,
            config.log.file.max_size,
            config.log.file.max_backups,
            config.log.file.max_days,
            rename_by_timestamp,
        )
        .unwrap_or_else(|e| {
            fatal!(
                "failed to initialize slow-log with file {}: {}",
                config.slow_log_file,
                e
            );
        });
        Some(slow_log_writer)
    };

    fn build_logger_with_slow_log<N, R, S, T>(
        normal: N,
        rocksdb: R,
        raftdb: T,
        slow: Option<S>,
        config: &TikvConfig,
    ) where
        N: slog::Drain<Ok = (), Err = io::Error> + Send + 'static,
        R: slog::Drain<Ok = (), Err = io::Error> + Send + 'static,
        S: slog::Drain<Ok = (), Err = io::Error> + Send + 'static,
        T: slog::Drain<Ok = (), Err = io::Error> + Send + 'static,
    {
        // Use async drainer and init std log.
        let drainer = logger::LogDispatcher::new(normal, rocksdb, raftdb, slow);
        let level = config.log.level;
        let slow_threshold = config.slow_log_threshold.as_millis();
        logger::set_txn_info_logging(config.log.txn_info_logging);
        logger::init_log(drainer, level.into(), true, true, vec![], slow_threshold).unwrap_or_else(
            |e| {
                fatal!("failed to initialize log: {}", e);
            },
        );
    }

    macro_rules! do_build {
        ($log:expr, $rocksdb:expr, $raftdb:expr, $slow:expr, $enable_timestamp:expr) => {
            match config.log.format {
                config::LogFormat::Text => build_logger_with_slow_log(
                    logger::text_format($log, $enable_timestamp),
                    logger::rocks_text_format($rocksdb, $enable_timestamp),
                    logger::rocks_text_format($raftdb, $enable_timestamp),
                    $slow.map(logger::slow_log_text_format),
                    config,
                ),
                config::LogFormat::Json => build_logger_with_slow_log(
                    logger::json_format($log, $enable_timestamp),
                    logger::json_format($rocksdb, $enable_timestamp),
                    logger::json_format($raftdb, $enable_timestamp),
                    $slow.map(logger::slow_log_json_format),
                    config,
                ),
            }
        };
    }

    if config.log.file.filename.is_empty() {
        let log = logger::term_writer();
        do_build!(
            log,
            rocksdb,
            raftdb,
            slow_log_writer,
            config.log.enable_timestamp
        );
    } else {
        let log = logger::file_writer(
            &config.log.file.filename,
            config.log.file.max_size,
            config.log.file.max_backups,
            config.log.file.max_days,
            rename_by_timestamp,
        )
        .unwrap_or_else(|e| {
            fatal!(
                "failed to initialize log with file {}: {}",
                config.log.file.filename,
                e
            );
        });
        do_build!(
            log,
            rocksdb,
            raftdb,
            slow_log_writer,
            config.log.enable_timestamp
        );
    }

    // Set redact_info_log.
    let redact_info_log = config.security.redact_info_log.unwrap_or(false);
    log_wrappers::set_redact_info_log(redact_info_log);

    LOG_INITIALIZED.store(true, Ordering::SeqCst);
}

pub fn initial_metric(cfg: &MetricConfig) {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        tikv_util::metrics::monitor_process()
            .unwrap_or_else(|e| fatal!("failed to start process monitor: {}", e));
        tikv_util::metrics::warn_if_kernel_metrics_disabled();
        tikv_util::metrics::monitor_threads("tikv")
            .unwrap_or_else(|e| fatal!("failed to start thread monitor: {}", e));
        tikv_util::metrics::monitor_system_psi("tikv")
            .unwrap_or_else(|e| fatal!("failed to start PSI monitor: {}", e));
        tikv_util::metrics::monitor_allocator_stats("tikv")
            .unwrap_or_else(|e| fatal!("failed to monitor allocator stats: {}", e));
        write_empty_metrics_for_metrics_checker();
        if cfg.interval.as_secs() == 0 || cfg.address.is_empty() {
            return;
        }

        warn!("metrics push is not supported any more.");
    });
}

// Some metrics not applicable for cloud engine but will be checked by some
// test, set initial values to make checker pass.
fn write_empty_metrics_for_metrics_checker() {
    engine_rocks::APPLY_PERF_CONTEXT_TIME_HISTOGRAM_STATIC
        .db_mutex_lock_nanos
        .observe(0.0);
    engine_rocks::rocks_metrics::STORE_ENGINE_NUM_SNAPSHOTS_GAUGE_VEC
        .with_label_values(&["kv"])
        .set(0);
    engine_rocks::rocks_metrics::STORE_ENGINE_NUM_SNAPSHOTS_GAUGE_VEC
        .with_label_values(&["raft"])
        .set(0);
}

/// Computes the process-wide memory throttling threshold from the live config.
///
/// This must use the pre-validation `memory_usage_limit` value from the current
/// startup config. `TikvConfig::validate()` normalizes `None` to a derived
/// value, and `check_critical_config()` later validates `last_tikv.toml` as
/// part of compatibility checks. Registering from those normalized or persisted
/// configs would let a secondary validation pass overwrite the live
/// throttling threshold.
fn configured_memory_usage_throttling_level(
    configured_memory_usage_limit: Option<ReadableSize>,
) -> u64 {
    let total_mem_quota = configured_memory_usage_limit
        .map(|limit| limit.0)
        .unwrap_or_else(SysQuota::memory_limit_in_bytes);
    (MEMORY_USAGE_THROTTLING_RATE * total_mem_quota as f64) as u64
}

pub fn overwrite_config_with_cmd_args(config: &mut TikvConfig, matches: &ArgMatches<'_>) {
    if let Some(level) = matches.value_of("log-level") {
        config.log.level = logger::get_level_by_string(level).unwrap().into();
        config.log_level = slog::Level::Info.into();
    }

    if let Some(file) = matches.value_of("log-file") {
        config.log.file.filename = file.to_owned();
        config.log_file = "".to_owned();
    }

    if let Some(addr) = matches.value_of("addr") {
        config.server.addr = addr.to_owned();
    }

    if let Some(advertise_addr) = matches.value_of("advertise-addr") {
        config.server.advertise_addr = advertise_addr.to_owned();
    }

    if let Some(status_addr) = matches.value_of("status-addr") {
        config.server.status_addr = status_addr.to_owned();
    }

    if let Some(advertise_status_addr) = matches.value_of("advertise-status-addr") {
        config.server.advertise_status_addr = advertise_status_addr.to_owned();
    }

    if let Some(data_dir) = matches.value_of("data-dir") {
        config.storage.data_dir = data_dir.to_owned();
    }

    if let Some(endpoints) = matches.values_of("pd-endpoints") {
        config.pd.endpoints = endpoints.map(ToOwned::to_owned).collect();
    }

    if let Some(labels_vec) = matches.values_of("labels") {
        let mut labels = HashMap::default();
        for label in labels_vec {
            let mut parts = label.split('=');
            let key = parts.next().unwrap().to_owned();
            let value = match parts.next() {
                None => fatal!("invalid label: {}", label),
                Some(v) => v.to_owned(),
            };
            if parts.next().is_some() {
                fatal!("invalid label: {}", label);
            }
            labels.insert(key, value);
        }
        config.server.labels = labels;
    }

    if let Some(capacity_str) = matches.value_of("capacity") {
        let capacity = capacity_str.parse().unwrap_or_else(|e| {
            fatal!("invalid capacity: {}", e);
        });
        config.raft_store.capacity = capacity;
    }

    if matches.value_of("metrics-addr").is_some() {
        warn!("metrics push is not supported any more.");
    }

    if let Some(addr) = matches.value_of("push-metrics-addr") {
        config.server.push_metrics_addr = addr.to_owned();
    }

    if let Some(interval) = matches.value_of("push-metrics-interval") {
        let push_metrics_interval =
            ReadableDuration::secs(interval.parse().unwrap_or_else(|e: ParseIntError| {
                fatal!("invalid push-metrics-interval: {}", e);
            }));
        config.server.push_metrics_interval = push_metrics_interval;
    }
}

/// Whether startup should enforce Kubernetes disk checks.
pub fn is_kubernetes_environment() -> bool {
    std::env::var_os("KUBERNETES_SERVICE_HOST").is_some()
}

pub fn validate_and_persist_config(config: &mut TikvConfig, persist: bool) {
    // Preserve whether the operator explicitly configured `memory_usage_limit`
    // before validation materializes derived defaults.
    let configured_memory_usage_limit = config.memory_usage_limit;
    config.compatible_adjust();
    config.adjust_cpu_limited_worker_counts();
    if let Err(e) = config.validate() {
        fatal!("invalid configuration: {}", e);
    }
    // Initialize the global throttling level exactly once for the live server
    // config. Compatibility validation of `last_tikv.toml` must not mutate this
    // process-wide threshold.
    register_memory_usage_throttling_level(configured_memory_usage_throttling_level(
        configured_memory_usage_limit,
    ));

    if let Err(e) = check_critical_config(config) {
        fatal!("critical config check failed: {}", e);
    }

    // Don't persist an immutable layout if the pod's volumes are misconfigured.
    if !config.kvengine.extra_dirs.is_empty() && is_kubernetes_environment() {
        if let Err(e) = check_extra_dir_volumes(config) {
            fatal!("invalid kvengine.extra-dirs: {}", e);
        }
    }

    if persist {
        if let Err(e) = persist_config(config) {
            fatal!("persist critical config failed: {}", e);
        }
    }
}

// The engine may create a subdirectory under a mounted volume on first startup.
// Inspect the nearest existing ancestor so --config-check stays read-only.
fn directory_device(path: &Path) -> io::Result<u64> {
    let absolute = std::path::absolute(path)?;
    // Strip trailing separators so symlink_metadata sees the link itself.
    for ancestor in absolute.components().as_path().ancestors() {
        // Only ordinary missing children inherit the parent's device. Creating
        // them can change where an unresolved '..' or dangling symlink leads.
        let meta = match ancestor.symlink_metadata() {
            Ok(meta) if meta.is_symlink() => ancestor.metadata()?,
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound && !ancestor.ends_with("..") => continue,
            Err(e) => return Err(e),
        };
        if !meta.is_dir() {
            return Err(io::ErrorKind::NotADirectory.into());
        }
        return whole_disk_device(meta.dev(), Path::new("/sys/dev/block"));
    }
    Err(io::ErrorKind::NotFound.into())
}

fn check_extra_dir_volumes(config: &TikvConfig) -> Result<(), String> {
    let device = |path: &Path| {
        directory_device(path).map_err(|err| format!("cannot inspect {}: {err}", path.display()))
    };
    // A missing mount may leave a directory on the container root filesystem.
    let mut volumes = HashMap::default();
    let db = crate::TikvServer::kv_engine_path(config);
    for path in [
        Path::new("/"),
        db.as_path(),
        Path::new(&config.storage.data_dir),
    ] {
        volumes.insert(device(path)?, path);
    }
    for dir in &config.kvengine.extra_dirs {
        let path = Path::new(dir);
        if let Some(previous) = volumes.insert(device(path)?, path) {
            return Err(format!("{dir} shares a volume with {}", previous.display()));
        }
    }
    Ok(())
}

// Match Linux partitions to their parent disk. When sysfs is unavailable,
// the filesystem device still identifies shared mounts and directory aliases.
fn whole_disk_device(device: u64, sysfs: &Path) -> io::Result<u64> {
    let major = libc::major(device as libc::dev_t);
    let minor = libc::minor(device as libc::dev_t);
    let Ok(mut disk) = sysfs.join(format!("{major}:{minor}")).canonicalize() else {
        return Ok(device);
    };
    if !disk.join("partition").try_exists()? {
        return Ok(device);
    }
    disk.pop();
    let dev = std::fs::read_to_string(disk.join("dev"))?;
    let invalid = || io::Error::new(io::ErrorKind::InvalidData, "invalid disk device number");
    let (major, minor) = dev.trim().split_once(':').ok_or_else(invalid)?;
    let major = major.parse::<u32>().map_err(|_| invalid())?;
    let minor = minor.parse::<u32>().map_err(|_| invalid())?;
    Ok(libc::makedev(major as _, minor as _) as u64)
}

pub fn ensure_no_unrecognized_config(unrecognized_keys: &[String]) {
    if !unrecognized_keys.is_empty() {
        fatal!(
            "unknown configuration options: {}",
            unrecognized_keys.join(", ")
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use lazy_static::lazy_static;
    use tikv_util::sys::{
        memory_usage_over_throttling_level, memory_usage_throttling_level,
        register_memory_usage_throttling_level, set_memory_usage_for_test,
    };

    use super::*;

    #[test]
    fn test_extra_dirs_only_inherit_device_for_missing_children() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path();
        let missing = base.join("missing");
        let device = directory_device(base).unwrap();
        assert_eq!(directory_device(&missing.join("cache")).unwrap(), device);

        std::os::unix::fs::symlink("/dev", base.join("alias")).unwrap();
        directory_device(&missing.join("../alias")).unwrap_err();
        std::os::unix::fs::symlink(&missing, base.join("dangling")).unwrap();
        for path in ["dangling", "dangling/", "dangling/cache"] {
            directory_device(&base.join(path)).unwrap_err();
        }
        assert!(!missing.exists());

        // Once the paths resolve, use the actual target device.
        std::fs::create_dir(&missing).unwrap();
        assert_eq!(
            directory_device(&missing.join("../alias")).unwrap(),
            directory_device(Path::new("/dev")).unwrap()
        );
        assert_eq!(
            directory_device(&base.join("dangling/cache")).unwrap(),
            device
        );
    }

    #[test]
    fn test_extra_dirs_require_distinct_kubernetes_volumes() {
        let (mut cfg, data_dir) = TikvConfig::with_tmp().unwrap();
        let extra = data_dir.path().join("extra");
        cfg.kvengine.extra_dirs = vec![extra.display().to_string()];
        assert!(
            check_extra_dir_volumes(&cfg)
                .unwrap_err()
                .contains(&cfg.storage.data_dir)
        );
        assert!(!extra.exists());

        // /dev is a separate filesystem on Linux and macOS. Use a symlink to
        // simulate two different paths backed by the same volume.
        std::os::unix::fs::symlink("/dev", &extra).unwrap();
        check_extra_dir_volumes(&cfg).unwrap();
        cfg.kvengine.extra_dirs.push("/dev".into());
        let err = check_extra_dir_volumes(&cfg).unwrap_err();
        assert!(err.contains("/dev") && err.contains(&cfg.kvengine.extra_dirs[0]));

        cfg.kvengine.extra_dirs = vec!["/".into()];
        check_extra_dir_volumes(&cfg).unwrap_err();
        let file = data_dir.path().join("file");
        std::fs::write(&file, []).unwrap();
        cfg.kvengine.extra_dirs = vec![file.display().to_string()];
        assert!(
            check_extra_dir_volumes(&cfg)
                .unwrap_err()
                .contains("cannot inspect")
        );
    }

    #[test]
    fn test_extra_dirs_on_partitions_share_the_parent_disk() {
        let sysfs = tempfile::tempdir().unwrap();
        let disk = sysfs.path().join("nvme0n1");
        std::fs::create_dir(&disk).unwrap();
        std::fs::write(disk.join("dev"), "8:0\n").unwrap();
        for minor in [1, 2] {
            let part = disk.join(format!("nvme0n1p{minor}"));
            std::fs::create_dir(&part).unwrap();
            std::fs::write(part.join("partition"), minor.to_string()).unwrap();
            std::os::unix::fs::symlink(&part, sysfs.path().join(format!("8:{minor}"))).unwrap();
            let device = libc::makedev(8, minor) as u64;
            assert_eq!(
                whole_disk_device(device, sysfs.path()).unwrap(),
                libc::makedev(8, 0) as u64
            );
        }
    }

    lazy_static! {
        static ref MEMORY_USAGE_THROTTLING_LEVEL_GUARD: Mutex<()> = Mutex::new(());
    }

    struct MemoryUsageThrottlingLevelResetGuard {
        throttling_level: u64,
    }

    impl Drop for MemoryUsageThrottlingLevelResetGuard {
        fn drop(&mut self) {
            register_memory_usage_throttling_level(self.throttling_level);
            set_memory_usage_for_test(0);
        }
    }

    #[test]
    fn test_validate_and_persist_config_keeps_current_throttling_level() {
        let _guard = MEMORY_USAGE_THROTTLING_LEVEL_GUARD.lock().unwrap();

        set_memory_usage_for_test(u64::MAX);
        let _reset_guard = MemoryUsageThrottlingLevelResetGuard {
            throttling_level: memory_usage_throttling_level(),
        };

        let (mut last_cfg, _tmp_dir) = TikvConfig::with_tmp().unwrap();
        last_cfg.validate().unwrap();
        persist_config(&last_cfg).unwrap();

        let mut current_cfg = TikvConfig::default();
        current_cfg.storage.data_dir = last_cfg.storage.data_dir.clone();
        let expected_throttling_level =
            configured_memory_usage_throttling_level(current_cfg.memory_usage_limit);

        validate_and_persist_config(&mut current_cfg, false);

        assert_eq!(
            memory_usage_over_throttling_level().unwrap().1,
            expected_throttling_level
        );
    }

    #[test]
    fn test_validate_and_persist_config_adjusts_cpu_limited_worker_counts() {
        let _guard = MEMORY_USAGE_THROTTLING_LEVEL_GUARD.lock().unwrap();
        let _reset_guard = MemoryUsageThrottlingLevelResetGuard {
            throttling_level: memory_usage_throttling_level(),
        };

        let (mut cfg, _tmp_dir) = TikvConfig::with_tmp().unwrap();
        let cpu_quota = SysQuota::cpu_cores_quota();
        let general_pool_limit = std::cmp::max(4, cpu_quota as usize);
        let rfstore_pool_limit = std::cmp::max((cpu_quota.ceil() as usize).div_ceil(2), 2);
        let aux_worker_limit = cpu_quota.ceil() as usize;

        cfg.readpool.unified.max_thread_count = general_pool_limit + 1;
        cfg.storage.scheduler_worker_pool_size = general_pool_limit + 1;
        cfg.storage.scheduler_background_worker_pool_size = general_pool_limit + 1;
        cfg.raft_store.apply_batch_system.pool_size = rfstore_pool_limit + 1;
        cfg.raft_store.store_batch_system.pool_size = rfstore_pool_limit + 1;
        cfg.raft_store.aux_worker_count = aux_worker_limit + 1;

        validate_and_persist_config(&mut cfg, false);

        assert_eq!(cfg.readpool.unified.max_thread_count, general_pool_limit);
        assert_eq!(cfg.storage.scheduler_worker_pool_size, general_pool_limit);
        assert_eq!(
            cfg.storage.scheduler_background_worker_pool_size,
            general_pool_limit
        );
        assert_eq!(
            cfg.raft_store.apply_batch_system.pool_size,
            rfstore_pool_limit
        );
        assert_eq!(
            cfg.raft_store.store_batch_system.pool_size,
            rfstore_pool_limit
        );
        assert_eq!(cfg.raft_store.aux_worker_count, aux_worker_limit);
    }
}
