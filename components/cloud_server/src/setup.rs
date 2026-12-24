// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::{
    borrow::ToOwned,
    io,
    net::{IpAddr, SocketAddr, ToSocketAddrs},
    num::ParseIntError,
    path::{Path, PathBuf},
    sync::{
        Once,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, RecvTimeoutError},
    },
    thread,
    time::Duration,
};

use chrono::Local;
use clap::ArgMatches;
use cloud::{LocalDeviceRole, discover_local_device};
use collections::HashMap;
use health_controller::slow_score::NETWORK_TIMEOUT_THRESHOLD;
use lazy_static::lazy_static;
use prometheus::{
    HistogramVec, IntGaugeVec, exponential_buckets, register_histogram_vec, register_int_gauge_vec,
};
use tikv::{
    config::{
        LogLevel, MEMORY_USAGE_THROTTLING_RATE, MetricConfig, TikvConfig, check_critical_config,
        persist_config,
    },
    server::metrics::ADVERTISE_ADDR_PROBE_FAILURE_COUNTER,
};
use tikv_util::{
    self, config,
    config::{ReadableDuration, ReadableSize},
    logger,
    sys::{SysQuota, register_memory_usage_throttling_level, thread::StdThreadBuildWrapper},
};

// A workaround for checking if log is initialized.
pub static LOG_INITIALIZED: AtomicBool = AtomicBool::new(false);

// The info log file names does not end with ".log" since it conflict with
// rocksdb WAL files.
pub const DEFAULT_ROCKSDB_LOG_FILE: &str = "rocksdb.info";
pub const DEFAULT_RAFTDB_LOG_FILE: &str = "raftdb.info";

// Keep this advisory lookup aligned with TiKV's network inspection threshold.
// The budget applies to each endpoint and does not cancel the system resolver.
const ADVERTISE_ADDR_PROBE_TIMEOUT: Duration = NETWORK_TIMEOUT_THRESHOLD;

lazy_static! {
    static ref APPLY_PERF_CONTEXT_TIME_HISTOGRAM: HistogramVec = register_histogram_vec!(
        "tikv_raftstore_apply_perf_context_time_duration_secs",
        "Bucketed histogram of request wait time duration.",
        &["type"],
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    static ref STORE_ENGINE_NUM_SNAPSHOTS_GAUGE_VEC: IntGaugeVec = register_int_gauge_vec!(
        "tikv_engine_num_snapshots",
        "Number of unreleased snapshots",
        &["db"]
    )
    .unwrap();
}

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

// These RocksDB-era metrics are not applicable to Cloud Storage Engine, but
// external compatibility checks still require the series to exist.
fn write_empty_metrics_for_metrics_checker() {
    APPLY_PERF_CONTEXT_TIME_HISTOGRAM
        .with_label_values(&["db_mutex_lock_nanos"])
        .observe(0.0);
    STORE_ENGINE_NUM_SNAPSHOTS_GAUGE_VEC
        .with_label_values(&["kv"])
        .set(0);
    STORE_ENGINE_NUM_SNAPSHOTS_GAUGE_VEC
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
pub fn configured_memory_usage_throttling_level(
    configured_memory_usage_limit: Option<ReadableSize>,
) -> u64 {
    let total_mem_quota = configured_memory_usage_limit
        .filter(|limit| limit.0 != 0)
        .map(|limit| limit.0)
        .unwrap_or_else(SysQuota::memory_limit_in_bytes);
    (MEMORY_USAGE_THROTTLING_RATE * total_mem_quota as f64) as u64
}

/// Owned, parsed startup arguments, including values defaulted by clap.
/// Programmatic servers use `Default` rather than parsing process arguments.
#[derive(Clone, Default)]
pub struct CommandLineOverrides {
    log_level: Option<LogLevel>,
    log_file: Option<String>,
    addr: Option<String>,
    advertise_addr: Option<String>,
    status_addr: Option<String>,
    advertise_status_addr: Option<String>,
    data_dir: Option<String>,
    pd_endpoints: Option<Vec<String>>,
    labels: Option<HashMap<String, String>>,
    capacity: Option<ReadableSize>,
    push_metrics_addr: Option<String>,
    push_metrics_interval: Option<ReadableDuration>,
}

impl CommandLineOverrides {
    /// Captures the existing parser's precedence and fatal argument errors
    /// once.
    pub fn from_matches(matches: &ArgMatches<'_>) -> Self {
        let labels = matches.values_of("labels").map(|labels_vec| {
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
            labels
        });
        let capacity = matches.value_of("capacity").map(|capacity| {
            capacity
                .parse()
                .unwrap_or_else(|e| fatal!("invalid capacity: {}", e))
        });
        if matches.value_of("metrics-addr").is_some() {
            warn!("metrics push is not supported any more.");
        }
        let push_metrics_interval = matches.value_of("push-metrics-interval").map(|interval| {
            ReadableDuration::secs(interval.parse().unwrap_or_else(|e: ParseIntError| {
                fatal!("invalid push-metrics-interval: {}", e);
            }))
        });
        Self {
            log_level: matches
                .value_of("log-level")
                .map(|level| logger::get_level_by_string(level).unwrap().into()),
            log_file: matches.value_of("log-file").map(ToOwned::to_owned),
            addr: matches.value_of("addr").map(ToOwned::to_owned),
            advertise_addr: matches.value_of("advertise-addr").map(ToOwned::to_owned),
            status_addr: matches.value_of("status-addr").map(ToOwned::to_owned),
            advertise_status_addr: matches
                .value_of("advertise-status-addr")
                .map(ToOwned::to_owned),
            data_dir: matches.value_of("data-dir").map(ToOwned::to_owned),
            pd_endpoints: matches
                .values_of("pd-endpoints")
                .map(|values| values.map(ToOwned::to_owned).collect()),
            labels,
            capacity,
            push_metrics_addr: matches.value_of("push-metrics-addr").map(ToOwned::to_owned),
            push_metrics_interval,
        }
    }

    /// Applies the captured arguments without reparsing or startup side
    /// effects.
    pub fn apply(&self, config: &mut TikvConfig) {
        if let Some(level) = self.log_level {
            config.log.level = level;
            config.log_level = slog::Level::Info.into();
        }
        if let Some(file) = &self.log_file {
            config.log.file.filename.clone_from(file);
            config.log_file.clear();
        }
        macro_rules! assign {
            ($($source:ident => $target:expr),* $(,)?) => {
                $(if let Some(value) = &self.$source { $target = value.clone(); })*
            };
        }
        assign!(
            addr => config.server.addr,
            advertise_addr => config.server.advertise_addr,
            status_addr => config.server.status_addr,
            advertise_status_addr => config.server.advertise_status_addr,
            data_dir => config.storage.data_dir,
            pd_endpoints => config.pd.endpoints,
            labels => config.server.labels,
            push_metrics_addr => config.server.push_metrics_addr,
        );
        if let Some(capacity) = self.capacity {
            config.raft_store.capacity = capacity;
        }
        if let Some(interval) = self.push_metrics_interval {
            config.server.push_metrics_interval = interval;
        }
    }
}

pub fn overwrite_config_with_cmd_args(config: &mut TikvConfig, matches: &ArgMatches<'_>) {
    CommandLineOverrides::from_matches(matches).apply(config);
}

/// Whether startup should enforce Kubernetes disk checks.
pub fn is_kubernetes_environment() -> bool {
    std::env::var_os("KUBERNETES_SERVICE_HOST").is_some()
}

pub fn validate_and_persist_config(config: &mut TikvConfig, persist: bool) {
    // Preserve whether the operator explicitly configured `memory_usage_limit`
    // before validation materializes derived defaults.
    let configured_memory_usage_limit = config.memory_usage_limit;
    if let Err(e) = normalize_and_validate_config(config) {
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
    config.server.record_compression_metrics();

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
        // Resolve partitions to the same disk as the I/O capacity observer.
        return Ok(discover_local_device(ancestor, LocalDeviceRole::Data)?.disk_dev);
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

/// Resolves compatibility and resource-dependent defaults without
/// initialization, persistence, global metric writes, or fatal startup error
/// handling.
pub fn normalize_and_validate_config(
    config: &mut TikvConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    config.compatible_adjust();
    config.adjust_cpu_limited_worker_counts();
    config.validate()
}

#[derive(Debug, PartialEq)]
enum AdvertiseAddrProbe {
    Resolved,
    Loopback(SocketAddr),
    Unresolved(String),
    TimedOut,
}

fn classify_advertise_addr(addrs: io::Result<Vec<SocketAddr>>) -> AdvertiseAddrProbe {
    match addrs {
        Ok(addrs) => {
            let mut resolved = false;
            for addr in addrs {
                resolved = true;
                let is_loopback = match addr.ip() {
                    IpAddr::V4(ip) => ip.is_loopback(),
                    IpAddr::V6(ip) => ip
                        .to_ipv4_mapped()
                        .map_or_else(|| ip.is_loopback(), |ip| ip.is_loopback()),
                };
                if is_loopback {
                    return AdvertiseAddrProbe::Loopback(addr);
                }
            }
            if resolved {
                AdvertiseAddrProbe::Resolved
            } else {
                AdvertiseAddrProbe::Unresolved("DNS returned no addresses".to_owned())
            }
        }
        Err(err) => AdvertiseAddrProbe::Unresolved(err.to_string()),
    }
}

fn probe_advertise_addr_with_resolver<R>(
    addr: &str,
    timeout: Duration,
    resolver: R,
) -> AdvertiseAddrProbe
where
    R: FnOnce(String) -> io::Result<Vec<SocketAddr>> + Send + 'static,
{
    // Numeric addresses do not need system name resolution.
    if let Ok(addr) = addr.parse::<SocketAddr>() {
        return classify_advertise_addr(Ok(vec![addr]));
    }

    // System name resolution cannot be cancelled. If this wait times out, the
    // resolver thread may continue until the operating system returns.
    let (result_tx, result_rx) = mpsc::sync_channel(1);
    let addr = addr.to_owned();
    let spawn_result = thread::Builder::new()
        .name("addr-probe".to_owned())
        .spawn_wrapper_ext(true, move || {
            let _ = result_tx.send(resolver(addr));
        });
    if let Err(err) = spawn_result {
        return AdvertiseAddrProbe::Unresolved(format!(
            "failed to start address resolver thread: {}",
            err
        ));
    }

    match result_rx.recv_timeout(timeout) {
        Ok(addrs) => classify_advertise_addr(addrs),
        Err(RecvTimeoutError::Timeout) => AdvertiseAddrProbe::TimedOut,
        Err(RecvTimeoutError::Disconnected) => AdvertiseAddrProbe::Unresolved(
            "address resolver thread exited without a result".to_owned(),
        ),
    }
}

fn probe_advertise_addr(addr: &str) -> AdvertiseAddrProbe {
    probe_advertise_addr_with_resolver(addr, ADVERTISE_ADDR_PROBE_TIMEOUT, |addr| {
        addr.to_socket_addrs()
            .map(|resolved_addrs| resolved_addrs.collect())
    })
}

fn report_advertise_addr_probe_result(endpoint: &str, addr: &str, result: AdvertiseAddrProbe) {
    match result {
        AdvertiseAddrProbe::Resolved => {}
        AdvertiseAddrProbe::Loopback(resolved_addr) => {
            ADVERTISE_ADDR_PROBE_FAILURE_COUNTER
                .with_label_values(&[endpoint, "loopback"])
                .inc();
            warn!(
                "advertised address resolves to a loopback address; remote cluster components \
                cannot reach this TiKV endpoint through that address";
                "endpoint" => endpoint,
                "advertise_addr" => addr,
                "resolved_addr" => %resolved_addr,
            );
        }
        AdvertiseAddrProbe::Unresolved(err) => {
            ADVERTISE_ADDR_PROBE_FAILURE_COUNTER
                .with_label_values(&[endpoint, "unresolved"])
                .inc();
            warn!(
                "failed to resolve advertised address; cluster components may be unable to \
                reach this TiKV endpoint";
                "endpoint" => endpoint,
                "advertise_addr" => addr,
                "err" => %err,
            );
        }
        AdvertiseAddrProbe::TimedOut => {
            ADVERTISE_ADDR_PROBE_FAILURE_COUNTER
                .with_label_values(&[endpoint, "timeout"])
                .inc();
            warn!(
                "timed out resolving advertised address; cluster components may be unable to \
                reach this TiKV endpoint";
                "endpoint" => endpoint,
                "advertise_addr" => addr,
                "timeout" => ?ADVERTISE_ADDR_PROBE_TIMEOUT,
            );
        }
    }
}

fn report_advertise_addr_probe(endpoint: &str, addr: &str) {
    report_advertise_addr_probe_result(endpoint, addr, probe_advertise_addr(addr));
}

/// Probes and reports the advertised addresses of the live server config.
pub(crate) fn report_advertise_addr_probe_failures(config: &TikvConfig) {
    report_advertise_addr_probe("store", &config.server.advertise_addr);
    if !config.server.advertise_status_addr.is_empty() {
        report_advertise_addr_probe("status", &config.server.advertise_status_addr);
    }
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
    fn test_owned_cli_overrides_preserve_precedence_and_defaulted_flags() {
        let mut app = clap::App::new("test");
        for name in [
            "log-level",
            "log-file",
            "addr",
            "advertise-addr",
            "status-addr",
            "advertise-status-addr",
            "data-dir",
            "pd-endpoints",
            "labels",
            "capacity",
            "metrics-addr",
            "push-metrics-addr",
        ] {
            app = app.arg(clap::Arg::with_name(name).long(name).takes_value(true));
        }
        let matches = app
            .arg(
                clap::Arg::with_name("push-metrics-interval")
                    .long("push-metrics-interval")
                    .default_value("30"),
            )
            .get_matches_from(vec![
                "test",
                "--log-level",
                "debug",
                "--log-file",
                "cli.log",
                "--addr",
                "127.0.0.1:20260",
                "--labels",
                "zone=test",
                "--capacity",
                "1GB",
            ]);
        let overrides = CommandLineOverrides::from_matches(&matches);
        let text = "log-level = 'error'\nlog-file = 'legacy.log'\n[log]\nlevel = 'warn'\n[log.file]\nfilename = 'new.log'\n[server]\npush-metrics-interval = '60s'\n";
        let mut config = TikvConfig::from_toml_str(text, Path::new("file.toml"), None).unwrap();
        let mut wrapped = config.clone();
        overwrite_config_with_cmd_args(&mut wrapped, &matches);
        drop(matches);
        overrides.apply(&mut config);
        assert_eq!(wrapped, config);
        config.logger_compatible_adjust();
        assert_eq!(config.log.level, slog::Level::Debug.into());
        assert_eq!(config.log.file.filename, "cli.log");
        assert_eq!(config.server.addr, "127.0.0.1:20260");
        assert_eq!(config.server.labels.get("zone").unwrap(), "test");
        assert_eq!(config.raft_store.capacity, ReadableSize::gb(1));
        assert_eq!(
            config.server.push_metrics_interval,
            ReadableDuration::secs(30)
        );
        let mut programmatic = TikvConfig::default();
        programmatic.server.push_metrics_interval = ReadableDuration::secs(60);
        CommandLineOverrides::default().apply(&mut programmatic);
        assert_eq!(
            programmatic.server.push_metrics_interval,
            ReadableDuration::secs(60)
        );
    }

    #[test]
    fn test_shared_normalization_does_not_register_memory_threshold() {
        let _guard = MEMORY_USAGE_THROTTLING_LEVEL_GUARD.lock().unwrap();
        let before = memory_usage_throttling_level();
        let (mut config, dir) = TikvConfig::with_tmp().unwrap();
        config.storage.data_dir = dir.path().join("not-created").display().to_string();
        normalize_and_validate_config(&mut config).unwrap();
        assert_eq!(memory_usage_throttling_level(), before);
        assert!(!dir.path().join("not-created").exists());
        assert!(!dir.path().join("last_tikv.toml").exists());
    }

    #[test]
    fn test_startup_rejects_store_heartbeat_interval_below_one_millisecond() {
        for (interval, accepted) in [("0s", false), ("999us", false), ("1ms", true)] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "setup::tests::test_startup_store_heartbeat_interval_child",
                    "--nocapture",
                ])
                .env("CSE_STARTUP_STORE_HEARTBEAT_INTERVAL_TEST", interval)
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.success(), accepted, "{interval}: {stderr}");
            // The message also names the source location of the check.
            assert_eq!(
                stderr.contains("invalid configuration: ")
                    && stderr.contains(
                        "raftstore.pd-store-heartbeat-tick-interval must be at least 1ms"
                    ),
                !accepted,
                "{interval}: {stderr}"
            );
        }
    }

    #[test]
    fn test_startup_store_heartbeat_interval_child() {
        let Ok(interval) = std::env::var("CSE_STARTUP_STORE_HEARTBEAT_INTERVAL_TEST") else {
            return;
        };

        // A fatal startup error prints to stderr and clears the global logger,
        // so it needs its own process.
        let (tmp_config, dir) = TikvConfig::with_tmp().unwrap();
        let path = dir.path().join("tikv.toml");
        let contents = format!(
            "[storage]\ndata-dir = {:?}\n[raftstore]\npd-store-heartbeat-tick-interval = '{interval}'\n",
            tmp_config.storage.data_dir
        );
        std::fs::write(&path, contents).unwrap();
        let mut config = TikvConfig::from_file(&path, None).unwrap();
        validate_and_persist_config(&mut config, false);
    }

    #[test]
    fn test_startup_publishes_only_current_compression_metrics() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "setup::tests::test_startup_compression_metrics_child",
                "--nocapture",
            ])
            .env("CSE_STARTUP_COMPRESSION_METRICS_TEST", "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child failed: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn test_startup_compression_metrics_child() {
        use tikv::server::{
            config::GrpcCompressionType,
            metrics::{GRPC_COMPRESSION_TYPE_FOR_MSG, GRPC_COMPRESSION_TYPE_FOR_RAFT},
        };

        if std::env::var_os("CSE_STARTUP_COMPRESSION_METRICS_TEST").is_none() {
            return;
        }

        // Isolate process-wide gauges from concurrent startup tests.
        GRPC_COMPRESSION_TYPE_FOR_MSG.set(123);
        GRPC_COMPRESSION_TYPE_FOR_RAFT.set(124);
        let (mut previous, _dir) = TikvConfig::with_tmp().unwrap();
        previous.server.grpc_compression_type = GrpcCompressionType::Deflate;
        previous.server.raft_client_grpc_compression_type = GrpcCompressionType::Gzip;
        normalize_and_validate_config(&mut previous).unwrap();
        assert_eq!(GRPC_COMPRESSION_TYPE_FOR_MSG.get(), 123);
        assert_eq!(GRPC_COMPRESSION_TYPE_FOR_RAFT.get(), 124);
        persist_config(&previous).unwrap();

        // A failure after server validation must not publish candidate settings.
        let mut invalid = previous.clone();
        invalid.memory_usage_limit = Some(ReadableSize(u64::MAX));
        invalid.validate().unwrap_err();
        assert_eq!(GRPC_COMPRESSION_TYPE_FOR_MSG.get(), 123);
        assert_eq!(GRPC_COMPRESSION_TYPE_FOR_RAFT.get(), 124);

        // Startup must publish the current settings, not last_tikv.toml's.
        let mut current = previous.clone();
        current.server.grpc_compression_type = GrpcCompressionType::Gzip;
        current.server.raft_client_grpc_compression_type = GrpcCompressionType::None;
        validate_and_persist_config(&mut current, false);
        let expected_msg = current.server.grpc_compression_type as i64;
        let expected_raft = current.server.raft_client_grpc_compression_type as i64;
        assert_eq!(GRPC_COMPRESSION_TYPE_FOR_MSG.get(), expected_msg);
        assert_eq!(GRPC_COMPRESSION_TYPE_FOR_RAFT.get(), expected_raft);

        // Neither compatibility-check path may overwrite the active metrics.
        check_critical_config(&current).unwrap();
        tikv::config::check_critical_config_for_reload(&current).unwrap();
        assert_eq!(GRPC_COMPRESSION_TYPE_FOR_MSG.get(), expected_msg);
        assert_eq!(GRPC_COMPRESSION_TYPE_FOR_RAFT.get(), expected_raft);
    }

    lazy_static! {
        static ref MEMORY_USAGE_THROTTLING_LEVEL_GUARD: Mutex<()> = Mutex::new(());
    }

    struct MemoryUsageThrottlingLevelResetGuard {
        throttling_level: u64,
    }

    #[test]
    fn test_probe_advertise_addr() {
        assert!(matches!(
            probe_advertise_addr("127.0.0.1:20160"),
            AdvertiseAddrProbe::Loopback(_)
        ));
        assert!(matches!(
            probe_advertise_addr("[::1]:20160"),
            AdvertiseAddrProbe::Loopback(_)
        ));
        assert!(matches!(
            probe_advertise_addr("[::ffff:127.0.0.1]:20160"),
            AdvertiseAddrProbe::Loopback(_)
        ));
        assert_eq!(
            probe_advertise_addr("192.0.2.1:20160"),
            AdvertiseAddrProbe::Resolved
        );
        let numeric = probe_advertise_addr_with_resolver(
            "192.0.2.1:20160",
            Duration::ZERO,
            |_| -> io::Result<Vec<SocketAddr>> {
                panic!("numeric addresses must not invoke the resolver")
            },
        );
        assert_eq!(numeric, AdvertiseAddrProbe::Resolved);

        let resolved = probe_advertise_addr_with_resolver(
            "store.example.com:20160",
            Duration::from_secs(1),
            |_| Ok(vec!["192.0.2.1:20160".parse().unwrap()]),
        );
        assert_eq!(resolved, AdvertiseAddrProbe::Resolved);

        assert!(matches!(
            probe_advertise_addr_with_resolver(
                "unresolvable.invalid:20160",
                Duration::from_secs(1),
                |_| Err(io::Error::other("injected resolution failure")),
            ),
            AdvertiseAddrProbe::Unresolved(_)
        ));
    }

    #[test]
    fn test_probe_advertise_addr_timeout() {
        let result = probe_advertise_addr_with_resolver(
            "slow.example.com:20160",
            Duration::from_millis(10),
            |_| {
                thread::sleep(Duration::from_millis(100));
                Ok(vec!["192.0.2.1:20160".parse().unwrap()])
            },
        );
        assert_eq!(result, AdvertiseAddrProbe::TimedOut);
    }

    #[test]
    fn test_report_advertise_addr_probe_failures() {
        let labels = [
            ["store", "loopback"],
            ["store", "unresolved"],
            ["store", "timeout"],
            ["status", "loopback"],
            ["status", "unresolved"],
            ["status", "timeout"],
        ];
        let before = labels.map(|labels| {
            ADVERTISE_ADDR_PROBE_FAILURE_COUNTER
                .with_label_values(&labels)
                .get()
        });

        let mut status_disabled = TikvConfig::default();
        status_disabled.server.advertise_addr = "192.0.2.1:20160".to_owned();
        status_disabled.server.advertise_status_addr.clear();
        report_advertise_addr_probe_failures(&status_disabled);
        for (labels, before) in labels.iter().zip(before) {
            if labels[0] == "status" {
                assert_eq!(
                    ADVERTISE_ADDR_PROBE_FAILURE_COUNTER
                        .with_label_values(labels)
                        .get(),
                    before
                );
            }
        }

        let mut loopback = TikvConfig::default();
        loopback.server.advertise_addr = "127.0.0.1:20160".to_owned();
        loopback.server.advertise_status_addr = "[::ffff:127.0.0.1]:20180".to_owned();
        report_advertise_addr_probe_failures(&loopback);

        let mut unresolved = TikvConfig::default();
        unresolved.server.advertise_addr = "invalid-store-address".to_owned();
        unresolved.server.advertise_status_addr = "invalid-status-address".to_owned();
        report_advertise_addr_probe_failures(&unresolved);

        report_advertise_addr_probe_result(
            "store",
            "slow-store.example.com:20160",
            AdvertiseAddrProbe::TimedOut,
        );
        report_advertise_addr_probe_result(
            "status",
            "slow-status.example.com:20180",
            AdvertiseAddrProbe::TimedOut,
        );

        for (labels, before) in labels.iter().zip(before) {
            assert!(
                ADVERTISE_ADDR_PROBE_FAILURE_COUNTER
                    .with_label_values(labels)
                    .get()
                    > before
            );
        }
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
    fn test_zero_memory_usage_limit_uses_default_throttling_level() {
        assert_eq!(
            configured_memory_usage_throttling_level(Some(ReadableSize(0))),
            configured_memory_usage_throttling_level(None)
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
