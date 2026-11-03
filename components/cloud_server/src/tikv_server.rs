// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
//! This module startups all the components of a TiKV server.
//!
//! It is responsible for reading from configs, starting up the various server
//! components, and handling errors (mostly by aborting and reporting to the
//! user).
//!
//! The entry point is `run_tikv`.
//!
//! Components are often used to initialize other components, and/or must be
//! explicitly stopped. We keep these components in the `TiKVServer` struct.

use std::{
    cell::RefCell,
    collections::HashMap,
    convert::TryInto,
    env, fmt,
    fs::{self, File},
    net::SocketAddr,
    ops::AddAssign,
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Mutex, Once, mpsc::sync_channel},
    thread,
};

use api_version::{KvFormat, dispatch_api_version};
use cloud_encryption::MasterKey;
use concurrency_manager::{ConcurrencyManager, LIMIT_VALID_TIME_MULTIPLIER, PdClientToTsoProvider};
use engine_traits::{CF_DEFAULT, CF_WRITE};
use file_system::{
    BytesFetcher, IoRateLimitMode, IoRateLimiter, MetricsManager as IoMetricsManager,
};
use fs2::FileExt;
use futures::executor::block_on;
use grpcio::{EnvBuilder, Environment};
use health_controller::HealthController;
use kvengine::{
    IoContext, KvEngineConfig,
    config_manager::KvEngineConfigManager,
    dfs::Dfs,
    ia::util::IaConfig,
    limiter::{LimiterOptions, StoreLimiter},
};
use kvproto::{
    brpb::create_backup, cdcpb::create_change_data, deadlock::create_deadlock,
    diagnosticspb_grpc::create_diagnostics, import_sstpb_grpc::create_import_sst,
    raft_serverpb::StoreIdent, resource_usage_agent::create_resource_metering_pub_sub,
};
use memory_profile::{AUTO_DUMP_METRIC_COMPONENT_CLOUD_SERVER, spawn_auto_dump_observer};
use overload_protector::{OverloadConfigManager, OverloadProtector, OverloadProtectorWorker};
use pd_client::{
    INVALID_ID, PdClient, RpcClient,
    keyspace::init_keyspace_manager,
    metrics::{init_keyspace_size_metric, init_store_size_metric, store_size_gauge_vec},
    pd_control::PdControl,
};
use prometheus::labels;
use protobuf::Message;
#[cfg(feature = "testexport")]
use raftstore::store::TxnExt;
use raftstore::{RegionInfoAccessor, coprocessor::CoprocessorHost, store::SplitConfigManager};
use resource_control::{
    CpuThrottleManager, CpuType, ProcessCpuCollector, ReadLimiter, ReadSubscriber,
    ResourceController, ResourceEvent, ResourceSubscriber, ResourceType,
    TARGET_TRANSFER_LEADER_ADMISSION_PRESSURE, TargetTransferLeaderLimiter, TotalCpuSubscriber,
};
use rfengine::{RfEngine, STORE_IDENT_KEY};
#[cfg(feature = "testexport")]
use rfstore::store::Transport;
use rfstore::{
    CdcRaftRouter, RaftRouter,
    store::{
        AutoSplitController, BlackList, CheckLeaderRunner, ColdRegionPolicy, Engines,
        LeaderTransferAdmission, LocalReader, MetaChangeListener, PENDING_MSG_CAP, PdIdAllocator,
        RaftBatchSystem, ResolveTxnFileLocksTask, StoreMeta, StoreMsg, TxnFileLockResolveLimiter,
        TxnFileLockResolveScheduler, load_raft_engine_meta,
        memory::MEMTRACE_ROOT as MEMTRACE_RFSTORE,
    },
};
use security::SecurityManager;
use sst_importer::SstImporter;
use tikv::{
    config::{ConfigController, LogConfigManager, MemoryConfigManager, TikvConfig},
    coprocessor,
    read_pool::{ReadPoolConfigManager, build_tokio_pool, build_yatp_read_pool},
    server::{
        CPU_CORES_QUOTA_GAUGE, DEFAULT_CLUSTER_ID, MEMORY_LIMIT_GAUGE,
        config::{Config as ServerConfig, ServerConfigManager},
        lock_manager::LockManager,
    },
    storage::{
        SCHED_WRITE_FLOW_GAUGE,
        config_manager::StorageConfigManager,
        txn::{
            flow_controller::{CLOUD_MIN_THROTTLE_SPEED, FlowController},
            scheduler::{PendingWriteBytes, SchedulerPool},
        },
    },
    tikv_build_version,
};
#[cfg(feature = "testexport")]
use tikv_util::worker::Scheduler;
use tikv_util::{
    PANIC_REGION_FILE_PREFIX, check_environment_variables,
    config::{ReadableDuration, ReadableSize, VersionTrack, ensure_dir_exist},
    get_panic_region_count,
    memory::MemoryQuota,
    mpsc,
    quota_limiter::{QuotaLimitConfigManager, QuotaLimiter},
    sys::{
        SysQuota, memory_usage_reaches_high_water, register_memory_usage_high_water,
        thread::{GRPC_SERVER_THREAD, StdThreadBuildWrapper, ThreadBuildWrapper},
    },
    thread_group::GroupProperties,
    time::{Duration, Instant, Monitor},
    worker::{Builder as WorkerBuilder, LazyWorker, Worker},
};
use tokio::runtime::Builder;

use crate::{
    memory::MemoryTraceManager,
    node::*,
    raftkv::*,
    resolve,
    server::Server,
    service::{DiagnosticsService, ImportSstService},
    setup::{
        initial_logger, initial_metric, report_advertise_addr_probe_failures,
        validate_and_persist_config,
    },
    status_server::StatusServer,
    transport::ServerTransport,
    txn_file_lock_resolver::TxnFileLockResolverRunner,
};

const RESERVED_OPEN_FDS: u64 = 1000;
const LEGACY_DEFAULT_DB_OPEN_FDS: u64 = 40960;
const MIN_OPEN_FDS: u64 =
    RESERVED_OPEN_FDS + LEGACY_DEFAULT_DB_OPEN_FDS + LEGACY_DEFAULT_DB_OPEN_FDS;

const DEFAULT_METRICS_FLUSH_INTERVAL: Duration = Duration::from_millis(10_000);
const DEFAULT_CGROUP_MONITOR_INTERVAL: Duration = Duration::from_secs(10);

const ZSTD_COMPRESSION_LEVEL_FOR_LOCAL: &str = "3";

const PD_WORKER_PENDING_CAPACITY: usize = 40960;
// Keep queue small so fresh region tasks win over buffering stale ones and
// delayed resolve attempts.
const TXN_FILE_LOCK_RESOLVE_WORKER_PENDING_CAPACITY: usize = 64;

const PD_CLIENT_RETRY_COUNT: usize = 10;
const ENV_K8S_HOST: &str = "KUBERNETES_SERVICE_HOST";
const K8S_MIN_DISK_CAPACITY: u64 = ReadableSize::gb(50).0;

const BLACKLIST_KEYSPACE_FILE: &str = "blacklist_keyspace.json";
const WHITELIST_KEYSPACE_FILE: &str = "whitelist_keyspace.json";

// These are existing Store-wide guards. They can veto a new transfer between
// execution samples without inventing a workload-specific backlog threshold.
#[derive(Clone)]
struct StoreReadWritePressure {
    read_pool: tikv::read_pool::ReadPoolHandle,
    flow_controller: Arc<FlowController>,
    pending_write_bytes: PendingWriteBytes,
}

impl StoreReadWritePressure {
    fn signals(&self) -> [bool; 4] {
        [
            self.pending_write_bytes.is_full(),
            self.read_pool.has_store_pressure(),
            self.flow_controller.enabled() && !self.flow_controller.is_unlimited(0),
            memory_usage_reaches_high_water(&mut 0),
        ]
    }

    fn reason(&self) -> Option<&'static str> {
        leader_transfer_pressure_reason(
            ["scheduler", "read_pool", "flow", "memory"]
                .iter()
                .copied()
                .zip(self.signals()),
        )
    }
}

// The limiter owns both pacing and probes; these live guards only provide an
// immediate pressure observation before the ordinary pre-transfer ACK.
struct StorageLeaderTransferAdmission {
    limiter: TargetTransferLeaderLimiter,
    pressure: StoreReadWritePressure,
}

impl LeaderTransferAdmission for StorageLeaderTransferAdmission {
    fn reject_reason(&self) -> Option<&'static str> {
        let allowed = match self.pressure.reason() {
            Some(reason) => self.limiter.allow_when_pressured(reason),
            None => self.limiter.allow(),
        };
        (!allowed).then_some("leader transfer paced by target admission")
    }
}

fn leader_transfer_pressure_reason(
    signals: impl IntoIterator<Item = (&'static str, bool)>,
) -> Option<&'static str> {
    signals
        .into_iter()
        .filter(|(_, pressured)| *pressured)
        .fold(None, |reason, (name, _)| {
            Some(if reason.is_some() { "multiple" } else { name })
        })
}

// Normalize execution by worker capacity, not by workload-dependent queue
// latency. Discard intervals spanning a resize because their capacity is not
// constant.
fn pool_utilization(
    current: (f64, usize),
    previous: &mut (Instant, f64, usize),
    now: Instant,
) -> Option<f64> {
    let elapsed = now.saturating_duration_since(previous.0).as_secs_f64();
    let execution = current.0 - previous.1;
    let same_size = current.1 == previous.2;
    *previous = (now, current.0, current.1);
    (same_size && current.1 != 0 && elapsed > 0.0 && execution.is_finite() && execution >= 0.0)
        .then_some(execution / (elapsed * current.1 as f64))
}

// Return the tightest resource headroom alongside the limiting signal. Valid
// pressure takes priority over missing observations from other resources.
fn publish_leader_transfer_pressure(
    utilization: [Option<f64>; 3],
    store_pressure: [bool; 4],
    threshold: f64,
) -> (Option<&'static str>, f64) {
    let utilization = utilization.map(|ratio| ratio.filter(|v| v.is_finite() && *v >= 0.0));
    let [scheduler, read_pool, cpu] = utilization;
    let [write_full, read_limited, flow_limited, memory_limited] = store_pressure;
    let signals = [
        write_full || scheduler.is_some_and(|v| v >= threshold),
        read_limited || read_pool.is_some_and(|v| v >= threshold),
        flow_limited,
        cpu.is_some_and(|v| v >= threshold),
        memory_limited,
    ];
    let signals = ["scheduler", "read_pool", "flow", "cpu", "memory"]
        .iter()
        .copied()
        .zip(signals);
    for (name, pressured) in signals.clone() {
        TARGET_TRANSFER_LEADER_ADMISSION_PRESSURE
            .with_label_values(&[name])
            .set(i64::from(pressured));
    }
    let reason = leader_transfer_pressure_reason(signals);
    let samples_known = utilization.iter().all(Option::is_some);
    let busiest = utilization.iter().flatten().copied().fold(0.0, f64::max);
    (
        reason.or_else(|| (!samples_known).then_some("unknown")),
        (1.0 - busiest / threshold).clamp(0.0, 1.0),
    )
}

struct LeaderTransferSampler {
    scheduler: SchedulerPool,
    scheduler_execution_stats: (Instant, f64, usize),
    pressure: StoreReadWritePressure,
    read_pool_execution_stats: (Instant, f64, usize),
    process_execution_stats: (Instant, f64, usize),
    cpu_pressure_threshold: f64,
    transfer_limiter: TargetTransferLeaderLimiter,
}

impl ResourceSubscriber for LeaderTransferSampler {
    fn on_event(&mut self, event: &ResourceEvent) {
        match event {
            ResourceEvent::Tick => {
                let now = Instant::now();
                let interval = self.transfer_limiter.sampling_interval();
                // Queued ticks must not split one worker sampling window or
                // refresh the controller before another full sample exists.
                if now.saturating_duration_since(self.read_pool_execution_stats.0) < interval {
                    return;
                }
                // Read the process counter here, so queued resource events cannot
                // refresh an old observation or compress its sampling interval.
                let cpu_elapsed = now.saturating_duration_since(self.process_execution_stats.0);
                let cpu_usage = ProcessCpuCollector::new()
                    .collect_cpu_time()
                    .and_then(|cpu| {
                        pool_utilization((cpu, 1), &mut self.process_execution_stats, now)
                            .filter(|_| cpu_elapsed <= interval.saturating_mul(2))
                            .map(|usage| usage / SysQuota::cpu_cores_quota().max(1.0))
                    });
                let read_usage = pool_utilization(
                    self.pressure.read_pool.execution_stats(),
                    &mut self.read_pool_execution_stats,
                    now,
                );
                let scheduler_usage = match self.scheduler {
                    SchedulerPool::Separated(_) => pool_utilization(
                        self.scheduler.execution_stats(),
                        &mut self.scheduler_execution_stats,
                        now,
                    ),
                    SchedulerPool::Merged(_) => Some(0.0),
                };
                let (reason, headroom) = publish_leader_transfer_pressure(
                    [scheduler_usage, read_usage, cpu_usage],
                    self.pressure.signals(),
                    self.cpu_pressure_threshold,
                );
                self.transfer_limiter.observe_pressure(reason, headroom);
            }
            ResourceEvent::UpdateConfig(config) => {
                self.cpu_pressure_threshold = config.severity_threshold_exhausted;
                self.transfer_limiter.update_config(config);
            }
            _ => {}
        }
    }
}
pub type CloudServerTransport = ServerTransport<RaftRouter, resolve::PdStoreAddrResolver>;

/// Startup-fixed compatibility runtime for admission mechanisms that predate
/// read-pool keyspace fairness.
///
/// Keeping the objects optional is intentional: with fairness enabled there
/// is no worker, config manager, or request-path object that an online legacy
/// config update could reactivate.
struct LegacyAdmissionRuntime {
    storage_quota_limiter: Option<Arc<QuotaLimiter>>,
    coprocessor_quota_limiter: Option<Arc<QuotaLimiter>>,
    overload_protector: Option<OverloadProtector>,
}

impl LegacyAdmissionRuntime {
    fn new(config: &TikvConfig) -> Self {
        if config.readpool.unified.keyspace_fairness.enabled {
            let quota = &config.quota;
            if quota.foreground_cpu_time > 0
                || quota.foreground_write_bandwidth.0 > 0
                || quota.foreground_read_bandwidth.0 > 0
                || quota.background_cpu_time > 0
                || quota.background_write_bandwidth.0 > 0
                || quota.background_read_bandwidth.0 > 0
                || quota.enable_auto_tune
            {
                warn!(
                    "legacy quota configuration is ignored while read-pool keyspace fairness is enabled"
                );
            }
            if config.overload.enable {
                warn!(
                    "legacy overload protection is ignored while read-pool keyspace fairness is enabled"
                );
            }
            return Self {
                storage_quota_limiter: None,
                coprocessor_quota_limiter: None,
                overload_protector: None,
            };
        }

        let quota = &config.quota;
        let storage_quota_limiter = Arc::new(QuotaLimiter::new(
            quota.foreground_cpu_time,
            quota.foreground_write_bandwidth,
            quota.foreground_read_bandwidth,
            quota.background_cpu_time,
            quota.background_write_bandwidth,
            quota.background_read_bandwidth,
            quota.max_delay_duration,
            quota.enable_auto_tune,
        ));

        // Preserve the historical split: storage uses the configured limiter,
        // while coprocessor DAG/analyze uses its own default (inert) limiter.
        let coprocessor_quota_limiter = Arc::new(QuotaLimiter::default());

        let mut overload_worker = OverloadProtectorWorker::new(config.overload.clone());
        let overload_protector = overload_worker.get_protector();
        std::thread::Builder::new()
            .name("overload-protect-worker".into())
            .spawn_wrapper(move || overload_worker.run())
            .unwrap();

        Self {
            storage_quota_limiter: Some(storage_quota_limiter),
            coprocessor_quota_limiter: Some(coprocessor_quota_limiter),
            overload_protector: Some(overload_protector),
        }
    }

    fn quota_config_manager(&self) -> Option<QuotaLimitConfigManager> {
        self.storage_quota_limiter
            .as_ref()
            .map(|limiter| QuotaLimitConfigManager::new(limiter.clone()))
    }

    fn overload_config_manager(&self, config: &TikvConfig) -> Option<OverloadConfigManager> {
        self.overload_protector
            .as_ref()
            .map(|protector| OverloadConfigManager::new(protector.clone(), config.overload.clone()))
    }

    fn stop(&self) {
        if let Some(protector) = &self.overload_protector {
            protector.stop();
        }
    }
}

#[derive(Default)]
#[cfg(feature = "testexport")]
/// A set of hooks for tweaking TikvServer during testing.
pub struct TestExport {
    // These hooks may be set before `run`.
    pub on_cdc_creation: Option<Box<dyn FnOnce(CdcCreationContext<'_>)>>,
    /// Override the Store-level leader-transfer admission source.
    pub leader_transfer_admission: Option<Arc<dyn LeaderTransferAdmission>>,
    // Override the transport used for server cluster.
    pub override_transport: Option<Box<dyn FnOnce(CloudServerTransport) -> Box<dyn Transport>>>,
}

#[cfg(feature = "testexport")]
pub struct CdcCreationContext<'a> {
    pub endpoint: &'a mut cdc::Endpoint<CdcRaftRouter<RaftRouter>, StoreMeta>,
    pub scheduler: &'a Scheduler<cdc::Task>,
    pub observer: &'a cdc::CdcObserver,
}

/// A complete TiKV server.
pub struct TikvServer {
    config: TikvConfig,
    cfg_controller: Option<ConfigController>,
    security_mgr: Arc<SecurityManager>,
    pd_client: Arc<dyn PdClient>,
    system: Option<RaftBatchSystem>,
    router: RaftRouter,
    resolver: resolve::PdStoreAddrResolver,
    store_path: PathBuf,
    raw_engines: Engines,
    raft_kv: Option<RaftKv>,
    servers: Option<Servers>,
    region_info_accessor: RegionInfoAccessor,
    coprocessor_host: Option<CoprocessorHost>,
    to_stop: Vec<Box<dyn Stop>>,
    lock_files: Vec<File>,
    concurrency_manager: ConcurrencyManager,
    env: Arc<Environment>,
    // is Some when config.cdc.enable.
    check_leader_worker: Option<Worker>,
    background_worker: Worker,
    io_rate_limiter: Arc<IoRateLimiter>,
    flow_controller: Arc<FlowController>,
    resource_controller: ResourceController,
    legacy_admission: LegacyAdmissionRuntime,
    dfs: Arc<dyn Dfs>,
    #[cfg(feature = "testexport")]
    pub test_export: TestExport,
}

struct Servers {
    lock_mgr: LockManager,
    server: Server<RaftRouter, resolve::PdStoreAddrResolver>,
    node: Node,
    importer: Arc<SstImporter>,
    rsmeter_pubsub_service: resource_metering::PubSubService,
    cdc_scheduler: Option<tikv_util::worker::Scheduler<cdc::Task>>,
    cdc_memory_quota: Arc<MemoryQuota>,
}

#[cfg(feature = "testexport")]
impl TikvServer {
    pub fn mut_system(&mut self) -> &mut RaftBatchSystem {
        self.system.as_mut().unwrap()
    }

    /// Returns the TxnExt for the given region.
    /// Used for testing in-memory pessimistic locks.
    pub fn get_txn_ext(&self, region_id: u64) -> Option<std::sync::Arc<TxnExt>> {
        self.raft_kv.as_ref()?.get_txn_ext(region_id)
    }
}

impl TikvServer {
    pub fn new(mut config: TikvConfig) -> TikvServer {
        let (security_mgr, env, pd, dfs) = Self::prepare(&mut config);
        Self::setup(config, security_mgr, env, pd, dfs)
    }

    #[allow(clippy::type_complexity)]
    pub fn prepare(
        config: &mut TikvConfig,
    ) -> (
        Arc<SecurityManager>,
        Arc<Environment>,
        Arc<dyn PdClient>,
        Arc<dyn Dfs>,
    ) {
        // Sets the global logger ASAP.
        // It is okay to use the config w/o `validate()`,
        // because `initial_logger()` handles various conditions.
        initial_logger(config);

        // Print version information.
        let build_timestamp = option_env!("TIKV_BUILD_TIME");
        tikv::log_tikv_info("TiKV", build_timestamp);

        // Print resource quota.
        SysQuota::log_quota();
        CPU_CORES_QUOTA_GAUGE.set(SysQuota::cpu_cores_quota());

        // Do some prepare works before start.
        pre_start();

        let _m = Monitor::default();
        tikv_util::thread_group::set_properties(Some(GroupProperties::default()));
        // It is okay use pd config and security config before `init_config`,
        // because these configs must be provided by command line, and only
        // used during startup process.
        let security_mgr = Arc::new(
            SecurityManager::new(&config.security)
                .unwrap_or_else(|e| fatal!("failed to create security manager: {}", e)),
        );
        let props = tikv_util::thread_group::current_properties();
        let env = Arc::new(
            EnvBuilder::new()
                .cq_count(config.server.grpc_concurrency)
                .name_prefix(thd_name!(GRPC_SERVER_THREAD))
                .after_start(move || {
                    tikv_util::thread_group::set_properties(props.clone());
                    // SAFETY: we will call `remove_thread_memory_accessor` at before_stop.
                    unsafe {
                        tikv_alloc::add_thread_memory_accessor();
                    };
                    tikv_alloc::thread_allocate_exclusive_arena().unwrap();
                })
                .before_stop(|| {
                    tikv_alloc::remove_thread_memory_accessor();
                })
                .build(),
        );
        let pd_client =
            TikvServer::connect_to_pd_cluster(config, env.clone(), Arc::clone(&security_mgr));

        config.dfs.override_from_env();
        config.security.override_from_env();

        // If zstd_compression_level is not set, set it to default value
        if config.dfs.zstd_compression_level.is_empty() {
            config.dfs.zstd_compression_level = ZSTD_COMPRESSION_LEVEL_FOR_LOCAL.to_string();
        }

        let dfs_conf = &config.dfs;
        let dfs: Arc<dyn Dfs> = match dfs_conf.backend.to_ascii_lowercase().as_str() {
            "azure" => kvengine::dfs::new_dfs_from_config(dfs_conf.clone()),
            _ => {
                if dfs_conf.s3_bucket.is_empty() && dfs_conf.s3_endpoint.is_empty() {
                    info!("disable IA because builtin DFS is used");
                    config.kvengine.ia = IaConfig::disabled();
                    let builtin_dfs = builtin_dfs::BuiltinDfs::new(pd_client.clone());
                    Arc::new(builtin_dfs)
                } else if dfs_conf.s3_endpoint == "memory" {
                    Arc::new(kvengine::dfs::InMemFs::new())
                } else {
                    kvengine::dfs::new_dfs_from_config(dfs_conf.clone())
                }
            }
        };

        (security_mgr, env, pd_client, dfs)
    }

    pub fn setup(
        config: TikvConfig,
        security_mgr: Arc<SecurityManager>,
        env: Arc<Environment>,
        pd_client: Arc<dyn PdClient>,
        dfs: Arc<dyn Dfs>,
    ) -> TikvServer {
        // Initialize and check config
        let cfg_controller = Self::init_config(config);
        let mut config = cfg_controller.get_current();
        report_advertise_addr_probe_failures(&config);
        let (flow_controller, store_limiter) = Self::init_flow_control(&config);
        let io_rate_limiter = Arc::new(IoRateLimiter::new(
            IoRateLimitMode::WriteOnly,
            config.storage.io_rate_limit.strict,
            true,
        ));
        io_rate_limiter
            .set_io_rate_limit(config.storage.io_rate_limit.max_bytes_per_sec.0 as usize);
        let master_key = dfs
            .get_runtime()
            .block_on(config.security.new_master_key())
            .unwrap_or_else(|e| fatal!("failed to decrypt master key: {}", e));
        let engine_init_instant = std::time::Instant::now();
        let raw_engines = Self::init_raw_engines(
            pd_client.clone(),
            &config,
            dfs.clone(),
            io_rate_limiter.clone(),
            store_limiter,
            master_key,
            security_mgr.clone(),
        );
        if config.raft_store.cold_region.policy != ColdRegionPolicy::Disabled {
            let max_leader_lease = config.raft_store.raft_store_max_leader_lease.0;
            let delay = max_leader_lease.saturating_sub(engine_init_instant.elapsed());
            if !delay.is_zero() {
                info!("wait for pre-restart leader leases before creating peers";
                    "wait_ms" => delay.as_millis() as u64);
                std::thread::sleep(delay);
            }
        }

        let store_path = Path::new(&config.storage.data_dir).to_owned();

        config
            .raft_store
            .validate(
                config.coprocessor.region_split_size,
                config.coprocessor.region_split_keys,
                config.coprocessor.enable_region_bucket,
                config.coprocessor.region_bucket_size,
            )
            .unwrap_or_else(|e| fatal!("failed to validate raftstore config {}", e));
        // Initialize raftstore channels.
        let conf = Arc::new(VersionTrack::new(config.raft_store.clone()));
        let system = rfstore::store::RaftBatchSystem::new(&raw_engines, conf);
        let router = system.router();

        let thread_count = config.server.background_thread_count;
        let background_worker = WorkerBuilder::new("background")
            .thread_count(thread_count)
            .create();

        let resolver =
            resolve::new_resolver(Arc::clone(&pd_client), &background_worker, router.clone());
        let mut coprocessor_host = Some(CoprocessorHost::default());
        let region_info_accessor = RegionInfoAccessor::new(coprocessor_host.as_mut().unwrap());

        // Initialize concurrency manager
        let mut latest_ts = None;
        for idx in 0..PD_CLIENT_RETRY_COUNT {
            match block_on(pd_client.get_tso()) {
                Ok(ts) => {
                    latest_ts = Some(ts);
                    break;
                }
                Err(e) => {
                    warn!(
                        "failed to get timestamp from PD, retry {} times, error: {}",
                        idx + 1,
                        e
                    );
                }
            }
            std::thread::sleep(Duration::from_secs(1));
        }
        if latest_ts.is_none() {
            panic!("failed to get timestamp from PD");
        }
        let concurrency_manager = ConcurrencyManager::new_with_config(
            latest_ts.unwrap(),
            (config.storage.max_ts.cache_sync_interval * LIMIT_VALID_TIME_MULTIPLIER).into(),
            config
                .storage
                .max_ts
                .action_on_invalid_update
                .as_str()
                .try_into()
                .unwrap(),
            Some(pd_client.clone().as_tso_provider()),
            config.storage.max_ts.max_drift.0,
            config.storage.check_backup_ts,
        );

        let mut resource_controller = Self::init_resource_controller(&config);
        let legacy_admission = LegacyAdmissionRuntime::new(&config);

        // Lock in storage-size metric schemas before anything can emit them;
        // pre-warm the keyspace cache only when emitting names.
        let use_keyspace_name = config.pd.report_store_size_with_keyspace_name;
        init_store_size_metric(use_keyspace_name);
        init_keyspace_size_metric(use_keyspace_name);
        let mut pd_config = config.pd.clone();
        if use_keyspace_name {
            pd_config.load_all_keyspaces_on_start = true;
        }
        init_keyspace_manager(pd_client.clone(), &pd_config);
        let mut to_stop: Vec<Box<dyn Stop>> = Vec::new();
        if config.resource_control.get_cpu_throttle_enabled()
            && (config.resource_control.cpu_throttle.enable_pd_service_limit
                || config.resource_control.cpu_throttle.tenant_max_cpu_ratio > 0.0)
        {
            if let Some(read_limiter) = resource_controller.get_read_limiter() {
                if let Some(manager) = read_limiter.get_cpu_throttle_manager() {
                    let fetcher = resource_control::ServiceLimitFetcher::start(
                        pd_client.clone(),
                        manager,
                        config.resource_control.to_cpu_throttle_config(),
                        config.pd.endpoints.clone(),
                    );
                    read_limiter.set_service_limit_fetcher(fetcher.clone());
                    to_stop.push(Box::new(fetcher));
                    info!(
                        "[CPU throttle] PD service_limit fetcher started";
                        "fetch_interval_ms" => config
                            .resource_control
                            .cpu_throttle
                            .pd_service_limit_fetch_interval
                            .as_millis(),
                        "override_config" => config.resource_control.cpu_throttle.pd_override_config,
                    );
                } else {
                    warn!("[CPU throttle] PD service_limit fetcher skipped (manager unavailable)");
                }
            } else {
                warn!("[CPU throttle] PD service_limit fetcher skipped (read limiter unavailable)");
            }
        }
        // Run check leader in a dedicate thread, because it is time sensitive
        // and crucial to TiCDC replication lag.
        let check_leader_worker = if config.cdc.enable {
            Some(WorkerBuilder::new("check-leader").thread_count(1).create())
        } else {
            None
        };

        info!("created tikv server");
        TikvServer {
            config,
            cfg_controller: Some(cfg_controller),
            security_mgr,
            pd_client,
            router,
            system: Some(system),
            resolver,
            store_path,
            raw_engines,
            raft_kv: None,
            servers: None,
            region_info_accessor,
            coprocessor_host,
            to_stop,
            lock_files: vec![],
            concurrency_manager,
            env,
            check_leader_worker,
            background_worker,
            io_rate_limiter,
            flow_controller: Arc::new(flow_controller),
            resource_controller,
            legacy_admission,
            dfs,

            #[cfg(feature = "testexport")]
            test_export: TestExport::default(),
        }
    }

    pub fn run(&mut self) {
        let memory_limit = self.config.memory_usage_limit.unwrap().0;
        let high_water = (self.config.memory_usage_high_water * memory_limit as f64) as u64;
        register_memory_usage_high_water(high_water);

        self.check_conflict_addr();
        self.init_fs();
        self.init_yatp();
        let store_meta = Arc::new(Mutex::new(StoreMeta::new(PENDING_MSG_CAP)));
        self.init_raftkv(&store_meta);

        let server_config = dispatch_api_version!(
            self.config.storage.api_version(),
            { self.init_servers::<API>(store_meta) },
            unreachable!("API V3 is not supported on the cloud-engine branch")
        );

        self.register_services();
        let fetcher = self.init_io_utility();
        self.init_metrics_flusher(fetcher);
        self.init_cgroup_monitor();
        self.run_server(server_config.clone());
        self.run_status_server(server_config);
        spawn_auto_dump_observer(
            AUTO_DUMP_METRIC_COMPONENT_CLOUD_SERVER,
            self.config.memory_profile_auto_dump.clone(),
            self.dfs.clone(),
        );
        if !self.config.server.push_metrics_addr.is_empty()
            && !self.config.server.push_metrics_interval.is_zero()
        {
            self.run_prometheus_push();
        }
        self.resource_controller.run();
    }

    fn run_prometheus_push(&mut self) {
        let interval = self.config.server.push_metrics_interval;
        let push_addr = self.config.server.push_metrics_addr.clone();
        let pod_name = std::env::var("HOSTNAME").unwrap_or("".to_owned());
        if pod_name.is_empty() {
            warn!("failed to get pod name, metrics push will be disabled");
            return;
        }
        thread::spawn(move || {
            info!("start to push metrics to prometheus");
            loop {
                thread::sleep(interval.0);
                let res = prometheus::push_collector(
                    "tikv-server",
                    labels! {"pod".to_owned() => pod_name.clone(), "container".to_owned() => "tikv".to_owned()},
                    &push_addr,
                    vec![Box::new(store_size_gauge_vec().clone())
                        as Box<dyn prometheus::core::Collector>],
                    None,
                );
                if let Err(e) = res {
                    error!("failed to push metrics to prometheus: {}", e);
                }
            }
        });
    }

    /// Initialize and check the config
    ///
    /// Warnings are logged and fatal errors exist.
    /// This method is also used by cse-ctl for cluster restore.
    ///
    /// #  Fatal errors
    ///
    /// - If `dynamic config` feature is enabled and failed to register config
    ///   to PD
    /// - If some critical configs (like data dir) are differrent from last run
    /// - If the config can't pass `validate()`
    /// - If the open file descriptor limit cannot cover descriptors reserved by
    ///   the server.
    pub fn init_config(mut config: TikvConfig) -> ConfigController {
        validate_and_persist_config(&mut config, true);

        ensure_dir_exist(&config.storage.data_dir).unwrap();
        ensure_dir_exist(&config.raft_store.raftdb_path).unwrap();

        check_system_config(&config);

        tikv_util::set_panic_hook(config.abort_on_panic, &config.storage.data_dir);

        // Init memory related settings.
        config.memory.init();

        info!(
            "using config";
            "config" => serde_json::to_string(&config).unwrap(),
        );
        if config.panic_when_unexpected_key_or_data {
            info!("panic-when-unexpected-key-or-data is on");
            tikv_util::set_panic_when_unexpected_key_or_data(true);
        }

        config.write_into_metrics();

        ConfigController::new(config)
    }

    fn connect_to_pd_cluster(
        config: &mut TikvConfig,
        env: Arc<Environment>,
        security_mgr: Arc<SecurityManager>,
    ) -> Arc<RpcClient> {
        let pd_client = Arc::new(
            RpcClient::new(&config.pd, Some(env), security_mgr)
                .unwrap_or_else(|e| fatal!("failed to create rpc client: {}", e)),
        );

        let cluster_id = pd_client
            .get_cluster_id()
            .unwrap_or_else(|e| fatal!("failed to get cluster id: {}", e));
        if cluster_id == DEFAULT_CLUSTER_ID {
            fatal!("cluster id can't be {}", DEFAULT_CLUSTER_ID);
        }
        config.server.cluster_id = cluster_id;
        info!(
            "connect to PD cluster";
            "cluster_id" => cluster_id
        );

        pd_client
    }

    fn check_conflict_addr(&mut self) {
        let cur_addr: SocketAddr = self
            .config
            .server
            .addr
            .parse()
            .expect("failed to parse into a socket address");
        let cur_ip = cur_addr.ip();
        let cur_port = cur_addr.port();
        let lock_dir = get_lock_dir();

        let search_base = env::temp_dir().join(lock_dir);
        std::fs::create_dir_all(&search_base)
            .unwrap_or_else(|_| panic!("create {} failed", search_base.display()));

        for entry in fs::read_dir(&search_base).unwrap().flatten() {
            if !entry.file_type().unwrap().is_file() {
                continue;
            }
            let file_path = entry.path();
            let file_name = file_path.file_name().unwrap().to_str().unwrap();
            if let Ok(addr) = file_name.replace('_', ":").parse::<SocketAddr>() {
                let ip = addr.ip();
                let port = addr.port();
                if cur_port == port
                    && (cur_ip == ip || cur_ip.is_unspecified() || ip.is_unspecified())
                {
                    let f = try_lock_conflict_addr(&file_path);
                    // The `unlock` is not necessary according to https://man7.org/linux/man-pages/man2/flock.2.html.
                    // But actually, without the `unlock` here, the `try_lock_conflict_addr` after
                    // the loop will occasionally fail.
                    // And the reason is unknown yet.
                    if let Err(e) = f.unlock() {
                        warn!("unlock failed: {:?}", e; "path" => file_path.display())
                    }
                }
            }
        }

        let cur_path = search_base.join(cur_addr.to_string().replace(':', "_"));
        let cur_file = try_lock_conflict_addr(cur_path);
        self.lock_files.push(cur_file);
    }

    fn init_fs(&mut self) {
        let lock_path = self.store_path.join(Path::new("LOCK"));

        let f = File::create(lock_path.as_path())
            .unwrap_or_else(|e| fatal!("failed to create lock at {}: {}", lock_path.display(), e));
        if f.try_lock_exclusive().is_err() {
            fatal!(
                "lock {} failed, maybe another instance is using this directory.",
                self.store_path.display()
            );
        }
        self.lock_files.push(f);

        if tikv_util::panic_mark_file_exists(&self.config.storage.data_dir) {
            fatal!(
                "panic_mark_file {} exists, there must be something wrong with the db. \
                     Do not remove the panic_mark_file and force the TiKV node to restart. \
                     Please contact TiKV maintainers to investigate the issue. \
                     If needed, use scale in and scale out to replace the TiKV node. \
                     https://docs.pingcap.com/tidb/stable/scale-tidb-using-tiup",
                tikv_util::panic_mark_file_path(&self.config.storage.data_dir).display()
            );
        }
    }

    fn init_yatp(&self) {
        static INIT: Once = Once::new();
        INIT.call_once(|| {
            yatp::metrics::set_namespace(Some("tikv"));
            prometheus::register(Box::new(yatp::metrics::MULTILEVEL_LEVEL0_CHANCE.clone()))
                .unwrap();
            prometheus::register(Box::new(yatp::metrics::MULTILEVEL_LEVEL_ELAPSED.clone()))
                .unwrap();
            prometheus::register(Box::new(yatp::metrics::TASK_WAIT_DURATION.clone())).unwrap();
            prometheus::register(Box::new(yatp::metrics::TASK_EXEC_DURATION.clone())).unwrap();
            prometheus::register(Box::new(yatp::metrics::TASK_POLL_DURATION.clone())).unwrap();
            prometheus::register(Box::new(yatp::metrics::TASK_EXEC_TIMES.clone())).unwrap();
        })
    }

    fn init_raftkv(&mut self, store_meta: &Arc<Mutex<StoreMeta>>) {
        info!("init raftkv");
        let raft_kv = RaftKv::new(
            LocalReader::new(
                self.raw_engines.kv.clone(),
                store_meta.lock().unwrap().readers.clone(),
                self.router.clone(),
            ),
            Some(self.region_info_accessor.clone()),
        );
        self.raft_kv = Some(raft_kv);
    }

    fn init_servers<F: KvFormat>(
        &mut self,
        store_meta: Arc<Mutex<StoreMeta>>,
    ) -> Arc<VersionTrack<ServerConfig>> {
        info!("init servers");

        let transfer_limiter = TargetTransferLeaderLimiter::new(
            self.config.resource_control.clone(),
            self.config.raft_store.raft_election_timeout(),
        );
        let cfg_controller = self.cfg_controller.as_mut().unwrap();

        if let Some(manager) = self.legacy_admission.quota_config_manager() {
            cfg_controller.register(tikv::config::Module::Quota, Box::new(manager));
        }
        cfg_controller.register(tikv::config::Module::Log, Box::new(LogConfigManager));
        cfg_controller.register(tikv::config::Module::Memory, Box::new(MemoryConfigManager));
        cfg_controller.register(
            tikv::config::Module::Rfengine,
            Box::new(rfengine::RfEngineConfigManager::new(
                self.raw_engines.raft.clone(),
            )),
        );

        let lock_mgr = LockManager::new(&self.config.pessimistic_txn);
        cfg_controller.register(
            tikv::config::Module::PessimisticTxn,
            Box::new(lock_mgr.config_manager()),
        );
        lock_mgr.register_detector_role_change_observer(self.coprocessor_host.as_mut().unwrap());

        let raft_kv = self.raft_kv.as_mut().unwrap();

        // register txn_extra_scheduler before raft_kv is used.
        // cdc_observer should be registered before raftstore start.
        let cdc_memory_quota = Arc::new(MemoryQuota::new(self.config.cdc.sink_memory_quota.0 as _));
        let cdc_comps = if self.config.cdc.enable {
            // Create cdc.
            let cdc_worker = Box::new(LazyWorker::new("cdc"));
            let cdc_scheduler = cdc_worker.scheduler();
            let txn_extra_scheduler =
                cdc::CdcTxnExtraScheduler::new(cdc_scheduler.clone(), cdc_memory_quota.clone());
            raft_kv.set_txn_extra_scheduler(Arc::new(txn_extra_scheduler));

            // Register cdc.
            let cdc_ob = cdc::CdcObserver::new(
                cdc_scheduler.clone(),
                cdc_memory_quota.clone(),
                self.raw_engines.kv.clone(),
            );
            cdc_ob.register_to(self.coprocessor_host.as_mut().unwrap());
            // Register cdc config manager.
            cfg_controller.register(
                tikv::config::Module::Cdc,
                Box::new(cdc::CdcConfigManager(cdc_worker.scheduler())),
            );

            Some((cdc_scheduler, cdc_ob, cdc_worker))
        } else {
            None
        };

        // Bound pending tasks to avoid unbounded memory growth when a large number of
        // regions start (e.g. leader elections + PD heartbeats) or PD is
        // slow/unavailable.
        //
        // This worker is used by raftstore to schedule `PdTask` (region heartbeat, role
        // change, max-ts sync, etc). Without a limit, tasks are queued in an unbounded
        // channel and can grow GBs in extreme cases.
        let pd_worker =
            LazyWorker::new_with_pending_capacity("pd-worker", PD_WORKER_PENDING_CAPACITY);
        let pd_sender = pd_worker.scheduler();
        let flow_reporter = rfstore::store::worker::FlowStatsReporter::new(pd_sender.clone());
        let flow_reporter_for_scheduler =
            rfstore::store::worker::FlowStatsReporter::new(pd_sender.clone());

        let mut txn_file_lock_resolve_worker = Box::new(
            LazyWorker::<ResolveTxnFileLocksTask>::new_with_pending_capacity(
                "txn-file-lock-resolve-worker",
                TXN_FILE_LOCK_RESOLVE_WORKER_PENDING_CAPACITY,
            ),
        );
        let txn_file_lock_resolve_limiter = TxnFileLockResolveLimiter::new(
            self.config
                .raft_store
                .txn_file_lock_active_resolve
                .concurrency,
        );
        let txn_file_lock_resolve_scheduler =
            TxnFileLockResolveScheduler::new(txn_file_lock_resolve_worker.scheduler());
        let txn_file_lock_resolver_runner = TxnFileLockResolverRunner::new(
            self.config.pd.endpoints.clone(),
            self.config.security.clone(),
            txn_file_lock_resolve_scheduler.clone(),
            txn_file_lock_resolve_limiter.clone(),
            TXN_FILE_LOCK_RESOLVE_WORKER_PENDING_CAPACITY,
        );
        assert!(txn_file_lock_resolve_worker.start(txn_file_lock_resolver_runner));
        self.to_stop.push(txn_file_lock_resolve_worker);

        let unified_pool_cfg = &self.config.readpool.unified;
        let read_limiter = self.resource_controller.get_read_limiter();
        let unified_read_pool = if unified_pool_cfg.use_tokio {
            build_tokio_pool(
                &self.config.readpool.unified,
                flow_reporter,
                raft_kv.clone(),
            )
        } else {
            build_yatp_read_pool(
                &self.config.readpool.unified,
                flow_reporter.clone(),
                raft_kv.clone(),
                read_limiter,
            )
        };
        let (unified_read_pool_scale_notifier, unified_read_pool_scale_receiver) = sync_channel(10);
        cfg_controller.register(
            tikv::config::Module::Readpool,
            Box::new(ReadPoolConfigManager::new(
                unified_read_pool.handle(),
                unified_read_pool_scale_notifier,
                &self.background_worker,
                self.config.readpool.unified.max_thread_count,
                self.config.readpool.unified.auto_adjust_pool_size,
            )),
        );

        // The `DebugService` and `DiagnosticsService` will share the same thread pool
        let props = tikv_util::thread_group::current_properties();
        let debug_thread_pool = Arc::new(
            Builder::new_multi_thread()
                .thread_name(thd_name!("debugger"))
                .worker_threads(1)
                .with_sys_and_custom_hooks(
                    move || {
                        tikv_util::thread_group::set_properties(props.clone());
                    },
                    || {},
                )
                .build()
                .unwrap(),
        );
        // Start resource metering.
        let (recorder_notifier, collector_reg_handle, resource_tag_factory, recorder_worker) =
            resource_metering::init_recorder(
                self.config.resource_metering.precision.as_millis(),
                self.config.resource_metering.enable_network_io_collection,
            );
        self.to_stop.push(recorder_worker);
        let (reporter_notifier, data_sink_reg_handle, reporter_worker) =
            resource_metering::init_reporter(
                self.config.resource_metering.clone(),
                collector_reg_handle.clone(),
            );
        self.to_stop.push(reporter_worker);
        let (address_change_notifier, single_target_worker) = resource_metering::init_single_target(
            self.config.resource_metering.receiver_address.clone(),
            self.env.clone(),
            data_sink_reg_handle.clone(),
        );
        self.to_stop.push(single_target_worker);
        let rsmeter_pubsub_service = resource_metering::PubSubService::new(data_sink_reg_handle);

        let cfg_manager = resource_metering::ConfigManager::new(
            self.config.resource_metering.clone(),
            recorder_notifier,
            reporter_notifier,
            address_change_notifier,
        );
        cfg_controller.register(
            tikv::config::Module::ResourceMetering,
            Box::new(cfg_manager),
        );

        if let Some(manager) = self.legacy_admission.overload_config_manager(&self.config) {
            cfg_controller.register(tikv::config::Module::Overload, Box::new(manager));
        }

        let resource_control_cfg_manager =
            resource_control::ConfigManager::new_with_legacy_read_limiter(
                self.resource_controller.publisher(),
                self.config.resource_control.clone(),
                !self.config.readpool.unified.keyspace_fairness.enabled,
            );
        cfg_controller.register(
            tikv::config::Module::ResourceControl,
            Box::new(resource_control_cfg_manager),
        );

        let health_controller = HealthController::new();
        let storage_read_pool_handle = unified_read_pool.handle();

        // Build scheduler pool based on configuration
        let mut scheduler_runtime = None;
        let scheduler_pool = if self.config.storage.use_separated_scheduler_pool {
            // Separated mode: build dedicated scheduler pool
            let pool = if self.config.storage.scheduler_use_tokio {
                let (pool, runtime) = tikv::storage::txn::sched_pool::SchedPool::new_tokio(
                    raft_kv.clone(),
                    self.config.storage.scheduler_worker_pool_size,
                    flow_reporter_for_scheduler,
                    self.pd_client.feature_gate().clone(),
                    "sched-tokio-pool",
                );
                scheduler_runtime = Some(runtime);
                pool
            } else {
                tikv::storage::txn::sched_pool::SchedPool::new_yatp(
                    raft_kv.clone(),
                    self.config.storage.scheduler_worker_pool_size,
                    flow_reporter_for_scheduler,
                    self.pd_client.feature_gate().clone(),
                    "sched-yatp-pool",
                    self.config.storage.scheduler_keyspace_fairness,
                    self.config.storage.scheduler_enable_yatp_keyspace_metrics,
                )
            };
            tikv::storage::txn::SchedulerPool::Separated(pool)
        } else {
            // Merged mode: reuse unified read pool
            tikv::storage::txn::SchedulerPool::Merged(unified_read_pool.handle())
        };

        let reporter = rfstore::store::FlowStatsReporter::new(pd_sender);
        let storage = create_raft_storage::<_, F>(
            raft_kv.clone(),
            &self.config.storage,
            storage_read_pool_handle,
            scheduler_pool,
            lock_mgr.clone(),
            self.concurrency_manager.clone(),
            lock_mgr.get_storage_dynamic_configs(),
            self.flow_controller.clone(),
            reporter,
            resource_tag_factory.clone(),
            self.legacy_admission.storage_quota_limiter.clone(),
            self.pd_client.feature_gate().clone(),
            Some(self.region_info_accessor.clone()),
        )
        .unwrap_or_else(|e| fatal!("failed to create raft storage: {}", e));

        let scheduler = storage.get_scheduler().get_sched_pool().clone();
        let read_pool = unified_read_pool.handle();
        let pressure = StoreReadWritePressure {
            read_pool,
            flow_controller: self.flow_controller.clone(),
            pending_write_bytes: storage.get_scheduler().pending_write_bytes(),
        };
        let now = Instant::now();
        let (scheduler_seconds, scheduler_workers) = scheduler.execution_stats();
        let (read_seconds, read_workers) = pressure.read_pool.execution_stats();
        self.resource_controller.register_subscriber(
            ResourceType::TransferLeader,
            Box::new(LeaderTransferSampler {
                scheduler_execution_stats: (now, scheduler_seconds, scheduler_workers),
                scheduler,
                read_pool_execution_stats: (now, read_seconds, read_workers),
                pressure: pressure.clone(),
                process_execution_stats: (now, 0.0, 0),
                cpu_pressure_threshold: self.config.resource_control.severity_threshold_exhausted,
                transfer_limiter: transfer_limiter.clone(),
            }),
        );
        let leader_transfer_admission = Arc::new(StorageLeaderTransferAdmission {
            limiter: transfer_limiter,
            pressure,
        });

        ReplicaReadLockChecker::new(self.concurrency_manager.clone())
            .register(self.coprocessor_host.as_mut().unwrap());

        cfg_controller.register(
            tikv::config::Module::Storage,
            Box::new(StorageConfigManager::new(
                storage.get_engine(),
                storage.get_concurrency_manager(),
                self.io_rate_limiter.clone(),
                storage.get_scheduler(),
                storage.get_runtime_config(),
                self.config.storage.use_separated_scheduler_pool,
            )),
        );

        // Create coprocessor endpoint.
        let cop_read_pool_handle = unified_read_pool.handle();

        let server_config = Arc::new(VersionTrack::new(self.config.server.clone()));

        self.config
            .raft_store
            .validate(
                self.config.coprocessor.region_split_size,
                self.config.coprocessor.region_split_keys,
                self.config.coprocessor.enable_region_bucket,
                self.config.coprocessor.region_bucket_size,
            )
            .unwrap_or_else(|e| fatal!("failed to validate raftstore config {}", e));
        let mut node = Node::new(
            self.system.take().unwrap(),
            &server_config.value().clone(),
            self.pd_client.clone(),
            self.background_worker.clone(),
            tikv_build_version(),
        );
        #[cfg(feature = "testexport")]
        let leader_transfer_admission = self
            .test_export
            .leader_transfer_admission
            .take()
            .unwrap_or(leader_transfer_admission);
        node.mut_raft_batch_system()
            .set_leader_transfer_admission(leader_transfer_admission);
        info!("bootstrap store");
        node.try_bootstrap_store(self.raw_engines.clone())
            .unwrap_or_else(|e| fatal!("failed to bootstrap node id: {}", e));
        info!("store bootstrapped");

        let check_leader_scheduler = if self.config.cdc.enable {
            let check_leader_runner =
                CheckLeaderRunner::new(store_meta.clone(), self.coprocessor_host.clone().unwrap());
            // Safety: this unwrap() is safe as the `check_leader_worker` is build when
            // cdc.enable.
            Some(
                self.check_leader_worker
                    .as_ref()
                    .unwrap()
                    .start("check-leader", check_leader_runner),
            )
        } else {
            None
        };

        let region_info_accessor = if self.config.server.enable_index_lookup_pushdown {
            Some(self.region_info_accessor.clone())
        } else {
            None
        };
        let mut copr = coprocessor::Endpoint::new(
            &server_config.value(),
            cop_read_pool_handle,
            self.concurrency_manager.clone(),
            region_info_accessor,
            resource_tag_factory,
            self.security_mgr.clone(),
        );
        copr.set_legacy_admission_controls(
            self.legacy_admission.coprocessor_quota_limiter.clone(),
            self.legacy_admission.overload_protector.clone(),
        );
        copr.set_read_reschedule_config(storage.get_read_reschedule_config());
        copr.set_lock_hint_config(storage.get_runtime_config().lock_hints().clone());
        coprocessor::register_keyspace_cpu_metric();
        let kvengine_config: Arc<VersionTrack<KvEngineConfig>> =
            Arc::new(VersionTrack::new(self.config.kvengine.clone()));
        copr.configure_remote_coprocessor(
            kvengine_config.clone(),
            self.resource_controller.clone(),
        );
        let copr_config_manager = copr.config_manager();
        let kvengine_config_manager = Box::new(KvEngineConfigManager::new(
            kvengine_config,
            self.raw_engines.kv.ia_ctx().clone(),
            self.raw_engines.kv.opts.clone(),
        ));

        // Create server
        let server = Server::new(
            node.id(),
            &server_config,
            &self.security_mgr,
            storage,
            copr,
            self.router.clone(),
            self.resolver.clone(),
            self.env.clone(),
            unified_read_pool,
            debug_thread_pool,
            check_leader_scheduler,
            scheduler_runtime,
            health_controller.clone(),
        )
        .unwrap_or_else(|e| fatal!("failed to create server: {}", e));
        cfg_controller.register(
            tikv::config::Module::Server,
            Box::new(ServerConfigManager::new(
                server_config.clone(),
                server.get_grpc_mem_quota().clone(),
                copr_config_manager,
            )),
        );
        cfg_controller.register(tikv::config::Module::Kvengine, kvengine_config_manager);

        let import_path = self.store_path.join("import");
        let mut importer = SstImporter::new(
            &self.config.import,
            import_path,
            None,
            self.config.storage.api_version(),
        )
        .unwrap();
        for (cf_name, compression_type) in &[
            (
                CF_DEFAULT,
                self.config.rocksdb.defaultcf.bottommost_level_compression,
            ),
            (
                CF_WRITE,
                self.config.rocksdb.writecf.bottommost_level_compression,
            ),
        ] {
            importer.set_compression_type(cf_name, compression_type.to_sst_compression_type());
        }
        let importer = Arc::new(importer);

        #[cfg(not(feature = "testexport"))]
        let transport = Box::new(server.transport());
        #[cfg(feature = "testexport")]
        let transport = if let Some(ot) = self.test_export.override_transport.take() {
            ot(server.transport())
        } else {
            Box::new(server.transport())
        };
        let transport_idle = Box::new(server.transport_idle());
        let split_config_manager =
            SplitConfigManager::new(Arc::new(VersionTrack::new(self.config.split.clone())));
        cfg_controller.register(
            tikv::config::Module::Split,
            Box::new(split_config_manager.clone()),
        );
        let auto_split_controller = AutoSplitController::new(
            split_config_manager,
            self.config.server.grpc_concurrency,
            self.config.readpool.unified.max_thread_count,
            Some(unified_read_pool_scale_receiver),
        );
        node.start(
            self.raw_engines.clone(),
            transport,
            transport_idle,
            pd_worker,
            txn_file_lock_resolve_scheduler,
            store_meta.clone(),
            self.coprocessor_host.clone().unwrap(),
            importer.clone(),
            self.concurrency_manager.clone(),
            health_controller,
            auto_split_controller,
            collector_reg_handle,
        )
        .unwrap_or_else(|e| panic!("failed to start node: {:?}", e));

        // Start CDC. CDC must be started after node start.
        let cdc_scheduler = if let Some((cdc_scheduler, cdc_ob, mut cdc_worker)) = cdc_comps {
            #[allow(unused_mut)]
            let mut cdc_endpoint = cdc::Endpoint::new(
                self.config.server.cluster_id,
                &self.config.cdc,
                &self.config.resolved_ts,
                self.config.storage.api_version(),
                self.pd_client.clone(),
                cdc_scheduler.clone(),
                CdcRaftRouter(self.router.clone()),
                cdc_ob.clone(),
                store_meta.clone(),
                self.concurrency_manager.clone(),
                server.env(),
                self.security_mgr.clone(),
                cdc_memory_quota.clone(),
                self.config.raft_store.local_file_gc_timeout.0,
            );
            #[cfg(feature = "testexport")]
            if let Some(on_cdc_creation) = self.test_export.on_cdc_creation.take() {
                on_cdc_creation(CdcCreationContext {
                    endpoint: &mut cdc_endpoint,
                    scheduler: &cdc_scheduler,
                    observer: &cdc_ob,
                });
            }

            cdc_worker.start_with_timer(cdc_endpoint);
            self.to_stop.push(cdc_worker);
            Some(cdc_scheduler)
        } else {
            None
        };

        // RfstoreConfigManager is only available after node started.
        let rfstore_cfg_manager = node
            .mut_raft_batch_system()
            .get_rfstore_config_manager(txn_file_lock_resolve_limiter);
        cfg_controller.register(
            tikv::config::Module::Raftstore,
            Box::new(rfstore_cfg_manager),
        );

        initial_metric(&self.config.metric);

        self.servers = Some(Servers {
            cdc_scheduler,
            lock_mgr,
            server,
            node,
            importer,
            rsmeter_pubsub_service,
            cdc_memory_quota,
        });

        server_config
    }

    fn register_services(&mut self) {
        let servers = self.servers.as_mut().unwrap();
        let raft_kv = self.raft_kv.as_ref().unwrap();

        // Import SST service.
        let (import_service, threads_pool) = ImportSstService::new(
            self.config.import.clone(),
            self.config.raft_store.raft_entry_max_size,
            self.router.clone(),
            servers.importer.clone(),
        );
        if servers
            .server
            .register_service(create_import_sst(import_service))
            .is_some()
        {
            fatal!("failed to register import service");
        }
        self.to_stop
            .push(Box::new(RefCell::new(Some(threads_pool))));

        // Lock manager.
        if servers
            .server
            .register_service(create_deadlock(servers.lock_mgr.deadlock_service()))
            .is_some()
        {
            fatal!("failed to register deadlock service");
        }

        servers
            .lock_mgr
            .start(
                servers.node.id(),
                self.pd_client.clone(),
                self.resolver.clone(),
                self.security_mgr.clone(),
                &self.config.pessimistic_txn,
            )
            .unwrap_or_else(|e| fatal!("failed to start lock manager: {}", e));

        if servers
            .server
            .register_service(create_resource_metering_pub_sub(
                servers.rsmeter_pubsub_service.clone(),
            ))
            .is_some()
        {
            fatal!("failed to register resource metering pubsub service");
        }

        // Backup service.
        let mut backup_worker = Box::new(self.background_worker.lazy_build("backup-endpoint"));
        let backup_scheduler = backup_worker.scheduler();
        let backup_service = backup::Service::new(backup_scheduler);
        if servers
            .server
            .register_service(create_backup(backup_service))
            .is_some()
        {
            fatal!("failed to register backup service");
        }
        // register cdc service only when it's enabled.
        if let Some(cdc_scheduler) = &servers.cdc_scheduler {
            let cdc_service = cdc::Service::new(
                cdc_scheduler.clone(),
                servers.cdc_memory_quota.clone(),
                Arc::new(self.background_worker.clone()),
            );
            if servers
                .server
                .register_service(create_change_data(cdc_service))
                .is_some()
            {
                fatal!("failed to register cdc service");
            }
        }

        let backup_endpoint = backup::Endpoint::new(
            servers.node.id(),
            raft_kv.clone(),
            self.region_info_accessor.clone(),
            self.config.backup.clone(),
            self.concurrency_manager.clone(),
            self.config.storage.api_version(),
        );
        self.cfg_controller.as_mut().unwrap().register(
            tikv::config::Module::Backup,
            Box::new(backup_endpoint.get_config_manager()),
        );
        backup_worker.start(backup_endpoint);

        let diag_service = DiagnosticsService::new(
            servers.server.get_debug_thread_pool().clone(),
            self.config.log.file.filename.clone(),
            self.config.slow_log_file.clone(),
        );
        if servers
            .server
            .register_service(create_diagnostics(diag_service))
            .is_some()
        {
            fatal!("failed to register diagnostics service");
        }
    }

    fn init_io_utility(&mut self) -> BytesFetcher {
        let stats_collector_enabled = file_system::init_io_stats_collector()
            .map_err(|e| warn!("failed to init I/O stats collector: {}", e))
            .is_ok();

        if stats_collector_enabled {
            BytesFetcher::FromIoStatsCollector()
        } else {
            BytesFetcher::FromRateLimiter(self.io_rate_limiter.statistics().unwrap())
        }
    }

    fn init_metrics_flusher(&mut self, fetcher: BytesFetcher) {
        let mut io_metrics = IoMetricsManager::new(fetcher);
        let mut mem_trace_metrics = MemoryTraceManager::default();
        mem_trace_metrics.register_provider(MEMTRACE_RFSTORE.clone());
        self.background_worker
            .spawn_interval_task(DEFAULT_METRICS_FLUSH_INTERVAL, move || {
                let now = Instant::now();
                io_metrics.flush(now);
                mem_trace_metrics.flush(now);
            });
    }

    fn init_cgroup_monitor(&mut self) {
        let mut last_cpu_quota: f64 = 0.0;
        let mut last_memory_limit: u64 = 0;
        self.background_worker
            .spawn_interval_task(DEFAULT_CGROUP_MONITOR_INTERVAL, move || {
                let cpu_quota = SysQuota::cpu_cores_quota_current();
                if cpu_quota != last_cpu_quota {
                    info!("cpu quota set to {:?}", cpu_quota);
                    CPU_CORES_QUOTA_GAUGE.set(cpu_quota);
                    last_cpu_quota = cpu_quota;
                }
                let memory_limit = SysQuota::memory_limit_in_bytes_current();
                if memory_limit != last_memory_limit {
                    info!("memory limit set to {:?}", memory_limit);
                    MEMORY_LIMIT_GAUGE.set(memory_limit as f64);
                    last_memory_limit = memory_limit;
                }
            });
    }

    fn run_server(&mut self, server_config: Arc<VersionTrack<ServerConfig>>) {
        let server = self.servers.as_mut().unwrap();
        server
            .server
            .build_and_bind()
            .unwrap_or_else(|e| fatal!("failed to build server: {}", e));
        server
            .server
            .start(server_config, self.security_mgr.clone())
            .unwrap_or_else(|e| fatal!("failed to start server: {}", e));
    }

    fn run_status_server(&mut self, server_config: Arc<VersionTrack<ServerConfig>>) {
        // Create a status server.
        let status_enabled = !self.config.server.status_addr.is_empty();
        if status_enabled {
            let mut status_server = match StatusServer::new(
                self.config.server.status_thread_pool_size,
                server_config,
                self.cfg_controller.take().unwrap(),
                Arc::new(self.config.security.clone()),
                self.router.clone(),
                self.raw_engines.kv.clone(),
                self.raw_engines.raft.clone(),
                self.concurrency_manager.clone(),
                self.pd_client.clone(),
                self.region_info_accessor.clone(),
            ) {
                Ok(status_server) => Box::new(status_server),
                Err(e) => {
                    error_unknown!(%e; "failed to start runtime for status service");
                    return;
                }
            };
            // Start the status server.
            if let Err(e) = status_server.start(self.config.server.status_addr.clone()) {
                error_unknown!(%e; "failed to bind addr for status service");
            } else {
                self.to_stop.push(status_server);
            }
        }
    }

    pub fn stop(self) {
        self.force_stop(false);
    }

    pub fn force_stop(self, force: bool) {
        tikv_util::thread_group::mark_shutdown();
        let mut servers = self.servers.unwrap();
        servers
            .server
            .stop()
            .unwrap_or_else(|e| fatal!("failed to stop server: {}", e));

        servers.node.stop();
        self.region_info_accessor.stop();

        servers.lock_mgr.stop();

        self.to_stop.into_iter().for_each(|s| s.stop());
        self.raw_engines.raft.stop_worker(force);
        self.raw_engines.raft.close_writer();
        self.legacy_admission.stop();
        self.resource_controller.stop();
        self.background_worker.stop();
        self.raw_engines.kv.close();

        for f in self.lock_files {
            if let Err(e) = f.unlock() {
                warn!("unlock failed: {:?}", e);
            }
        }
    }

    pub fn get_kv_engine(&self) -> kvengine::Engine {
        self.raw_engines.kv.clone()
    }

    pub fn get_raft_kv(&self) -> RaftKv {
        self.raft_kv
            .clone()
            .expect("raft kv should be initialized before access")
    }

    pub fn get_raft_engine(&self) -> rfengine::RfEngine {
        self.raw_engines.raft.clone()
    }

    pub fn get_region_info_accessor(&self) -> RegionInfoAccessor {
        self.region_info_accessor.clone()
    }

    pub fn get_store_id(&self) -> u64 {
        self.servers.as_ref().unwrap().node.id()
    }

    pub fn get_sst_importer(&self) -> Arc<SstImporter> {
        self.servers.as_ref().unwrap().importer.clone()
    }

    pub fn get_raft_router(&self) -> RaftRouter {
        self.router.clone()
    }

    pub fn get_concurrency_manager(&self) -> &ConcurrencyManager {
        &self.concurrency_manager
    }
}

impl TikvServer {
    // This method is also used for restore.
    // NOTE: Pass `Some(dfs)` for usage of TiKV servers ONLY. Otherwise, it would
    // corrupt the WAL chunks in DFS.
    pub fn init_raft_engine(
        conf: &TikvConfig,
        dfs: Option<Arc<dyn Dfs>>,
    ) -> rfengine::Result<RfEngine> {
        let raft_db_path = Path::new(&conf.raft_store.raftdb_path);
        let data_dir = Path::new(&conf.storage.data_dir);
        RfEngine::open(raft_db_path, &conf.rfengine, Some(data_dir), dfs)
    }

    pub fn kv_engine_path(conf: &TikvConfig) -> PathBuf {
        PathBuf::from(conf.storage.data_dir.clone()).join(Path::new("db"))
    }

    // This method is also used for restore.
    pub fn init_kv_engine(
        pd: Arc<dyn PdClient>,
        conf: &TikvConfig,
        dfs: Arc<dyn Dfs>,
        rate_limiter: Arc<IoRateLimiter>,
        store_limiter: Arc<StoreLimiter>,
        meta_iter: &mut impl kvengine::MetaIterator,
        recoverer: impl kvengine::RecoverHandler + 'static,
        for_restore: bool,
        master_key: MasterKey,
        security_mgr: Arc<SecurityManager>,
    ) -> kvengine::Result<(
        kvengine::Engine,
        mpsc::Sender<StoreMsg>,
        mpsc::Receiver<StoreMsg>,
    )> {
        let kv_engine_path = Self::kv_engine_path(conf);
        let mut kv_opts = kvengine::Options::default();
        let total_mem = SysQuota::memory_limit_in_bytes();
        let capacity = conf.storage.block_cache.capacity_in_bytes() as usize;
        let dfs_load_memory_limit = {
            let ratio = conf.kvengine.dfs_load_memory_ratio;
            ((total_mem as f64) * ratio) as u64
        };
        kv_opts.local_dirs = vec![kv_engine_path];
        for dir in &conf.kvengine.extra_dirs {
            kv_opts.local_dirs.push(PathBuf::from(dir));
        }
        for local_dir in &kv_opts.local_dirs {
            if !local_dir.exists() {
                fs::create_dir_all(local_dir).unwrap();
            }
            if !local_dir.is_dir() {
                panic!("path {:?} is not dir", local_dir);
            }
        }
        kv_opts.num_compactors = conf.rocksdb.max_background_jobs as usize;
        kv_opts.max_mem_table_size = conf.rocksdb.writecf.write_buffer_size.0;
        kv_opts.enable_crossbeam_memtable = conf.kvengine.enable_crossbeam_memtable;
        if kv_opts.max_mem_table_size > kvengine::KV_ENGINE_MEM_TABLE_MAX_SIZE {
            fatal!(
                "max_mem_table_size {} is too large, should be no more than {}",
                kv_opts.max_mem_table_size,
                kvengine::KV_ENGINE_MEM_TABLE_MAX_SIZE
            );
        }
        // base_size affects compaction priority a lot, we should cap it to a smaller
        // size when we increase the region_split_size.
        kv_opts.base_size = (conf.coprocessor.region_split_size.0 / 16).min(32 * 1024 * 1024);
        kv_opts.max_block_cache_size = capacity as i64;
        kv_opts.dfs_load_memory_limit = dfs_load_memory_limit;
        kv_opts.remote_compactor_addr = conf.dfs.remote_compactor_addr.clone();
        kv_opts.enable_safe_point_v2 = conf.gc.enable_safe_point_v2;
        kv_opts.disable_safe_point_fallback_v1 = conf.gc.disable_safe_point_fallback_v1;
        let cf_opt = &conf.rocksdb.writecf;
        kv_opts.table_builder_options.block_size = cf_opt.block_size.0 as usize;
        kv_opts.table_builder_options.max_table_size = cf_opt.target_file_size_base.0 as usize;
        kv_opts.table_builder_options.compression_lvl =
            conf.dfs.zstd_compression_level.parse().unwrap_or_else(|_| {
                fatal!(
                    "invalid zstd compression level: {}",
                    conf.dfs.zstd_compression_level
                )
            });
        kv_opts.table_builder_options.flush_split_l0 = conf.kvengine.flush_split_l0;
        kv_opts.blob_table_build_options = conf.kvengine.blob_table_build_options;
        kv_opts.allow_fallback_local = conf.dfs.allow_fallback_local;
        kv_opts.max_del_range_delay = conf.kvengine.max_del_range_delay.into();
        kv_opts.compaction_request_version = conf.kvengine.compaction_request_version;
        kv_opts.compaction_tombs_ratio = conf.kvengine.compaction_tombs_ratio;
        kv_opts.compaction_tombs_count = conf.kvengine.compaction_tombs_count;
        kv_opts.set_file_gc_compaction_ratio(conf.kvengine.file_gc_compaction_ratio);
        kv_opts.set_file_gc_compaction_max_overlap_ratio(
            conf.kvengine.file_gc_compaction_max_overlap_ratio,
        );
        kv_opts.set_compaction_old_data_ratio(conf.kvengine.compaction_old_data_ratio);
        kv_opts.set_compaction_old_data_size(conf.kvengine.compaction_old_data_size.0);
        kv_opts.set_file_gc_compaction_min_interval_ns(
            conf.kvengine.file_gc_compaction_min_interval.0.as_nanos() as u64,
        );
        kv_opts.set_file_gc_compaction_allow_l3(conf.kvengine.file_gc_compaction_allow_l3);
        kv_opts.for_restore = for_restore;

        kv_opts.dfs_load_concurrency_per_request = conf.kvengine.dfs_load_concurrency_per_request;

        let flow_control = &conf.storage.flow_control;
        kv_opts.flow_control.enable = flow_control.enable;
        kv_opts.flow_control.soft_region_mem_limit = flow_control.soft_region_mem_limit.0;
        kv_opts.flow_control.hard_region_mem_limit = flow_control.hard_region_mem_limit.0;
        kv_opts.flow_control.soft_region_l0table_size_limit = flow_control
            .soft_region_l0table_size_limit
            .unwrap_or(flow_control.soft_region_mem_limit)
            .0;
        kv_opts.flow_control.hard_region_l0table_size_limit = flow_control
            .hard_region_l0table_size_limit
            .unwrap_or(flow_control.hard_region_mem_limit)
            .0;
        kv_opts.flow_control.max_region_speed_limit = flow_control.max_region_speed_limit.0;
        kv_opts.flow_control.min_region_speed_limit = flow_control.min_region_speed_limit.0;

        kv_opts.ia = conf.kvengine.ia.clone();
        kv_opts.ia.dynamic_capacity = true; // Always enable dynamic capacity.

        kv_opts.txn_file_worker_pool_size =
            conf.kvengine.txn_file_worker_pool_size.unwrap_or_else(|| {
                // 32GB -> 16, 16GB -> 8
                let size = (total_mem >> 30) as usize / 2;
                size.clamp(2, 64)
            });

        kv_opts.ignore_columnar_table_load = conf.kvengine.ignore_columnar_table_load;
        kv_opts.set_build_columnar(conf.kvengine.build_columnar);
        kv_opts.set_build_fts_index(conf.kvengine.build_fts_index);
        kv_opts.read_columnar = conf.kvengine.read_columnar;
        kv_opts.gc_lock_extra_cf = conf.kvengine.gc_lock_extra_cf;
        kv_opts.columnar_build_options = conf.kvengine.columnar_table_build_options;
        kv_opts.vector_index_build_options = conf.kvengine.vector_index_build_options;
        kv_opts.fts_build_options = conf.kvengine.fts_build_options;

        kv_opts.low_space_threshold = conf
            .storage
            .low_space_threshold
            .as_disks_size(&kv_opts.local_dirs)
            .ctx("get_disks_stats")?;
        kv_opts.file_ttl = conf.kvengine.file_ttl;

        let opts = Arc::new(kv_opts);
        let id_allocator = Arc::new(PdIdAllocator::new(pd.clone()));

        let (sender, receiver) = tikv_util::mpsc::unbounded();
        let meta_change_listener = Box::new(MetaChangeListener {
            sender: sender.clone(),
        });

        let mut opt_ks_gc_sp_cache = None;
        if conf.gc.enable_safe_point_v2 {
            opt_ks_gc_sp_cache = Some(pd.get_keyspace_gc_safepoint_v2_cache());
        }
        let kv_engine = kvengine::Engine::open(
            dfs,
            opts,
            conf.kvengine.clone(),
            meta_iter,
            recoverer,
            id_allocator,
            meta_change_listener,
            rate_limiter,
            store_limiter,
            opt_ks_gc_sp_cache,
            master_key,
            security_mgr,
            true,
        )?;
        Ok((kv_engine, sender, receiver))
    }

    fn init_raw_engines(
        pd: Arc<dyn PdClient>,
        conf: &TikvConfig,
        dfs: Arc<dyn Dfs>,
        rate_limiter: Arc<IoRateLimiter>,
        store_limiter: Arc<StoreLimiter>,
        master_key: MasterKey,
        security_mgr: Arc<SecurityManager>,
    ) -> Engines {
        Self::check_disk_capacity_on_k8s(&conf.storage.data_dir);
        let panic_regions = Self::load_panic_regions(&conf.storage.data_dir);
        let panic_region_ids = panic_regions.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let black_list_regions = panic_regions
            .into_iter()
            .filter(|(_, count)| *count > 1)
            .map(|(id, _)| id)
            .collect::<Vec<_>>();
        let rf_engine = Self::init_raft_engine(conf, Some(dfs.clone())).unwrap();
        let (black_list_tables, black_list_keyspaces) = Self::escalate_blacklist_level(
            &rf_engine,
            &panic_region_ids,
            conf.kvengine.table_auto_blacklist_threshold,
            conf.kvengine.keyspace_auto_blacklist_threshold,
        );
        warn!(
            "auto blacklisted table_ids: {:?}, keyspace_ids: {:?}, by black_list_regons: {:?}",
            black_list_tables, black_list_keyspaces, black_list_regions
        );
        let recoverer = rfstore::store::RecoverHandler::new(rf_engine.clone());
        let mut meta_iter = recoverer.clone();
        if let Some(mut black_list) = load_black_list(conf) {
            black_list.add_regions(black_list_regions);
            black_list.add_tables(black_list_tables);
            black_list.add_keyspaces(black_list_keyspaces);
            meta_iter.set_black_list(black_list);
        } else if !black_list_regions.is_empty() {
            let black_list =
                BlackList::new(black_list_keyspaces, black_list_tables, black_list_regions);
            meta_iter.set_black_list(black_list);
        }
        // TODO: This feature is risky when multiple stores are shut down improperly
        // if let Some(region_ids) = get_store_regions(pd.clone(), conf,
        // rf_engine.clone()) {     meta_iter.
        // set_contained_region_ids(region_ids); }
        let (kv_engine, sender, receiver) = Self::init_kv_engine(
            pd,
            conf,
            dfs,
            rate_limiter,
            store_limiter,
            &mut meta_iter,
            recoverer,
            false,
            master_key,
            security_mgr,
        )
        .unwrap();
        Engines::new(
            kv_engine,
            rf_engine,
            (sender, receiver),
            meta_iter.take_black_list(),
        )
    }

    // check the system disk capacity on k8s.
    // It is used to avoid the situation that the local disk is not mounted before
    // pod start.
    fn check_disk_capacity_on_k8s(data_dir: &str) {
        if env::var(ENV_K8S_HOST).is_err() {
            // It is not running on K8S, skip disk capacity check.
            return;
        }
        let data_path = PathBuf::from(data_dir);
        match fs2::statvfs(&data_path) {
            Ok(stats) => {
                let cap = stats.total_space();
                info!("capacity of data dir: {}, available: {}", cap, stats.available_space();
                    "path" => data_path.display());
                if cap < K8S_MIN_DISK_CAPACITY {
                    fatal!(
                        "insufficient disk space for k8s deploy, at least {} bytes required, but got {} bytes",
                        K8S_MIN_DISK_CAPACITY,
                        cap
                    );
                }
            }
            Err(err) => {
                fatal!(
                    "Unable to get disk capacity for data directory: {}: {:?}",
                    data_dir,
                    err
                );
            }
        }
    }

    fn load_panic_regions<P: AsRef<Path>>(data_dir: P) -> Vec<(u64, usize)> {
        let dir = fs::read_dir(data_dir).unwrap();
        let mut panic_regions = vec![];
        for entry in dir.into_iter().flatten() {
            let file_name = entry.file_name().into_string().unwrap_or_default();
            if let Some(region_id_str) = file_name.strip_prefix(PANIC_REGION_FILE_PREFIX) {
                if let Ok(region_id) = region_id_str.parse::<u64>() {
                    let count = get_panic_region_count(entry.path()) as usize;
                    panic_regions.push((region_id, count));
                }
            }
        }
        panic_regions
    }

    fn escalate_blacklist_level(
        rf_engine: &RfEngine,
        panic_regions: &[u64],
        table_auto_blacklist_threshold: u64,
        keyspace_auto_blacklist_threshold: u64,
    ) -> (
        Vec<(u32, i64)>, // blacklisted table ids
        Vec<u32>,        // blacklisted keyspace ids
    ) {
        let region_to_peers = rf_engine.get_region_peer_map();
        // table_ids blacklisted count by region.
        let mut table_ids = HashMap::new();
        for region_id in panic_regions {
            if let Some(peer_id) = region_to_peers.get(region_id) {
                if let Some(cs) = load_raft_engine_meta(rf_engine, *peer_id) {
                    if !cs.has_snapshot() {
                        continue;
                    }
                    if let Some((keyspace_id, table_id)) = api_version::ApiV2::get_keyspace_table_id(
                        cs.get_snapshot().get_outer_start(),
                    ) {
                        table_ids
                            .entry((keyspace_id, table_id))
                            .or_insert(0)
                            .add_assign(1);
                    }
                }
            }
        }
        // keyspace_ids blacklisted count by table.
        let mut keyspace_ids = HashMap::new();
        let blacklisted_table_ids = table_ids
            .iter()
            .filter(|(_, &count)| count >= table_auto_blacklist_threshold)
            .map(|((keyspace_id, table_id), _)| (*keyspace_id, *table_id))
            .collect::<Vec<_>>();
        for (keyspace_id, _) in &blacklisted_table_ids {
            keyspace_ids.entry(*keyspace_id).or_insert(0).add_assign(1);
        }
        let blacklisted_keyspace_ids = keyspace_ids
            .iter()
            .filter(|(_, &count)| count >= keyspace_auto_blacklist_threshold)
            .map(|(keyspace_id, _)| *keyspace_id)
            .collect::<Vec<_>>();
        (blacklisted_table_ids, blacklisted_keyspace_ids)
    }

    pub fn init_flow_control(config: &TikvConfig) -> (FlowController, Arc<StoreLimiter>) {
        let soft_limit = config
            .storage
            .flow_control
            .soft_store_mem_limit
            .as_ref()
            .unwrap()
            .0;
        let hard_limit = config
            .storage
            .flow_control
            .hard_store_mem_limit
            .as_ref()
            .unwrap()
            .0;
        let interval_ms = config
            .raft_store
            .pd_store_heartbeat_tick_interval
            .as_millis();

        // Memory usage of store is reported on every
        // `pd_store_heartbeat_tick_interval`, so it's safe to set `max_speed_limit` to
        // `hard_limit / interval`, that even if there is no flush in next period, the
        // memory usage will not exceed `hard_limit`.
        let max_speed_limit = hard_limit * 1_000 / interval_ms;

        let options = LimiterOptions {
            enable: config.storage.flow_control.enable,
            soft_limit,
            hard_limit,
            max_speed_limit: max_speed_limit.max(CLOUD_MIN_THROTTLE_SPEED),
            min_speed_limit: CLOUD_MIN_THROTTLE_SPEED,
        };
        info!("init_flow_control"; "options" => ?options);
        let limiter = Arc::new(StoreLimiter::new_with_metric(
            options,
            SCHED_WRITE_FLOW_GAUGE.clone(),
        ));
        let flow_controller = FlowController::Cloud(limiter.clone());
        (flow_controller, limiter)
    }

    fn init_resource_controller(config: &TikvConfig) -> ResourceController {
        let mut resource_controller = ResourceController::new(config.resource_control.clone());

        // Read
        if config.readpool.unified.keyspace_fairness.enabled
            && config.resource_control.get_read_enabled()
        {
            warn!(
                "legacy resource-control read limiter is ignored while read-pool keyspace fairness is enabled"
            );
        }
        let read_limiter = ReadLimiter::new_with_legacy_read_limiter(
            config.resource_control.clone(),
            !config.readpool.unified.keyspace_fairness.enabled,
        );
        resource_controller.set_read_limiter(read_limiter.clone());
        let mut read_subscriber =
            ReadSubscriber::new(read_limiter.clone(), config.resource_control.clone());

        // Initialize CPU throttle manager if enabled
        if config.resource_control.get_cpu_throttle_enabled() {
            use std::collections::HashMap;

            use resource_control::CpuThrottleConfig;

            let cpu_throttle_config = config.resource_control.to_cpu_throttle_config();

            // Global CPU quota shares one formula with the subscriber so the
            // startup and online paths cannot drift apart. The bucket is always
            // sized from `max_read_cpu_ratio`; the keyspace-fair read-pool
            // override changes the fair-gate charge scale instead of resizing.
            let cpu_cores = SysQuota::cpu_cores_quota().max(1.0);
            let max_read_cpu_ratio = config.resource_control.max_read_cpu_ratio;
            let refill_interval_ms = cpu_throttle_config.refill_interval_ms;
            let global_cpu_us = config
                .resource_control
                .global_cpu_us_per_interval(refill_interval_ms);

            // Parse keyspace quotas from config string
            // Note: parse_keyspace_quotas already converts millicores to us per interval
            let keyspace_cpu_us: HashMap<u32, u64> = CpuThrottleConfig::parse_keyspace_quotas(
                &cpu_throttle_config.keyspace_cpu_quotas,
                cpu_throttle_config.refill_interval_ms,
            );

            let keyspace_count = keyspace_cpu_us.len();

            // Create CpuThrottleManager with parsed config
            let cpu_throttle_manager = Arc::new(CpuThrottleManager::new(
                cpu_throttle_config,
                global_cpu_us,
                keyspace_cpu_us,
            ));

            // Inject into ReadLimiter
            read_limiter.set_cpu_throttle_manager(cpu_throttle_manager.clone());

            // Inject into ReadSubscriber
            read_subscriber.set_cpu_throttle_manager(cpu_throttle_manager);

            info!(
                "[CPU throttle] CPU throttle manager initialized";
                "global_cpu_us" => global_cpu_us,
                "cpu_cores" => cpu_cores,
                "max_read_cpu_ratio" => max_read_cpu_ratio,
                "refill_interval_ms" => refill_interval_ms,
                "keyspace_count" => keyspace_count,
            );
        }

        resource_controller.register_subscriber(
            ResourceType::Cpu {
                cpu_type: CpuType::UnifiedReadPool,
            },
            Box::new(read_subscriber.clone()),
        );
        resource_controller
            .register_subscriber(ResourceType::Read, Box::new(read_subscriber.clone()));

        // Total CPU subscriber
        let total_cpu_subscriber = TotalCpuSubscriber::new(
            resource_controller.total_cpu_monitor(),
            config.resource_control.clone(),
        );
        resource_controller.register_subscriber(
            ResourceType::Cpu {
                cpu_type: CpuType::Total,
            },
            Box::new(total_cpu_subscriber),
        );

        resource_controller
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, Default)]
#[serde(default)]
struct BlackListConfig {
    keyspace_ids: Vec<u32>,
    table_ids: Vec<(u32 /* keyspace_id */, i64 /* table_id */)>,
    region_ids: Vec<u64>,
}

fn load_black_list(conf: &TikvConfig) -> Option<BlackList> {
    if conf.recovery_mode {
        recovery::set_recovery_mode(true);
    }
    let recovery_black_list = recovery::load_black_list(&conf.storage.data_dir);
    if conf.black_list_path.is_empty() && recovery_black_list.is_empty() {
        return None;
    }
    let mut black_list_conf = BlackListConfig::default();
    if let Ok(data) = fs::read(&conf.black_list_path) {
        match serde_json::from_slice::<BlackListConfig>(&data) {
            Ok(config) => {
                black_list_conf = config;
            }
            Err(err) => {
                error!("failed to load black list file {:?}", err);
            }
        }
    }
    black_list_conf
        .keyspace_ids
        .extend_from_slice(&recovery_black_list);

    // Load additional keyspace list from blacklist file.
    black_list_conf
        .keyspace_ids
        .extend(load_keyspace_list(conf, BLACKLIST_KEYSPACE_FILE));
    black_list_conf.keyspace_ids.sort();
    black_list_conf.keyspace_ids.dedup();
    // Load additional keyspace list from whitelist file, and remove the keyspace
    // ids in blacklist.
    // NOTE: The keyspace ids in whitelist has higher priority than the keyspace ids
    // in blacklist.
    let whitelist_keyspace_ids = load_keyspace_list(conf, WHITELIST_KEYSPACE_FILE);
    black_list_conf
        .keyspace_ids
        .retain(|id| !whitelist_keyspace_ids.contains(id));

    info!(
        "load_black_list, keyspace_id count: {}, region_id count: {}, keyspace_ids: {:?} region_ids: {:?}",
        black_list_conf.keyspace_ids.len(),
        black_list_conf.region_ids.len(),
        black_list_conf.keyspace_ids,
        black_list_conf.region_ids
    );
    Some(BlackList::new(
        black_list_conf.keyspace_ids,
        black_list_conf.table_ids,
        black_list_conf.region_ids,
    ))
}

fn load_keyspace_list(conf: &TikvConfig, file_name: &str) -> Vec<u32> {
    let path = PathBuf::from(&conf.storage.data_dir).join(file_name);
    if !path.exists() {
        return vec![];
    }
    if let Ok(data) = fs::read(&path) {
        return match serde_json::from_slice::<Vec<u32>>(&data) {
            Ok(keyspace_ids) => keyspace_ids,
            Err(err) => {
                error!(
                    "failed to load additional keyspace list file {:?} {:?}",
                    path.display(),
                    err
                );
                vec![]
            }
        };
    }
    vec![]
}

fn _get_store_regions(
    pd: Arc<dyn pd_client::PdClient>,
    conf: &TikvConfig,
    rf_engine: RfEngine,
) -> Option<Vec<u64>> {
    if !pd.is_cluster_bootstrapped().unwrap() {
        return None;
    };
    let store_id = match rf_engine.get_state(0, STORE_IDENT_KEY) {
        None => 0,
        Some(bin) => {
            let mut ident = StoreIdent::default();
            ident.merge_from_bytes(&bin).unwrap();
            ident.get_store_id()
        }
    };
    if store_id == INVALID_ID {
        return None;
    }
    info!("store_id: {}", store_id);
    let elapsed_secs = match pd.get_store(store_id) {
        Ok(store) => {
            let last_heartbeat = store.get_last_heartbeat();
            if last_heartbeat > 0 {
                let last_heartbeat_dur = Duration::from_nanos(last_heartbeat as u64);
                chrono::Local::now().timestamp() as u64 - last_heartbeat_dur.as_secs()
            } else {
                return None;
            }
        }
        Err(e) => {
            warn!("failed to get store: {}", e);
            return None;
        }
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    let pd_control = PdControl::new(conf.pd.clone(), pd.get_security_mgr()).unwrap();
    let max_store_down_time_secs = match rt.block_on(pd_control.get_config()) {
        Ok(pd_config) => {
            if !pd_config.schedule.max_store_down_time.is_empty() {
                ReadableDuration::from_str(pd_config.schedule.max_store_down_time.as_str())
                    .unwrap()
                    .as_secs()
            } else {
                return None;
            }
        }
        Err(e) => {
            warn!("failed to get config: {}", e);
            return None;
        }
    };
    info!(
        "elapsed secs: {}, max store down time secs: {}",
        elapsed_secs, max_store_down_time_secs
    );
    if max_store_down_time_secs > 0 && elapsed_secs > max_store_down_time_secs {
        match rt.block_on(pd_control.get_store_regions(store_id)) {
            Ok(regions_info) => {
                info!("get store regions: {}", regions_info.regions.len());
                let region_ids = regions_info
                    .regions
                    .into_iter()
                    .map(|region| region.id)
                    .collect();
                return Some(region_ids);
            }
            Err(e) => {
                warn!("failed to get store regions: {}", e);
            }
        };
    }
    None
}

/// Various sanity-checks and logging before running a server.
///
/// Warnings are logged.
///
/// # Logs
///
/// The presence of these environment variables that affect the database
/// behavior is logged.
///
/// - `GRPC_POLL_STRATEGY`
/// - `http_proxy` and `https_proxy`
///
/// # Warnings
///
/// - if `net.core.somaxconn` < 32768
/// - if `net.ipv4.tcp_syncookies` is not 0
/// - if `vm.swappiness` is not 0
/// - if data directories are not on SSDs
/// - if the "TZ" environment variable is not set on unix
fn pre_start() {
    check_environment_variables();
    for e in tikv_util::config::check_kernel() {
        warn!(
            "check: kernel";
            "err" => %e
        );
    }
}

fn check_system_config(config: &TikvConfig) {
    info!("beginning system configuration check");
    // Keep the previous default RocksDB + raftdb threshold during the engine
    // migration. It is a safer floor than checking only the server reserve.
    // TODO: Derive this limit from kvengine, rfengine, and IA file-cache
    // capacities once they expose one authoritative FD budget.
    if let Err(e) = tikv_util::config::check_max_open_fds(MIN_OPEN_FDS) {
        fatal!("{}", e);
    }

    // Check kvengine data dir.
    if let Err(e) = tikv_util::config::check_data_dir(&config.storage.data_dir) {
        warn!(
            "check: kvengine-data-dir";
            "path" => &config.storage.data_dir,
            "err" => %e
        );
    }
    // Check rfengine data dir.
    if let Err(e) = tikv_util::config::check_data_dir(&config.raft_store.raftdb_path) {
        warn!(
            "check: rfengine-data-dir";
            "path" => &config.raft_store.raftdb_path,
            "err" => %e
        );
    }
}

fn try_lock_conflict_addr<P: AsRef<Path>>(path: P) -> File {
    let f = File::create(path.as_ref()).unwrap_or_else(|e| {
        fatal!(
            "failed to create lock at {}: {}",
            path.as_ref().display(),
            e
        )
    });

    if f.try_lock_exclusive().is_err() {
        fatal!(
            "{} already in use, maybe another instance is binding with this address.",
            path.as_ref().file_name().unwrap().to_str().unwrap()
        );
    }
    f
}

#[cfg(unix)]
fn get_lock_dir() -> String {
    format!("{}_TIKV_LOCK_FILES", unsafe { libc::getuid() })
}

#[cfg(not(unix))]
fn get_lock_dir() -> String {
    "TIKV_LOCK_FILES".to_owned()
}

/// A small trait for components which can be trivially stopped. Lets us keep
/// a list of these in `TiKV`, rather than storing each component individually.
trait Stop {
    fn stop(self: Box<Self>);
}

impl Stop for StatusServer {
    fn stop(self: Box<Self>) {
        (*self).stop()
    }
}

impl Stop for Worker {
    fn stop(self: Box<Self>) {
        Worker::stop(&self);
    }
}

impl<T: fmt::Display + Send + 'static> Stop for LazyWorker<T> {
    fn stop(self: Box<Self>) {
        self.stop_worker();
    }
}

const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

impl Stop for RefCell<Option<tokio::runtime::Runtime>> {
    fn stop(self: Box<Self>) {
        self.borrow_mut()
            .take()
            .unwrap()
            .shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
    }
}

impl Stop for Arc<resource_control::ServiceLimitFetcher> {
    fn stop(self: Box<Self>) {
        self.stop_and_join();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_leader_transfer_capacity_and_pressure() {
        let mut now = Instant::now();
        let mut previous = (now, 1000.0, 4);
        for (index, (seconds, execution, expected)) in [(1, 0.8, 0.2), (2, 3.2, 0.4), (1, 2.4, 0.6)]
            .iter()
            .copied()
            .enumerate()
        {
            now += Duration::from_secs(seconds);
            let current = (previous.1 + execution, 4);
            let usage = pool_utilization(current, &mut previous, now).unwrap();
            assert!((usage - expected).abs() < 1e-9);
            let mut samples = [Some(0.0); 3];
            samples[index] = Some(usage);
            let (reason, headroom) = publish_leader_transfer_pressure(samples, [false; 4], 0.9);
            assert_eq!(reason, None);
            assert!((headroom - (1.0 - expected / 0.9)).abs() < 1e-9);
        }
        // Resizing discards one interval, then uses the new worker capacity.
        now += Duration::from_secs(1);
        let resized = pool_utilization((previous.1 + 4.0, 2), &mut previous, now);
        assert_eq!(resized, None);
        now += Duration::from_secs(1);
        let current = (previous.1 + 1.9, 2);
        assert!((pool_utilization(current, &mut previous, now).unwrap() - 0.95).abs() < 1e-9);
        assert_eq!(pool_utilization(current, &mut previous, now), None);
        for current in [(0.0, 2), (1.0, 0), (f64::NAN, 2)] {
            let mut sample = previous;
            assert_eq!(
                pool_utilization(current, &mut sample, now + Duration::from_secs(1)),
                None
            );
        }
        let pressure = |samples, guards| publish_leader_transfer_pressure(samples, guards, 0.9).0;
        for (samples, expected) in [
            ([Some(0.0); 3], None),
            ([resized, Some(0.0), Some(0.0)], Some("unknown")),
            ([Some(0.95), None, None], Some("scheduler")),
            ([None, Some(0.95), None], Some("read_pool")),
            ([None, None, Some(0.95)], Some("cpu")),
            ([Some(0.95); 3], Some("multiple")),
            ([Some(f64::NAN); 3], Some("unknown")),
            ([Some(-1.0); 3], Some("unknown")),
        ] {
            assert_eq!(pressure(samples, [false; 4]), expected);
        }
        // Existing hard guards remain actionable even when execution data is
        // missing, and report their own bounded pressure reason.
        for (index, expected) in ["scheduler", "read_pool", "flow", "memory"]
            .iter()
            .copied()
            .enumerate()
        {
            let mut guards = [false; 4];
            guards[index] = true;
            assert_eq!(pressure([None; 3], guards), Some(expected));
        }
        assert_eq!(pressure([None; 3], [true; 4]), Some("multiple"));
    }

    #[test]
    fn test_legacy_admission_runtime_available_without_fairness() {
        let mut config = TikvConfig::default();
        config.quota.foreground_cpu_time = 750;
        config.overload.enable = true;

        let runtime = LegacyAdmissionRuntime::new(&config);
        assert_eq!(
            runtime
                .storage_quota_limiter
                .as_ref()
                .unwrap()
                .cputime_limiter(true),
            750_000.0
        );
        assert!(runtime.coprocessor_quota_limiter.is_some());
        assert!(runtime.overload_protector.is_some());
        assert!(runtime.quota_config_manager().is_some());
        assert!(runtime.overload_config_manager(&config).is_some());
        runtime.stop();
    }

    #[test]
    fn test_fairness_hard_disables_legacy_admission_runtime_and_managers() {
        let mut config = TikvConfig::default();
        config.readpool.unified.keyspace_fairness.enabled = true;
        config.quota.foreground_cpu_time = 750;
        config.quota.foreground_read_bandwidth = ReadableSize::mb(1);
        config.overload.enable = true;

        let runtime = LegacyAdmissionRuntime::new(&config);
        assert!(runtime.storage_quota_limiter.is_none());
        assert!(runtime.coprocessor_quota_limiter.is_none());
        assert!(runtime.overload_protector.is_none());
        assert!(runtime.quota_config_manager().is_none());
        assert!(runtime.overload_config_manager(&config).is_none());
    }

    #[test]
    fn test_fairness_online_legacy_config_cannot_create_runtime() {
        let (mut config, _dir) = TikvConfig::with_tmp().unwrap();
        config.readpool.unified.keyspace_fairness.enabled = true;
        let runtime = LegacyAdmissionRuntime::new(&config);
        let cfg_controller = ConfigController::new(config);

        cfg_controller
            .update_config("quota.foreground-cpu-time", "750")
            .unwrap();
        cfg_controller
            .update_config("overload.enable", "true")
            .unwrap();
        let updated = cfg_controller.get_current();
        assert_eq!(updated.quota.foreground_cpu_time, 750);
        assert!(updated.overload.enable);

        // The startup-fixed runtime remains absent because neither module had
        // a manager or request-path object to mutate.
        assert!(runtime.storage_quota_limiter.is_none());
        assert!(runtime.coprocessor_quota_limiter.is_none());
        assert!(runtime.overload_protector.is_none());
        assert!(runtime.quota_config_manager().is_none());
        assert!(runtime.overload_config_manager(&updated).is_none());
    }
}
