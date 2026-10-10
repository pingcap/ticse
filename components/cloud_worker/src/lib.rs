// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

mod common;
mod coprocessor_pool;
mod encryption;
mod error;
mod load_data;
pub mod local_gc;
mod metrics;
pub mod native_br; // pub for tests.
mod remote_cop;
mod schema_manager;
mod server;
mod txn_chunk;
mod worker_limiter;
mod worker_scaler;
mod write_sst;

use std::{
    fmt, fs,
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    thread,
    time::Duration,
};

use ::load_data::{
    metrics::LOAD_DATA_WRU_COST_COUNTER,
    task::{LoadDataConfig, ResourceGroupConfig},
};
use ::memory_profile::{
    AUTO_DUMP_METRIC_COMPONENT_CLOUD_WORKER, MemoryProfileAutoDumpConfig, spawn_auto_dump_observer,
};
use ::native_br::{backup::BackupConfig, restore::RestoreConfig};
use cloud_server::fatal;
use dashmap::DashMap;
use kvengine::{
    context::{IaCtx, new_meta_file_cache},
    dfs::{DFSConfig, Dfs},
    ia::{manager::IaManager, util::IaConfig},
    table::{
        ChecksumType,
        columnar::ColumnarMetaCache,
        sstable::{BlockCache, BlockCacheType},
    },
    txn_chunk_manager::{TxnChunkManager, TxnChunkManagerConfig},
};
use kvproto::metapb::Store;
#[cfg(feature = "testexport")]
pub use metrics::REMOTE_COMPACT_REQ_HANDLE_HISTOGRAM;
use metrics::WORKER_MEMORY_LIMITER_CURRENT_USED;
use pd_client::{PdClient, keyspace::init_keyspace_manager};
use prometheus::labels;
use replication_worker::{CdcMsg, ReplicationWorker, ReplicationWorkerConfig};
#[cfg(feature = "testexport")]
pub use schema_manager::get_keyspace_stats_from_store;
pub use schema_manager::{
    SchemaManager, SchemaManagerConfig, SchemaMgrContext, broadcast_schema_update_to_all_stores,
};
use security::{SecurityConfig, SecurityManager};
pub use server::get_cop_req_tag;
use slog_global::{crit, error, info, warn};
use tikv::config::MemoryConfig;
use tikv_util::{
    AsyncSafeRuntime,
    config::{AbsoluteOrPercentSize, ReadableDuration, ReadableSize},
    memory::MemoryLimiter,
    shutdown_runtimes,
    sys::{
        SysQuota,
        thread::{StdThreadBuildWrapper, ThreadBuildWrapper},
    },
    time::Instant,
    worker::LazyWorker,
};
use tokio::sync::oneshot;
pub use txn_chunk::CreateTxnChunkResp;

use crate::{
    common::{Running, RunningController},
    load_data::{LoadDataManager, LoadDataWorkerConfig},
    local_gc::{LocalGcConfig, LocalGcRunner},
    native_br::{NativeBrConfig, NativeBrManager},
    remote_cop::{BlackListConfigWithReqTypes, RemoteCopServer},
    txn_chunk::TxnChunkHandler,
    worker_limiter::{
        CompactionLimiterConfig, CoprocessorLimiterConfig, WorkerLimiter, WorkerType,
        WriteSstLimiterConfig,
    },
    worker_scaler::{
        LOAD_DATA_WORKER_ENV, LOAD_DATA_WORKER_WORKER_NUM_ENV, WorkerScaler, WorkerScalerConfig,
    },
    write_sst::WriteSstManager,
};

const BACKGROUND_WORKER_INTERVAL: Duration = Duration::from_secs(60); //1min
const RG_CONFIG_PATH: &str = "resource_group/controller";

const SERVER_READ_TIMEOUT: Duration = Duration::from_secs(600);
const SERVER_TCP_KEEPALIVE: Duration = Duration::from_secs(120);
const COP_TOPN_MAX_PUSHDOWN_ROWS_DEFAULT: u64 = 0;

struct ServerFuture {
    http_server: Box<dyn Future<Output = hyper::Result<()>> + Send + Unpin>,
    _grpc_server: Option<RemoteCopServer>,
}

impl ServerFuture {
    pub fn new(
        http_server: Box<dyn Future<Output = hyper::Result<()>> + Send + Unpin>,
        grpc_server: Option<RemoteCopServer>,
    ) -> Self {
        ServerFuture {
            http_server,
            _grpc_server: grpc_server,
        }
    }
}

impl Future for ServerFuture {
    type Output = hyper::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.http_server).poll(cx)
    }
}

// Entry for `tikv_worker` binary.
pub fn run_cloud_worker(config: Config, config_file_path: Option<PathBuf>, pd: Arc<dyn PdClient>) {
    let worker_threads =
        SysQuota::cpu_cores_quota() * config.thread_pool_size_factor.clamp(1.0, 8.0);
    let thread_pool = Arc::new(AsyncSafeRuntime::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(worker_threads as usize)
            .thread_name("worker-server")
            .with_sys_hooks()
            .build()
            .unwrap(),
    ));
    let hyper_runtime = Arc::new(AsyncSafeRuntime::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("hyper-server")
            .build()
            .unwrap(),
    ));
    let encryption_key_manager = Arc::new(cloud_encryption::EncryptionKeyManager::new());
    let running_ctl = RunningController::default();
    let (server, ctx, svc_handles) = start_server(
        config,
        config_file_path,
        thread_pool.clone(),
        worker_threads as usize,
        hyper_runtime.clone(),
        pd,
        &running_ctl,
        encryption_key_manager,
    );
    let (close_tx, close_rx) = tokio::sync::oneshot::channel();
    if cfg!(unix) {
        thread::spawn(move || {
            cloud_server::signal_handler::wait_for_signal();
            close_tx.send(()).unwrap();
        });
    }
    hyper_runtime.block_on(async move {
        tokio::select! {
            res = server => {
                res.expect("cloud worker exit with error");
            }
            _ = close_rx => {}
        }
    });
    // Keep one synchronous owner of `Context` until the Hyper server future has
    // fully exited so the final release of nested runtimes still happens on
    // this caller thread.
    drop(running_ctl);
    let force = false;
    stop_services(ctx, svc_handles, force);
    // Final shutdown sequence for all background tasks (centralized macro)
    shutdown_runtimes!(hyper_runtime, thread_pool);
}

// `config_file_path`: optional path to the config file which cloud_worker will
// periodically reload config from it.
fn start_server(
    config: Config,
    config_file_path: Option<PathBuf>,
    thread_pool: Arc<AsyncSafeRuntime>,
    threads_cnt: usize,
    hyper_runtime: Arc<AsyncSafeRuntime>,
    pd: Arc<dyn PdClient>,
    running_ctl: &RunningController,
    encryption_key_manager: Arc<cloud_encryption::EncryptionKeyManager>,
) -> (ServerFuture, Arc<server::Context>, ServiceHandles) {
    tikv_util::init_task_local_sync(|| {
        start_server_impl(
            config,
            config_file_path,
            thread_pool,
            threads_cnt,
            hyper_runtime,
            pd,
            running_ctl,
            encryption_key_manager,
        )
    })
}

fn start_server_impl(
    config: Config,
    config_file_path: Option<PathBuf>,
    thread_pool: Arc<AsyncSafeRuntime>,
    threads_cnt: usize,
    hyper_runtime: Arc<AsyncSafeRuntime>,
    pd: Arc<dyn PdClient>,
    running_ctl: &RunningController,
    encryption_key_manager: Arc<cloud_encryption::EncryptionKeyManager>,
) -> (ServerFuture, Arc<server::Context>, ServiceHandles) {
    let coprocessor_pool = config.coprocessor_fairness.enabled.then(|| {
        coprocessor_pool::CoprocessorPool::new(
            config.coprocessor_fairness,
            threads_cnt,
            config.coprocessor_keyspace_metrics,
            thread_pool.handle().clone(),
        )
    });
    apply_redact_info_log(&config.security);
    let dfs_config = config.dfs.clone();
    let dfs = kvengine::dfs::new_dfs_from_config(dfs_config);

    init_keyspace_manager(pd.clone(), &config.pd);

    let block_cache = BlockCache::new(
        BlockCacheType::Quick,
        config.cop_block_cache_size.0,
        config.cop_block_size.0 as usize,
    );
    let columnar_meta_cache = ColumnarMetaCache::default();

    let addr = config.addr.parse().expect("Unable to parse socket address");

    let compression_lvl: i32 = config
        .dfs
        .zstd_compression_level
        .parse()
        .expect("Unable to parse zstd compression level");
    let checksum_type = config.checksum_type;
    let block_size = config.cop_block_size.0 as usize;

    let mut incoming = {
        let _enter = hyper_runtime.enter();
        hyper::server::conn::AddrIncoming::bind(&addr)
    }
    .unwrap();

    incoming.set_keepalive(Some(SERVER_TCP_KEEPALIVE));
    incoming.set_nodelay(true);

    let security_mgr = pd.get_security_mgr();
    let master_key = dfs
        .get_runtime()
        .block_on(config.security.new_master_key())
        .unwrap_or_else(|e| fatal!("failed to decrypt master key: {}", e));
    let is_load_data_worker = std::env::var(LOAD_DATA_WORKER_ENV).is_ok();
    let mut worker_scaler_opt: Option<WorkerScaler> = None;
    let cluster_id = pd.get_cluster_id().unwrap();
    if !is_load_data_worker && config.worker_scaler.run {
        let scaler_cfg = config.worker_scaler.clone();
        let worker_scaler = thread_pool
            .block_on(WorkerScaler::new(
                &scaler_cfg,
                cluster_id,
                security_mgr.clone(),
            ))
            .unwrap();
        worker_scaler_opt = Some(worker_scaler.clone());
        thread_pool.spawn(async move {
            worker_scaler.run().await;
        });
    }

    if !config.data_dir.is_empty() {
        fs::create_dir_all(&config.data_dir).unwrap();

        match fs2::statvfs(PathBuf::from(&config.data_dir)) {
            Ok(stats) => {
                info!("capacity for data dir: {}, available: {}", stats.total_space(), stats.available_space();
                    "path" => &config.data_dir);
            }
            Err(err) => {
                warn!("get disk capacity failed: {:?}", err; "path" => &config.data_dir);
            }
        }
    }

    let load_data_config = init_load_data_config(&config, &pd, &thread_pool);
    let load_manager = Arc::new(LoadDataManager::new(
        pd.clone(),
        config.data_dir.clone().into(),
        dfs.clone(),
        thread_pool.clone(),
        master_key.clone(),
        worker_scaler_opt,
        config.worker_scaler.clone(),
        load_data_config,
        encryption_key_manager.clone(),
    ));

    let native_br_data_dir = PathBuf::from(&config.data_dir).join("native_br");
    if let Err(e) = fs::create_dir_all(&native_br_data_dir) {
        // Avoid panic on disk full.
        warn!("create data dir failed: {:?}", e; "path" => native_br_data_dir.display());
    }
    let br_manager = Arc::new(NativeBrManager::new(
        thread_pool.clone(),
        pd.clone(),
        dfs.clone(),
        native_br_data_dir,
        master_key.clone(),
        config.clone(),
    ));

    let txn_chunk_handler = Arc::new(TxnChunkHandler::new(config.txn_chunk_target_block_size));

    // Create task limiters for remote coprocessor and remote compaction
    let coprocessor_limiter = WorkerLimiter::new(
        config.coprocessor_limiter.global_concurrency_factor,
        config.coprocessor_limiter.keyspace_concurrency_factor,
        config.coprocessor_limiter.vector_index_concurrency_factor,
        // wait_timeout is not supported for coprocessor limiter.
        Duration::from_secs(u64::MAX),
        // max_queue_size is not supported for coprocessor limiter.
        i64::MAX as u64, // Use i64::MAX to avoid overflow.
        WorkerType::Coprocessor,
    );
    let compaction_limiter = WorkerLimiter::new(
        config.compaction_limiter.global_concurrency_factor,
        // keyspace_concurrency_factor is not supported for compaction limiter.
        // Use a safe value that won't cause overflow when calculating the permit by multiplying
        // number of cpu cores.
        1_000_000.0,
        config.coprocessor_limiter.vector_index_concurrency_factor,
        config.compaction_limiter.wait_timeout.0,
        config.compaction_limiter.max_queue_size as u64,
        WorkerType::Compaction,
    );
    let write_sst_limiter = WorkerLimiter::new(
        config.write_sst_limiter.global_concurrency_factor,
        // keyspace_concurrency_factor is not supported for write sst limiter.
        // Use a safe value that won't cause overflow when calculating the permit by multiplying
        // number of cpu cores.
        1_000_000.0,
        // vector index semaphore is not used for write sst.
        1.0,
        config.write_sst_limiter.wait_timeout.0,
        config.write_sst_limiter.max_queue_size as u64,
        WorkerType::WriteSst,
    );

    // `memory_upper_threshold` represents the total cop-worker memory budget;
    // subtract `cop_block_cache_size` so the residual MemoryLimiter cap covers
    // only dynamic in-flight bytes. Without this, block cache + MemoryLimiter
    // could sum past pod RSS limit and OOM under cop full-scan / checksum.
    let memory_upper_threshold = config.memory_upper_threshold.as_memory_size();
    let cop_block_cache_size = config.cop_block_cache_size.0;
    let ia_enabled = config.is_ia_enabled();
    // Subtract the cop block cache only when IA is enabled: the coprocessor-
    // worker's remote DAG reads actually fill it, so the limiter must leave
    // room or cache + in-flight bytes OOM the pod. With IA disabled (tikv-
    // worker analyze/checksum/compaction read fill_cache=false) it stays empty;
    // subtracting its 20% would just waste budget and cut memory utilization.
    let memory_limiter_cap = if ia_enabled {
        memory_upper_threshold.saturating_sub(cop_block_cache_size)
    } else {
        memory_upper_threshold
    };
    info!(
        "memory limiter cap derived";
        "ia_enabled" => ia_enabled,
        "memory_upper_threshold" => memory_upper_threshold,
        "cop_block_cache_size" => cop_block_cache_size,
        "memory_limiter_cap" => memory_limiter_cap,
    );
    let memory_limiter = MemoryLimiter::new(
        memory_limiter_cap,
        Some(WORKER_MEMORY_LIMITER_CURRENT_USED.clone()),
    );

    let strict_file_memory_quota_cap = config.strict_file_memory_quota.as_memory_size() as usize;
    let strict_file_memory_quota_wait_timeout = config.strict_file_memory_quota_wait_timeout.0;
    let strict_file_memory_quota = Arc::new(tikv_util::memory::MemoryQuota::new(
        strict_file_memory_quota_cap,
    ));
    info!(
        "cop-worker strict file memory quota";
        "cap" => strict_file_memory_quota_cap,
        "wait_timeout" => ?strict_file_memory_quota_wait_timeout,
    );

    let ia_ctx = create_ia_ctx(&config, dfs.clone(), thread_pool.handle())
        .expect("create IA context failed");

    run_local_gc(&config, &ia_ctx, running_ctl.handle());
    let br_background_worker = spawn_br_background_worker(
        br_manager.clone(),
        ia_ctx.clone(),
        config_file_path,
        running_ctl.handle(),
    );

    // Create `TxnChunkManager` using `thread_pool`. Otherwise, as `TxnChunkManager`
    // is hold in async context, we will meet the panic of dropping tokio
    // runtime in async context.
    let txn_chunk_manager = TxnChunkManager::new(
        vec![],
        dfs.clone(),
        block_cache.clone(),
        None,
        thread_pool.handle().clone().into(),
        config.txn_chunk_manager.clone(),
    );

    let (_, collector_reg_handle, resource_tag_factory, recorder_worker) =
        resource_metering::init_recorder(
            config.resource_metering.precision.as_millis(),
            config.resource_metering.enable_network_io_collection,
            config.resource_metering.enable_detailed_io_collection,
        );
    let (_, data_sink_reg_handle, reporter_worker) =
        resource_metering::init_reporter(config.resource_metering.clone(), collector_reg_handle);
    let rsmeter_pubsub_service = resource_metering::PubSubService::new(data_sink_reg_handle);

    let (rep_scheduler, rep_handle) = if config.replication_worker.enabled {
        ReplicationWorker::new(
            pd.clone(),
            config.pd.endpoints.clone(),
            dfs.clone(),
            config.data_dir.clone(),
            config.security.clone(),
            config.replication_worker.clone(),
            thread_pool.clone(),
            encryption_key_manager.clone(),
        )
        .map(|mut replication_worker| {
            let scheduler = replication_worker.scheduler();
            let handle =
                thread::spawn(move || tikv_util::init_task_local_sync(|| replication_worker.run()));
            (scheduler, handle)
        })
        .map_err(|e| {
            error!("failed to create replication worker"; "err" => ?e);
            debug_assert!(false, "failed to create replication worker: {:?}", e);
        })
        .ok()
    } else {
        None
    }
    .unzip();
    let meta_file_cache_size = config.cop_block_cache_size.0 / 4;
    let meta_file_cache = new_meta_file_cache(meta_file_cache_size);
    let http_client = Arc::new(
        security_mgr
            .http_client(hyper::Client::builder())
            .expect("create http client failed"),
    );
    let ctx = Arc::new(server::Context {
        config: config.clone(),
        cluster_id,
        block_size,
        compression_lvl,
        checksum_type,
        thread_pool: thread_pool.handle().clone(),
        coprocessor_pool: coprocessor_pool.as_ref().map(|pool| pool.handle()),
        dfs: dfs.clone(),
        pd: pd.clone(),
        load_manager: load_manager.clone(),
        br_manager,
        rep_scheduler,
        txn_chunk_handler,
        master_key,
        encryption_key_manager,
        keyspace_encryption_info_cache: Default::default(),
        memory_limiter,
        block_cache,
        columnar_meta_cache,
        schema_files: Some(Arc::new(DashMap::new())),
        coprocessor_limiter,
        compaction_limiter,
        txn_chunk_manager,
        ia_ctx,
        read_columnar: config.read_columnar,
        meta_file_cache,
        http_client,
        remote_cache_ttl: config.cop_remote_dfs_cache_ttl.0,
        write_sst_manager: WriteSstManager::new(pd.clone(), write_sst_limiter),
        resource_tag_factory,
        rsmeter_pubsub_service,
        strict_file_memory_quota,
        strict_file_memory_quota_wait_timeout,
    });
    let acceptor = security_mgr.acceptor(incoming).unwrap();
    let server = start_serve!(ctx.clone(), acceptor);

    if config.schema_manager.enabled {
        let schema_manager = SchemaManager::new(
            Arc::new(ctx.clone().into()),
            security_mgr.clone(),
            config.security.clone(),
            config.schema_manager.clone(),
            config.pd.endpoints.as_ref(),
        );
        schema_manager.run(thread_pool.clone());
    }

    // try recover task from checkpoint
    load_manager.try_recover_or_clean_tasks_by_checkpoint();

    if config.register {
        let remote_compact_url = security_mgr
            .build_uri(format!("{}/compact", config.addr))
            .unwrap()
            .to_string();
        let duration = config.update_interval.0;
        // Keep the detached register thread under the worker running state so
        // shutdown can stop it promptly instead of letting it outlive the
        // synchronous shutdown path with its captured DFS state.
        let running = running_ctl.handle();
        std::thread::Builder::new()
            .name("upd-remote-compact-worker".into())
            .spawn_wrapper(move || {
                while running.get() {
                    register_compactor_to_all_stores(
                        pd.clone(),
                        dfs.clone(),
                        remote_compact_url.clone(),
                        security_mgr.clone(),
                    );
                    sleep_with_running(&running, duration);
                }
            })
            .unwrap();
    }

    let mut cop_server_opt = None;
    if !config.cop_addr.is_empty() {
        let cop_config = remote_cop::Config {
            addr: config.cop_addr,
            max_handle_duration: Duration::from_secs(60),
        };
        let cop_server = remote_cop::RemoteCopServer::new(ctx.clone(), cop_config);
        cop_server_opt = Some(cop_server);
    }
    if let Some(server) = cop_server_opt.as_mut() {
        server.start();
        info!("remote cop server started");
    }

    spawn_auto_dump_observer(
        AUTO_DUMP_METRIC_COMPONENT_CLOUD_WORKER,
        ctx.config.memory_profile_auto_dump.clone(),
        ctx.dfs.clone(),
    );

    if !config.push_metrics_addr.is_empty() && !config.push_metrics_interval.is_zero() {
        run_prometheus_push(config.push_metrics_addr, config.push_metrics_interval.0);
    }

    let svc_handles = ServiceHandles {
        io_capacity_observer: cloud_server::spawn_io_capacity_observer(
            ctx.dfs.get_runtime(),
            ctx.config.io_capacity.enabled,
            if ctx.config.data_dir.is_empty() {
                Vec::new()
            } else {
                vec![PathBuf::from(&ctx.config.data_dir)]
            },
            Vec::new(),
        ),
        coprocessor_pool,
        rep_handle,
        br_background_worker: Some(br_background_worker),
        resource_metering_workers: vec![recorder_worker, reporter_worker],
    };
    (ServerFuture::new(server, cop_server_opt), ctx, svc_handles)
}

fn stop_services(ctx: Arc<server::Context>, svc_handles: ServiceHandles, force: bool) {
    if let Some(observer) = svc_handles.io_capacity_observer {
        observer.abort();
    }
    if let Some(handle) = svc_handles.br_background_worker {
        handle.join().expect("BR background worker panic");
    }
    // Drain cop tasks while Tokio IO and resource metering are still available.
    drop(svc_handles.coprocessor_pool);
    if let Some(rep_scheduler) = &ctx.rep_scheduler {
        rep_scheduler.schedule(CdcMsg::Stop);
        if force {
            rep_scheduler.force_stop();
        }
    }
    if let Some(rep_handle) = svc_handles.rep_handle {
        rep_handle.join().expect("replication worker panic");
    }
    svc_handles
        .resource_metering_workers
        .into_iter()
        .for_each(|worker| worker.stop());
}

fn sleep_with_running(running: &Running, duration: Duration) {
    let mut remaining = duration;
    let tick = Duration::from_secs(1);
    while running.get() && !remaining.is_zero() {
        let sleep_dur = remaining.min(tick);
        std::thread::sleep(sleep_dur);
        remaining = remaining.saturating_sub(sleep_dur);
    }
}

fn apply_redact_info_log(security: &SecurityConfig) {
    let redact_info_log = security.redact_info_log.unwrap_or(false);
    log_wrappers::set_redact_info_log(redact_info_log);
}

fn run_prometheus_push(push_metrics_addr: String, push_metrics_interval: Duration) {
    let pod_name: String = std::env::var("HOSTNAME").unwrap_or_default();
    if pod_name.is_empty() {
        warn!("failed to get pod name, metrics push will be disabled");
        return;
    }
    let container_name: String =
        std::env::var("CONTAINER_NAME").unwrap_or("tikv-worker".to_owned());
    thread::spawn(move || {
        info!("start to push metrics to prometheus");
        loop {
            thread::sleep(push_metrics_interval);
            let res = prometheus::push_collector(
                "tikv-worker",
                labels! {"pod".to_owned() => pod_name.clone(), "container".to_owned() => container_name.clone()},
                &push_metrics_addr,
                vec![Box::new(LOAD_DATA_WRU_COST_COUNTER.clone())
                    as Box<dyn prometheus::core::Collector>],
                None,
            );
            if let Err(e) = res {
                error!("failed to push metrics to prometheus: {}", e);
            }
        }
    });
}

fn create_ia_ctx(
    config: &Config,
    dfs: Arc<dyn Dfs>,
    runtime: &tokio::runtime::Handle,
) -> Result<IaCtx, String> {
    if config.is_ia_enabled() {
        let ia_path = PathBuf::from(&config.data_dir).join("ia");

        let segment_path = ia_path.join("segment");
        fs::create_dir_all(&segment_path)
            .map_err(|err| format!("create segment path failed: {err:?}"))?;
        let mut opts = config
            .ia
            .to_manager_options(vec![segment_path])
            .map_err(|err| format!("build IA options failed: {err:?}"))?;
        opts.dynamic_capacity = false; // Always disable dynamic capacity.
        opts.runtime_disk_cache_enabled = true;

        let ia_mgr = IaManager::new(opts, dfs, None, runtime.clone().into())
            .map_err(|err| format!("create IA manager failed: {err:?}"))?;
        ia_mgr
            .set_disk_cache_enabled(config.ia_disk_cache_enabled)
            .map_err(|err| format!("set initial IA disk-cache mode failed: {err:?}"))?;

        let meta_path = ia_path.join("meta");
        fs::create_dir_all(&meta_path)
            .map_err(|err| format!("create meta path failed: {err:?}"))?;
        Ok(IaCtx::Enabled(ia_mgr, Arc::new(vec![meta_path])))
    } else {
        Ok(IaCtx::disabled(&config.ia))
    }
}

fn run_local_gc(config: &Config, ia_ctx: &IaCtx, running: Running) {
    if let IaCtx::Enabled(ia_mgr, meta_path) = ia_ctx {
        let mut local_gc_runner =
            LocalGcRunner::new(config.local_gc.clone(), ia_mgr.clone(), meta_path.clone());
        thread::spawn(move || local_gc_runner.run(running));
    }
}

pub struct CloudWorker {
    config: Config,
    config_file_path: Option<PathBuf>,
    thread_pool: Arc<AsyncSafeRuntime>,
    threads_cnt: usize,
    hyper_runtime: Arc<AsyncSafeRuntime>,
    pd: Arc<dyn PdClient>,

    server_handle: Option<thread::JoinHandle<()>>,
    ctx: Option<Arc<server::Context>>,
    svc_handles: Option<ServiceHandles>,

    close_tx: oneshot::Sender<()>,
    close_rx: Option<oneshot::Receiver<()>>,
    running_ctl: RunningController,
    encryption_key_manager: Arc<cloud_encryption::EncryptionKeyManager>,
}

impl CloudWorker {
    pub fn new(
        config: Config,
        config_file_path: Option<PathBuf>,
        threads_cnt: usize,
        pd: Arc<dyn PdClient>,
    ) -> Self {
        let thread_pool = Arc::new(AsyncSafeRuntime::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .worker_threads(threads_cnt)
                .thread_name("worker-server")
                .with_sys_hooks()
                .build()
                .unwrap(),
        ));
        let hyper_runtime = Arc::new(AsyncSafeRuntime::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_name("hyper-server")
                .build()
                .unwrap(),
        ));
        let (close_tx, close_rx) = oneshot::channel();
        let encryption_key_manager = Arc::new(cloud_encryption::EncryptionKeyManager::new());
        CloudWorker {
            config,
            config_file_path,
            thread_pool,
            threads_cnt,
            hyper_runtime,
            pd,
            server_handle: None,
            ctx: None,
            svc_handles: None,
            close_tx,
            close_rx: Some(close_rx),
            running_ctl: RunningController::default(),
            encryption_key_manager,
        }
    }

    pub fn addr(&self) -> &str {
        self.config.addr.as_str()
    }

    pub fn start(&mut self) {
        let close_rx = self.close_rx.take().expect("already started");

        let (server, ctx, svc_handles) = start_server(
            self.config.clone(),
            self.config_file_path.clone(),
            self.thread_pool.clone(),
            self.threads_cnt,
            self.hyper_runtime.clone(),
            self.pd.clone(),
            &self.running_ctl,
            self.encryption_key_manager.clone(),
        );
        let addr = self.addr().to_string();
        info!("{} cloud_worker server start", addr; "config" => ?self.config);

        let handle = self.hyper_runtime.handle().clone();
        let server_handle = thread::spawn(move || {
            handle.block_on(async move {
                tokio::select! {
                    _ = close_rx => {
                        info!("{} cloud_worker server shutdown", addr);
                    }
                    res = server => {
                        if let Err(e) = res {
                            error!("{} cloud_worker server error: {:?}", addr, e);
                        } else {
                            info!("{} cloud_worker server graceful shutdown", addr);
                        }
                    }
                }
            })
        });
        self.server_handle = Some(server_handle);
        self.ctx = Some(ctx);
        self.svc_handles = Some(svc_handles);
    }

    pub fn shutdown(self) {
        self.shutdown_opt(false);
    }

    pub fn shutdown_opt(mut self, force: bool) {
        self.running_ctl.stop();
        if let Some(handle) = self.server_handle.take() {
            if self.close_tx.send(()).is_err() {
                warn!("notify shutdown failed");
            }
            handle.join().unwrap();
        }
        if let Some(handles) = self.svc_handles.as_mut() {
            if let Some(handle) = handles.br_background_worker.take() {
                handle.join().expect("BR background worker panic");
            }
        }
        if let Some(ctx) = self.ctx.as_ref() {
            let stopped = self
                .thread_pool
                .handle()
                .block_on(ctx.ia_ctx.shutdown_disk_cache(Duration::from_secs(5)));
            if !stopped {
                warn!("IA disk-cache cleanup did not stop before shutdown deadline");
            }
        }
        // Keep one synchronous owner of `Context` until the Hyper service
        // thread has fully exited. `Context` owns managers such as
        // `EncryptionKeyManager`, `LoadDataManager`, and `NativeBrManager`,
        // which in turn own Tokio runtimes. `shutdown_runtimes!` only handles
        // the top-level runtimes when their `Arc`s are unique; it does not fix
        // a later async-held `Arc<Context>` becoming the last owner of a nested
        // runtime. Drop `ctx` here so the final release happens on this
        // synchronous shutdown path rather than inside a Hyper task.
        if let Some((ctx, svc_handles)) = self.ctx.take().zip(self.svc_handles.take()) {
            stop_services(ctx, svc_handles, force);
        }
        // Final shutdown sequence for all background tasks (centralized macro)
        shutdown_runtimes!(self.hyper_runtime, self.thread_pool);
    }

    #[cfg(feature = "testexport")]
    pub fn random_force_shutdown(self, ratio: f64) {
        use rand::{Rng, thread_rng};
        let force = thread_rng().gen_bool(ratio);
        self.shutdown_opt(force);
    }
}

fn spawn_br_background_worker(
    br_manager: Arc<NativeBrManager>,
    ia_ctx: IaCtx,
    path: Option<PathBuf>,
    running: Running,
) -> thread::JoinHandle<()> {
    std::thread::Builder::new()
        .name("br-bg-worker".into())
        .spawn_wrapper(move || {
            info!("start br background worker");
            while running.get() {
                if let Some(path) = path.as_ref() {
                    reload_worker_config(&br_manager, &ia_ctx, path);
                }

                br_manager.cleanup_expired_restores();

                sleep_with_running(&running, BACKGROUND_WORKER_INTERVAL);
            }
        })
        .unwrap()
}

fn reload_worker_config(br_manager: &NativeBrManager, ia_ctx: &IaCtx, path: &Path) {
    match std::fs::read(path) {
        Ok(data) => match toml::from_slice::<Config>(&data) {
            Ok(config) => {
                // IA reload errors must not prevent the existing BR update.
                if let Err(err) = apply_worker_ia_config(ia_ctx, &config) {
                    error!("failed to reload worker IA config"; "path" => ?path, "err" => %err);
                }
                br_manager.update_native_br_config(config.native_br);
            }
            Err(e) => error!("failed to parse config file {:?}", e),
        },
        Err(e) => error!("failed to read config file {:?}", e),
    }
}

/// Reload memory capacity and disk mode on the existing manager.
/// Apply memory first so invalid capacity cannot change disk mode, and enabling
/// disk uses the updated capacity. IA disabled at startup stays disabled.
fn apply_worker_ia_config(ia_ctx: &IaCtx, config: &Config) -> Result<(), String> {
    if let IaCtx::Enabled(ia_mgr, _) = ia_ctx {
        ia_mgr
            .update_memory_cache_capacity(config.ia.mem_cap)
            .map_err(|err| format!("{err:?}"))?;
        ia_mgr
            .set_disk_cache_enabled(config.ia_disk_cache_enabled)
            .map_err(|err| format!("{err:?}"))?;
    }
    Ok(())
}

fn get_rg_config_from_pd(
    pd_client: &Arc<dyn PdClient>,
    runtime: &tokio::runtime::Runtime,
) -> Result<ResourceGroupConfig, error::Error> {
    let configs =
        runtime.block_on(pd_client.load_global_config_by_path(RG_CONFIG_PATH.to_string()))?;
    if let Some(config) = configs.get(RG_CONFIG_PATH) {
        let rg_config = serde_json::from_slice(config)?;
        Ok(rg_config)
    } else {
        Err(error::Error::PdError(
            pd_client::Error::GlobalConfigNotFound("ru config not found".to_string()),
        ))
    }
}

fn ttl_secs_to_i64(ttl: ReadableDuration) -> i64 {
    let secs = ttl.as_secs();
    if secs > i64::MAX as u64 {
        i64::MAX
    } else {
        secs as i64
    }
}

fn init_load_data_config(
    config: &Config,
    pd_client: &Arc<dyn PdClient>,
    runtime: &tokio::runtime::Runtime,
) -> LoadDataConfig {
    let load_data = &config.load_data;
    let mut load_data_config = LoadDataConfig::default();
    load_data_config.enable_checkpoint = true;
    load_data_config.checksum_type = config.checksum_type;
    load_data_config.cancelled_task_expire_secs = ttl_secs_to_i64(load_data.cancelled_task_ttl);
    load_data_config.finished_task_expire_secs = ttl_secs_to_i64(load_data.finished_task_ttl);
    load_data_config.idle_task_expire_secs = ttl_secs_to_i64(load_data.idle_task_ttl);

    let is_load_data_worker = std::env::var(LOAD_DATA_WORKER_ENV).is_ok();
    if is_load_data_worker {
        let worker_num = std::env::var(LOAD_DATA_WORKER_WORKER_NUM_ENV)
            .unwrap()
            .parse()
            .unwrap();
        load_data_config.kvpairs_worker_num = worker_num;
        load_data_config.building_worker_num = worker_num;
    }

    // Prefer the deprecated top-level `report-wru` when present for backward
    // compatibility, otherwise use the canonical `[load-data] report-wru`.
    let report_wru = config.report_wru.unwrap_or(load_data.report_wru);
    let rg_config = if report_wru {
        let rg_config = get_rg_config_from_pd(pd_client, runtime)
            .unwrap_or_else(|e| panic!("failed to ru config: {:?}", e));
        info!("get rg config from pd: {:?}", rg_config);
        Some(rg_config)
    } else {
        None
    };

    load_data_config.rg_config = rg_config;
    load_data_config
}

pub(crate) fn get_all_stores_except_tiflash(
    pd_client: &Arc<dyn PdClient>,
) -> Result<Vec<Store>, pd_client::Error> {
    Ok(pd_client
        .get_all_stores(true)?
        .into_iter()
        .filter(|s| {
            !s.get_labels().iter().any(|l| {
                // including "tiflash" & "tiflash_compute"
                l.key.to_lowercase() == "engine" && l.value.to_lowercase().starts_with("tiflash")
            })
        })
        .collect())
}

fn register_compactor_to_all_stores(
    pd: Arc<dyn PdClient>,
    dfs: Arc<dyn Dfs>,
    remote_url: String,
    security_mgr: Arc<SecurityManager>,
) {
    let all_stores = match get_all_stores_except_tiflash(&pd) {
        Ok(stores) => stores,
        Err(e) => {
            error!("failed to get all stores {:?}", e);
            return;
        }
    };
    let start_time = Instant::now();
    let stores_len = all_stores.len();
    let (tx, rx) = std::sync::mpsc::sync_channel(stores_len);
    for store in all_stores {
        let tx = tx.clone();
        let remote_url = remote_url.clone();
        let security_mgr = security_mgr.clone();
        dfs.get_runtime().spawn(async move {
            tx.send(register_compactor_to_store(store, remote_url.clone(), security_mgr).await)
                .unwrap();
        });
    }
    let mut finish_cnt = 0;
    for _ in 0..stores_len {
        let ok = rx.recv().unwrap();
        if ok {
            finish_cnt += 1;
        }
    }
    let elapsed = start_time.saturating_elapsed();
    let remain = stores_len - finish_cnt;
    info!(
        "register compactor to {} stores in {:?}, remain {} stores",
        stores_len, elapsed, remain
    );
}

async fn register_compactor_to_store(
    store: Store,
    remote_url: String,
    security_mgr: Arc<SecurityManager>,
) -> bool {
    let uri = security_mgr
        .build_uri(format!("{}/kvengine/compactor", store.status_address))
        .unwrap();
    let client = security_mgr.http_client(hyper::Client::builder()).unwrap();
    let req = hyper::Request::builder()
        .method(hyper::Method::POST)
        .uri(uri)
        .body(hyper::Body::from(remote_url))
        .expect("request builder");
    match client.request(req).await {
        Ok(resp) => {
            let ok = resp.status() == hyper::StatusCode::OK;
            if !ok {
                error!(
                    "failed to register compactor to store";
                    "store" => ?store, "status" => ?resp.status()
                );
            }
            ok
        }
        Err(err) => {
            error!("failed to register compactor to store"; "store" => ?store, "err" => ?err);
            false
        }
    }
}

#[macro_use]
extern crate serde_derive;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    pub addr: String,
    pub update_interval: ReadableDuration,
    pub log_file: String,
    pub log_level: String,
    pub data_dir: String,
    pub register: bool,
    pub cop_addr: String,
    pub cop_block_cache_size: ReadableSize,
    // Used to calculate block cache capacity of items. Should be the same as tikv-server.
    pub cop_block_size: ReadableSize,
    // Used to determine if the file is expired on the remote dfs cache.
    pub cop_remote_dfs_cache_ttl: ReadableDuration,
    // When the coprocessor response reached this value, we update paging_size to return early.
    pub cop_max_resp_size: ReadableSize,
    /// Compatibility override for TiKV HTTP remote-offload requests from
    /// versions that still send the `u32::MAX` paging sentinel. Non-partition
    /// TopN limits above this value bypass TopN. Zero disables both DAG parsing
    /// and rewriting. New deployments should use TiKV's corresponding remote
    /// coprocessor configuration instead.
    pub cop_topn_max_pushdown_rows: u64,
    // The thread pool size is cpu_cores * thread_pool_size_factor,
    pub thread_pool_size_factor: f64,
    pub checksum_type: ChecksumType,

    /// Deprecated: moved to `[load-data] report-wru`. Kept for backward
    /// compatibility with existing configs; when set, it overrides
    /// `load_data.report_wru`. Not re-serialized, so dumped configs use the
    /// new location.
    #[serde(skip_serializing)]
    pub report_wru: Option<bool>,

    pub txn_chunk_target_block_size: usize,

    pub push_metrics_addr: String,
    pub push_metrics_interval: ReadableDuration,

    /// Enable columnar reader. Default is false.
    pub read_columnar: bool,

    pub memory_upper_threshold: AbsoluteOrPercentSize,

    /// Allow IA disk-backed promotions. Reloaded from the startup config file
    /// on the existing worker background loop; defaults to true. False keeps
    /// IA memory caching enabled and asynchronously drains disk entries.
    /// `ia.disk-cap` remains the capacity budget used when disk is enabled.
    pub ia_disk_cache_enabled: bool,

    /// Hard upper bound on heap-resident SST `Bytes` flowing through the
    /// cop-worker IA-disabled read path. When this budget is reached, new
    /// downloads wait with backoff; if the wait budget is exhausted, the
    /// request fails with HTTP 503 so TiKV retries elsewhere. Accepts
    /// "10GiB" or "60%".
    ///
    /// Coverage: the quota only tracks reads whose caller provides a size
    /// hint (SST downloads on the cop-worker path). Reads without a size
    /// hint (Schema / TxnChunk / Fts) bypass the quota and are counted by
    /// `kv_engine_strict_file_memory_quota_nohint_fallback_total`.
    /// These file types are expected to stay low-volume; sustained growth
    /// on that counter means they now contribute meaningful bytes and the
    /// quota no longer fully bounds total SST `Bytes` memory.
    pub strict_file_memory_quota: AbsoluteOrPercentSize,
    /// Max time a cop-worker SST download waits for the strict file memory
    /// quota to free before failing the request with HTTP 503 so TiKV
    /// retries elsewhere. Default 2 s is chosen as ~1–2 memory-quota
    /// turnover windows (typical cop task holds a `Bytes` for 100 ms–
    /// several seconds): short enough to shed load fast under sustained
    /// pressure, long enough to ride through momentary spikes.
    ///
    /// The wait is per file, but `shard.rs::prepare_file` runs all files of
    /// one cop task concurrently via `runtime.spawn`. So the per-task added
    /// latency is `max` across files (~2 s), not `sum` (~N × 2 s). Tokio
    /// scheduling overhead is sub-millisecond and well below 2 s, so total
    /// added latency is on the order of a few seconds — far below the 60 s
    /// cop deadline.
    ///
    /// If production metrics show
    /// `kv_engine_strict_file_memory_quota_wait_timeout` fires too often,
    /// raise this.
    pub strict_file_memory_quota_wait_timeout: ReadableDuration,

    /// Collect per-keyspace fair-pool metrics. Startup-only and disabled by
    /// default because each active worker/keyspace pair adds histogram series.
    pub coprocessor_keyspace_metrics: bool,

    // Embedded configurations must be placed at the end of the struct.
    // Otherwise, it will fail to serialize to toml.
    pub pd: pd_client::Config,
    pub security: SecurityConfig,
    pub dfs: DFSConfig,
    pub native_br: NativeBrConfig,
    pub worker_scaler: WorkerScalerConfig,
    /// Startup-only HTTP coprocessor scheduling. No worker CPU cap is
    /// supported.
    pub coprocessor_fairness: tikv::config::FairnessConfig,
    pub coprocessor_limiter: CoprocessorLimiterConfig,
    pub compaction_limiter: CompactionLimiterConfig,
    pub write_sst_limiter: WriteSstLimiterConfig,
    pub load_data: LoadDataWorkerConfig,
    pub schema_manager: SchemaManagerConfig,
    pub txn_chunk_manager: TxnChunkManagerConfig,

    /// Enable IA by setting `!data_dir.is_empty() && ia.mem_cap > 0 &&
    /// ia.disk_cap > 0`.
    pub ia: IaConfig,

    pub local_gc: LocalGcConfig,
    pub replication_worker: ReplicationWorkerConfig,
    pub memory: MemoryConfig,
    pub memory_profile_auto_dump: MemoryProfileAutoDumpConfig,
    pub resource_metering: resource_metering::Config,
    pub black_list: BlackListConfigWithReqTypes,
    /// Observes the disk backing `data_dir`; requires a restart to change.
    pub io_capacity: tikv::storage::config::IoCapacityConfig,
    // Note: Fields of simple (not structure) type can not be the last. Otherwise serializing the
    // config will meet the "ValueAfterTable" error.
    // See https://docs.rs/toml/0.5.11/toml/ser/enum.Error.html#variant.ValueAfterTable.
}

impl Default for Config {
    fn default() -> Self {
        let mut pd = pd_client::Config::default();
        pd.endpoints.clear();
        let block_cache_size = SysQuota::memory_limit_in_bytes() * 2 / 10;
        Config {
            addr: String::from("0.0.0.0:19000"),
            pd,
            security: SecurityConfig::default(),
            update_interval: ReadableDuration::minutes(10),
            dfs: DFSConfig::default(),
            log_file: String::default(),
            log_level: String::default(),
            data_dir: String::default(),
            register: false,
            native_br: NativeBrConfig::default(),
            cop_addr: String::from("0.0.0.0:9500"),
            cop_block_cache_size: ReadableSize(block_cache_size),
            cop_block_size: ReadableSize::kb(32),
            cop_remote_dfs_cache_ttl: ReadableDuration::minutes(10),
            cop_max_resp_size: ReadableSize::mb(32),
            cop_topn_max_pushdown_rows: COP_TOPN_MAX_PUSHDOWN_ROWS_DEFAULT,
            thread_pool_size_factor: 1.0,
            worker_scaler: WorkerScalerConfig::default(),
            checksum_type: ChecksumType::Crc32,
            report_wru: None,
            coprocessor_fairness: Default::default(),
            coprocessor_keyspace_metrics: false,
            coprocessor_limiter: CoprocessorLimiterConfig::default(),
            compaction_limiter: CompactionLimiterConfig::default(),
            write_sst_limiter: WriteSstLimiterConfig::default(),
            load_data: LoadDataWorkerConfig::default(),
            schema_manager: SchemaManagerConfig::default(),
            txn_chunk_manager: TxnChunkManagerConfig::default(),
            txn_chunk_target_block_size: txn_chunk::TARGET_BLOCK_SIZE_DEF,
            ia: IaConfig::disabled(),
            push_metrics_addr: String::default(),
            push_metrics_interval: ReadableDuration::secs(30),
            read_columnar: false,
            memory_upper_threshold: AbsoluteOrPercentSize::Percent(80.0),
            ia_disk_cache_enabled: true,
            // Only the IA-disabled tikv-worker honors this quota; it never fills
            // the cop block cache, so 80% is a safe bound that keeps memory
            // utilization high.
            strict_file_memory_quota: AbsoluteOrPercentSize::Percent(80.0),
            strict_file_memory_quota_wait_timeout: ReadableDuration::secs(2),
            local_gc: LocalGcConfig::default(),
            replication_worker: ReplicationWorkerConfig::default(),
            memory: Default::default(),
            memory_profile_auto_dump: Default::default(),
            resource_metering: Default::default(),
            black_list: BlackListConfigWithReqTypes::default(),
            io_capacity: Default::default(),
        }
    }
}

impl Config {
    pub fn to_backup_config(&self) -> BackupConfig {
        let tolerate_err = usize::from(self.native_br.backup_tolerate_err);
        BackupConfig {
            pd: self.pd.clone(),
            security: self.security.clone(),
            dfs: self.dfs.clone(),
            tolerate_err,
            timeout: self.native_br.instant_backup_timeout / 2,
            backup_delay: self.native_br.backup_delay,
            backup_ts_wait_timeout: self.native_br.backup_ts_wait_timeout,
            backup_ts_ttl: self.native_br.backup_ts_ttl,
            backup_pd_meta_watch_cache_enabled: self.native_br.backup_pd_meta_watch_cache_enabled,
            backup_pd_meta_watch_cache_progress_timeout: self
                .native_br
                .backup_pd_meta_watch_cache_progress_timeout,
            #[cfg(feature = "testexport")]
            skip_keyspace_meta: self.native_br.backup_skip_keyspace_meta,
        }
    }

    pub fn to_restore_config(&self) -> RestoreConfig {
        let tolerate_err = usize::from(self.native_br.restore_tolerate_err);
        RestoreConfig {
            pd: self.pd.clone(),
            security: self.security.clone(),
            dfs: self.dfs.clone(),
            timeout_wait_flush: self.native_br.restore_timeout_wait_flush,
            timeout_restore_snapshot: self.native_br.restore_timeout_restore_snapshot,
            restore_snapshot_concurrency: self.native_br.restore_snapshot_concurrency,
            timeout_fetch_wal: self.native_br.restore_timeout_fetch_wal,
            timeout_pd_control: self.native_br.restore_timeout_pd_control,
            max_retry: self.native_br.restore_max_retry,
            store_concurrency: self.native_br.restore_store_concurrency,
            tolerate_err,
            strict_tolerate: self.native_br.restore_strict_tolerate,
            coarse_split_regions_factor: self.native_br.restore_coarse_split_regions_factor,
            online_snapshot_max_unaligned_voter_peers: self
                .native_br
                .online_snapshot_max_unaligned_voter_peers,
            online_snapshot_attempt_timeout: self.native_br.online_snapshot_attempt_timeout,
            online_snapshot_capture_concurrency: self.native_br.online_snapshot_capture_concurrency,
            online_snapshot_placement_concurrency: self
                .native_br
                .online_snapshot_placement_concurrency,
            lower_memory: self.native_br.lower_memory,
            cache_for_decompressed_wal_chunks: self
                .native_br
                .restore_cache_for_decompressed_wal_chunks,
            ..Default::default()
        }
    }

    pub fn validate(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        coprocessor_pool::pool_config(
            self.coprocessor_fairness,
            1,
            self.coprocessor_keyspace_metrics,
        )?;
        self.coprocessor_limiter.validate()?;
        self.compaction_limiter.validate()?;
        self.write_sst_limiter.validate()?;
        self.memory_profile_auto_dump.validate()?;
        self.resource_metering.validate()?;
        Ok(())
    }

    pub fn is_remote_cop_enabled(&self) -> bool {
        !self.addr.is_empty() || !self.cop_addr.is_empty()
    }

    pub fn is_ia_enabled(&self) -> bool {
        self.is_remote_cop_enabled()
            && !self.data_dir.is_empty()
            && (!self.ia.mem_cap.is_zero() && !self.ia.disk_cap.is_zero())
    }
}

struct ServiceHandles {
    io_capacity_observer: Option<tokio::task::JoinHandle<()>>,
    coprocessor_pool: Option<coprocessor_pool::CoprocessorPool>,
    rep_handle: Option<thread::JoinHandle<()>>,
    br_background_worker: Option<thread::JoinHandle<()>>,
    resource_metering_workers: Vec<Box<dyn Stop>>,
}

trait Stop {
    fn stop(self: Box<Self>);
}

impl<T: fmt::Display + Send + 'static> Stop for LazyWorker<T> {
    fn stop(self: Box<Self>) {
        self.stop_worker();
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use kvengine::{
        dfs::{FileType, InMemFs, Options},
        ia::types::{FileSegmentIdent, FileSegmentPosition},
    };
    use tikv_util::sys::SysQuota;

    use super::*;

    #[test]
    fn test_worker_config_reload_toggles_disk_cache_and_keeps_br_reload_independent() {
        struct ReloadTestPd;
        impl PdClient for ReloadTestPd {}
        impl security::GetSecurityManager for ReloadTestPd {}

        let runtime = Arc::new(AsyncSafeRuntime::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap(),
        ));
        let dir = tempfile::tempdir().unwrap();
        let segment_dir = dir.path().join("ia/segment");
        fs::create_dir_all(&segment_dir).unwrap();
        let ident = FileSegmentIdent::new(42, 0, 1);
        let cached_path = segment_dir.join(ident.local_filename());
        fs::write(&cached_path, b"x").unwrap();
        let mut config = Config::default();
        config.data_dir = dir.path().to_str().unwrap().into();
        config.ia.mem_cap = 2_u64.into();
        config.ia.disk_cap = 100_u64.into();
        config.ia.segment_size = 1;
        config.ia.freq_update_interval = ReadableDuration::ZERO;
        let dfs = Arc::new(InMemFs::new());
        runtime.handle().block_on(async {
            dfs.create(
                42,
                Bytes::from_static(b"x"),
                Options::default().with_type(FileType::Sst),
            )
            .await
            .unwrap();
            dfs.create(
                43,
                Bytes::from_static(b"yzvw"),
                Options::default().with_type(FileType::Sst),
            )
            .await
            .unwrap();
        });
        let ia_ctx = create_ia_ctx(&config, dfs.clone(), runtime.handle()).unwrap();
        let IaCtx::Enabled(mgr, _) = &ia_ctx else {
            panic!("IA must be enabled");
        };
        let br = NativeBrManager::new(
            runtime.clone(),
            Arc::new(ReloadTestPd),
            dfs,
            dir.path().join("br"),
            cloud_encryption::MasterKey::new(&[1; 32]),
            config.clone(),
        );
        runtime.handle().block_on(async {
            mgr.flush_tasks(Duration::from_secs(5)).await.unwrap();
            assert!(matches!(
                mgr.segment_cached_position(ident),
                FileSegmentPosition::InStore
            ));
            let config_path = dir.path().join("worker.toml");
            let reload = |config: &Config| {
                fs::write(&config_path, toml::to_string(config).unwrap()).unwrap();
                reload_worker_config(&br, &ia_ctx, &config_path);
            };

            // Read the same file loader used by the existing background loop.
            config.ia_disk_cache_enabled = false;
            config.ia.mem_cap = 4_u64.into();
            config.native_br.restore_task_ttl = ReadableDuration::secs(2);
            reload(&config);
            mgr.flush_tasks(Duration::from_secs(5)).await.unwrap();
            let disabled = mgr.disk_cache_status();
            assert!(!disabled.enabled);
            assert!(!mgr.contains_segment(ident));
            assert_eq!(
                disabled.transition,
                kvengine::ia::manager::DiskCacheTransition::Stable
            );
            assert!(!cached_path.exists());
            assert_eq!(
                br.config.read().unwrap().native_br.restore_task_ttl,
                ReadableDuration::secs(2)
            );
            let handle = mgr
                .get_segment_handle(ident, FileType::Sst, None, false)
                .await
                .unwrap();
            let mut bytes = [0; 1];
            handle.into_inner().read_at(&mut bytes, 0).unwrap();
            assert_eq!(&bytes, b"x");
            mgr.flush_tasks(Duration::from_secs(5)).await.unwrap();
            assert!(!cached_path.exists());
            reload_worker_config(&br, &ia_ctx, &config_path);
            assert_eq!(mgr.disk_cache_status(), disabled);

            // A bad capacity cannot enable disk, but BR reload must still work.
            config.ia_disk_cache_enabled = true;
            config.ia.mem_cap = 0_u64.into();
            config.native_br.restore_task_ttl = ReadableDuration::secs(3);
            reload(&config);
            assert_eq!(mgr.disk_cache_status(), disabled);
            assert_eq!(
                br.config.read().unwrap().native_br.restore_task_ttl,
                ReadableDuration::secs(3)
            );
            fs::write(&config_path, "ia-disk-cache-enabled = invalid").unwrap();
            reload_worker_config(&br, &ia_ctx, &config_path);
            assert_eq!(mgr.disk_cache_status(), disabled);

            // Re-enable on the same manager and prove a fresh hot entry can save.
            config.ia.mem_cap = 2_u64.into();
            reload(&config);
            let enabled = mgr.disk_cache_status();
            assert!(enabled.enabled);
            assert_eq!(enabled.generation, disabled.generation + 1);
            reload_worker_config(&br, &ia_ctx, &config_path);
            assert_eq!(mgr.disk_cache_status(), enabled);
            let hot = FileSegmentIdent::new(43, 0, 1);
            for ident in [
                hot,
                hot,
                hot,
                FileSegmentIdent::new(43, 1, 2),
                FileSegmentIdent::new(43, 2, 3),
                FileSegmentIdent::new(43, 3, 4),
            ] {
                mgr.get_segment_handle(ident, FileType::Sst, None, false)
                    .await
                    .unwrap();
                mgr.flush_tasks(Duration::from_secs(5)).await.unwrap();
            }
            assert!(matches!(
                mgr.segment_cached_position(hot),
                FileSegmentPosition::InStore
            ));
            assert!(segment_dir.join(hot.local_filename()).exists());
            assert!(mgr.shutdown_disk_cache(Duration::from_secs(5)).await);
        });
    }

    #[test]
    fn test_ia_disk_cache_config_defaults_and_roundtrips() {
        let config: Config = toml::from_str("[ia]\nmem-cap = '4B'").unwrap();
        assert!(config.ia_disk_cache_enabled);
        let mut config = config;
        config.ia_disk_cache_enabled = false;
        let serialized = toml::to_string(&config).unwrap();
        let parsed: Config = toml::from_str(&serialized).unwrap();
        assert_eq!(parsed, config);
    }

    #[test]
    fn test_ia_config_reload_resizes_memory_with_disk_disabled() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.addr = "127.0.0.1:0".into();
        config.data_dir = dir.path().to_str().unwrap().into();
        config.ia.mem_cap = 4_u64.into();
        config.ia.disk_cap = 100_u64.into();
        config.ia.segment_size = 1;
        config.ia_disk_cache_enabled = false;
        let fs = Arc::new(InMemFs::new());
        runtime.block_on(async {
            fs.create(
                1,
                Bytes::from_static(b"abc"),
                Options::default().with_type(FileType::Sst),
            )
            .await
            .unwrap();
        });
        let ia_ctx = create_ia_ctx(&config, fs, runtime.handle()).unwrap();
        let IaCtx::Enabled(mgr, _) = &ia_ctx else {
            panic!("IA must be enabled at startup");
        };
        runtime.block_on(async {
            assert!(!mgr.disk_cache_status().enabled);
            mgr.flush_tasks(Duration::from_secs(5)).await.unwrap();
            let mode = mgr.disk_cache_status();
            let ident = FileSegmentIdent::new(1, 0, 3);
            mgr.get_segment_handle(ident, FileType::Sst, None, false)
                .await
                .unwrap();
            assert!(matches!(
                mgr.segment_cached_position(ident),
                FileSegmentPosition::InMem
            ));

            // Apply a config-file value on the same manager, ignoring startup fields.
            let updated: Config = toml::from_str(
                "ia-disk-cache-enabled = false\n[ia]\nmem-cap = '8B'\ndisk-cap = '0B'",
            )
            .unwrap();
            apply_worker_ia_config(&ia_ctx, &updated).unwrap();
            let handle = mgr
                .get_segment_handle(ident, FileType::Sst, None, false)
                .await
                .unwrap();
            let file = handle.into_inner();
            let mut bytes = [0; 3];
            file.read_at(&mut bytes, 0).unwrap();
            assert_eq!(&bytes, b"abc");
            drop(file);
            mgr.flush_tasks(Duration::from_secs(5)).await.unwrap();
            assert_eq!(mgr.disk_cache_status(), mode);

            // Invalid updates leave the working capacity intact.
            let invalid: Config = toml::from_str("[ia]\nmem-cap = '0B'").unwrap();
            assert!(apply_worker_ia_config(&ia_ctx, &invalid).is_err());
            mgr.get_segment_handle(ident, FileType::Sst, None, false)
                .await
                .unwrap();
            assert_eq!(mgr.disk_cache_status(), mode);
            let disabled = IaCtx::disabled(&config.ia);
            apply_worker_ia_config(&disabled, &updated).unwrap();
            assert!(matches!(disabled, IaCtx::Disabled(_)));
        });
    }

    #[test]
    fn test_apply_redact_info_log() {
        let key = b"\xAB \xCD";

        let mut security = SecurityConfig::default();
        security.redact_info_log = None;
        apply_redact_info_log(&security);
        assert_eq!(format!("{}", log_wrappers::Value::key(key)), "AB20CD");

        security.redact_info_log = Some(true);
        apply_redact_info_log(&security);
        assert_eq!(format!("{}", log_wrappers::Value::key(key)), "?");

        security.redact_info_log = Some(false);
        apply_redact_info_log(&security);
        assert_eq!(format!("{}", log_wrappers::Value::key(key)), "AB20CD");

        // Reset for other tests.
        log_wrappers::set_redact_info_log(false);
    }

    #[test]
    fn test_cop_cache_size_default() {
        let cfg = Config::default();
        let total_mem = SysQuota::memory_limit_in_bytes();
        assert_eq!(cfg.cop_block_cache_size, ReadableSize(total_mem * 2 / 10));
    }

    #[test]
    fn test_cop_cache_size_override() {
        let toml = r#"cop-block-cache-size = "1GiB""#;
        let cfg: Config = toml::from_str(toml).unwrap();
        assert_eq!(cfg.cop_block_cache_size, ReadableSize::gb(1));
    }

    #[test]
    fn test_cop_topn_max_pushdown_rows_config() {
        assert_eq!(Config::default().cop_topn_max_pushdown_rows, 0);

        let cfg: Config = toml::from_str("cop-topn-max-pushdown-rows = 12345").unwrap();
        assert_eq!(cfg.cop_topn_max_pushdown_rows, 12_345);
    }

    #[test]
    fn test_io_capacity_config() {
        let cfg: Config = toml::from_str("").unwrap();
        assert!(cfg.io_capacity.enabled);
        let cfg: Config = toml::from_str("[io-capacity]\nenabled = false").unwrap();
        assert!(!cfg.io_capacity.enabled);
        let cfg: Config = toml::from_str(&toml::to_string(&cfg).unwrap()).unwrap();
        assert!(!cfg.io_capacity.enabled);
    }

    #[test]
    fn test_load_data_ttl_secs_saturates_to_i64_max() {
        assert_eq!(
            ttl_secs_to_i64(ReadableDuration(Duration::from_secs(i64::MAX as u64))),
            i64::MAX
        );
        assert_eq!(
            ttl_secs_to_i64(ReadableDuration(Duration::from_secs(i64::MAX as u64 + 1))),
            i64::MAX
        );
    }

    #[test]
    fn test_deprecated_report_wru_is_not_serialized() {
        let toml = r#"
report-wru = true

[load-data]
report-wru = false
"#;
        let cfg: Config = toml::from_str(toml).unwrap();
        assert_eq!(cfg.report_wru, Some(true));
        assert!(!cfg.load_data.report_wru);

        let dumped = toml::to_string_pretty(&cfg).unwrap();
        assert!(!dumped.contains("\nreport-wru = true"));
        assert!(dumped.contains("[load-data]\nreport-wru = false"));
    }
}
