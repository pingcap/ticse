// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    borrow::Cow,
    cell::RefCell,
    collections::HashMap,
    fmt::{self, Display},
    future::Future,
    iter::FromIterator,
    marker::PhantomData,
    mem,
    ops::Deref,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use ::tracker::{
    GLOBAL_TRACKERS, INVALID_TRACKER_TOKEN, RequestInfo, RequestType, TrackedFuture, TrackerToken,
    get_tls_tracker_token, set_tls_tracker_token, with_tls_tracker,
};
use anyhow::anyhow;
use api_version::{KvFormat, dispatch_api_version};
use async_stream::try_stream;
use concurrency_manager::ConcurrencyManager;
use futures::{
    channel::{mpsc, oneshot},
    prelude::*,
    stream::FuturesUnordered,
};
use kvengine::{
    KvEngineConfig, SnapAccess,
    context::{IaCtx, SnapCtx},
};
use kvproto::{
    coprocessor as coppb, errorpb, kvrpcpb,
    kvrpcpb::{ScanDetailV2, TimeDetail, TimeDetailV2},
    metapb,
};
use online_config::ConfigManager;
use overload_protector::{CopTaskStats, OverloadProtector};
use protobuf::{CodedInputStream, Message};
use raftstore::{RegionInfoAccessor, coprocessor::RegionInfoProvider};
use resource_control::{
    CPU_THROTTLE_LOW_PRIORITY_DAG_CPU_TOKEN_WAIT_DURATION_HISTOGRAM,
    CPU_THROTTLE_LOW_PRIORITY_DAG_KEYSPACE_WAIT_DURATION_HISTOGRAM,
    CPU_THROTTLE_LOW_PRIORITY_DAG_REQUEST_ACTUAL_TO_ESTIMATED_RATIO_HISTOGRAM,
    CPU_THROTTLE_LOW_PRIORITY_DAG_REQUEST_CPU_TIME_HISTOGRAM,
    CPU_THROTTLE_LOW_PRIORITY_DAG_WAIT_DURATION_HISTOGRAM,
    CPU_THROTTLE_REQUEST_ACTUAL_TO_ESTIMATED_RATIO_HISTOGRAM,
    CPU_THROTTLE_REQUEST_CPU_TIME_HISTOGRAM, CPU_THROTTLE_REQUEST_DAG_MAIN_CPU_TIME_HISTOGRAM,
    CPU_TOKEN_RETRY_COUNT, CPU_TOKEN_WAIT_DURATION_HISTOGRAM, CpuTokenCheckFuture, CpuTokenError,
    CpuTokenHandle, KeyspaceReadLimiter, Metric, REQUEST_WAIT_HISTOGRAM_VEC, ReadLimiter, Resource,
    ResourceController, ResourceEvent, ResourcePublisher, Scope, Severity, ThrottleError,
};
use resource_metering::{
    FutureExt, ResourceMeteringTag, ResourceTagFactory, StreamExt, record_logical_read_bytes,
    record_network_in_bytes, record_network_out_bytes,
};
use security::SecurityManager;
use tidb_query_common::{
    error::StorageError,
    execute_stats::ExecSummary,
    storage::{FindRegionResult, RegionStorageAccessor, Result as StorageResult},
};
use tikv_alloc::trace::MemoryTraceGuard;
use tikv_kv::{ExtraRegionOverride, SnapshotExt};
use tikv_util::{
    codec::bytes::encode_bytes,
    config::VersionTrack,
    cpu_observe::CpuObserveFuture,
    deadline::{set_deadline_exceeded_busy_error, timeout_at},
    memory::{MemoryQuota, OwnedAllocated},
    metrics::{ServerIsBusyType, new_server_is_busy},
    quota_limiter::QuotaLimiter,
    store::find_peer,
    sys::SysQuota,
    time::{Instant, duration_to_us},
};
use tipb::{AnalyzeReq, AnalyzeType, ChecksumRequest, ChecksumScanOn, DagRequest, ExecType};
use tokio::sync::Semaphore;
use txn_types::{Lock, TsSet};

use crate::{
    coprocessor::{
        Error,
        cache::CachedRequestHandler,
        config_manager::CopConfigManager,
        interceptors::*,
        keyspace_cpu::report_keyspace_cpu_time,
        metrics::*,
        remote_dispatcher::{
            FallbackAdmission, FallbackAdmissionFuture, FallbackLocalAdmission, RemoteContext,
            RemoteRequest, RemoteThenLocalFallbackDagHandler,
            estimate_remote_dag_dispatch_extra_bytes, estimate_remote_db9_dispatch_extra_bytes,
            remote_cop_request_tag, try_remote_dag_handler, try_remote_db9_handler,
            unsupported_remote_db9_request_reason,
        },
        runtime_budget::CpuTokenRuntimeBudget,
        scan_limiter::{ScanLimiterRef, ScanRateLimiter},
        tracker::Tracker,
        *,
    },
    read_pool::{
        FairCpuTaskType, ReadPoolHandle, ReadPoolTaskOptions, ReadPoolTaskPollCpuRecorder,
        sync_read_pool_metrics_to_current_tracker,
    },
    rpc_worker::{CodecHandle, CodecTaskMetering},
    server::{Config, config::RpcWorkerRuntimeConfig},
    storage::{
        self, Engine, Snapshot,
        config::{ReadRescheduleOptions, StorageRuntimeConfig},
        kv::{self, SnapContext, with_tls_engine},
        mvcc::Error as MvccError,
        need_check_locks, need_check_locks_in_replica_read,
        txn::CloudStore,
    },
};

// Minimum interval between warning logs about additional CPU token checks.
const ADDITIONAL_CPU_TOKEN_WARN_INTERVAL_SECS: u64 = 5;
// Last warning log timestamp used to rate-limit warning log emission.
static LAST_ADDITIONAL_CPU_TOKEN_WARN_TIME_SECS: AtomicU64 = AtomicU64::new(0);

#[derive(Clone)]
pub struct CpuThrottleMetricsContext {
    pub(crate) keyspace_id: u32,
    pub(crate) region_id: u64,
    pub(crate) peer: Option<metapb::Peer>,
    pub(crate) request_type: RequestType,
    pub(crate) is_remote: bool,
    pub(crate) is_low_priority_dag: bool,
    pub(crate) estimated_cpu_us: Option<u64>,
    pub(crate) resource_publisher: Option<Arc<dyn ResourcePublisher>>,
    pub(crate) resource_debug: bool,
}

pub(crate) async fn run_with_cpu_token_check<T, F>(
    future: F,
    cpu_token_handle: Option<Arc<CpuTokenHandle>>,
    resource_debug: bool,
    keyspace_id: u32,
    region_id: u64,
) -> Result<(Duration, T)>
where
    F: Future<Output = T>,
{
    let runtime_token_config = cpu_token_handle
        .as_ref()
        .and_then(|h| h.get_runtime_config().map(|cfg| (h.clone(), cfg)));

    let (cpu_time, result) = if let Some((handle, (check_interval, threshold, per_allocation_us))) =
        runtime_token_config
    {
        if resource_debug {
            info!(
                "[CPU throttle] Token runtime management enabled for keyspace {}",
                keyspace_id;
                "check_interval_us" => check_interval.as_micros(),
                "threshold" => threshold,
                "per_allocation_us" => per_allocation_us,
            );
        }

        let check_future = CpuTokenCheckFuture::new(
            future,
            handle.clone(),
            check_interval,
            threshold,
            per_allocation_us,
        );

        let (cpu_time, check_result) = CpuObserveFuture::new(check_future).await;

        match check_result {
            Ok(inner_result) => (cpu_time, inner_result),
            Err(CpuTokenError::Timeout) => {
                tikv_util::warn!(
                    "[CPU throttle] Request timeout waiting for CPU tokens";
                    "keyspace_id" => keyspace_id,
                    "region_id" => region_id,
                    "allocated_us" => handle.allocated(),
                );
                return Err(Error::CpuThrottled(
                    "[CPU throttle] Request timeout waiting for CPU tokens".to_string(),
                ));
            }
        }
    } else {
        CpuObserveFuture::new(future).await
    };

    Ok((cpu_time, result))
}

pub(crate) fn finalize_cpu_throttle_metrics(
    metrics: &CpuThrottleMetricsContext,
    cpu_token_handle: &Arc<CpuTokenHandle>,
    cpu_time: Duration,
    record_actual_usage: bool,
) {
    let cpu_elapsed_us = cpu_time.as_micros() as u64;
    if record_actual_usage {
        cpu_token_handle.record_actual_usage(cpu_elapsed_us);
    }
    let keyspace_id_str = metrics.keyspace_id.to_string();
    CPU_THROTTLE_REQUEST_DAG_MAIN_CPU_TIME_HISTOGRAM
        .with_label_values(&[&keyspace_id_str])
        .observe(cpu_elapsed_us as f64 / 1_000_000.0);
    if record_actual_usage {
        CPU_THROTTLE_REQUEST_CPU_TIME_HISTOGRAM
            .with_label_values(&[&keyspace_id_str])
            .observe(cpu_elapsed_us as f64 / 1_000_000.0);
    }
    if metrics.is_low_priority_dag {
        CPU_THROTTLE_LOW_PRIORITY_DAG_REQUEST_CPU_TIME_HISTOGRAM
            .observe(cpu_elapsed_us as f64 / 1_000_000.0);
    }
    if let Some(estimated_cpu_us) = metrics.estimated_cpu_us {
        if estimated_cpu_us > 0 {
            let ratio = cpu_elapsed_us as f64 / estimated_cpu_us as f64;
            CPU_THROTTLE_REQUEST_ACTUAL_TO_ESTIMATED_RATIO_HISTOGRAM
                .with_label_values(&[&keyspace_id_str])
                .observe(ratio);
            if metrics.is_low_priority_dag {
                CPU_THROTTLE_LOW_PRIORITY_DAG_REQUEST_ACTUAL_TO_ESTIMATED_RATIO_HISTOGRAM
                    .observe(ratio);
            }
        }
    }

    // Final check: allocate more if needed (non-blocking).
    if record_actual_usage && cpu_elapsed_us > cpu_token_handle.allocated() {
        let additional_us = cpu_elapsed_us - cpu_token_handle.allocated();
        if !cpu_token_handle.allocate_more(additional_us) {
            let now_secs = Instant::now_coarse().second().max(0) as u64;
            if should_log_additional_cpu_token_warn(now_secs) {
                tikv_util::warn!(
                    "[CPU throttle] Failed to allocate additional CPU tokens after execution";
                    "keyspace_id" => metrics.keyspace_id,
                    "allocated_us" => cpu_token_handle.allocated(),
                    "actual_us" => cpu_elapsed_us,
                    "additional_needed_us" => additional_us,
                );
            }
        }
    }

    // Publish keyspace CPU metric before dropping the handle.
    if !record_actual_usage {
        return;
    }
    let actual_cpu_us = cpu_token_handle.actual_used();
    let cpu_time_secs = actual_cpu_us as f64 / 1_000_000.0;
    if let Some(resource_publisher) = &metrics.resource_publisher {
        if !metrics.is_remote
            && matches!(metrics.request_type, RequestType::CoprocessorDag)
            && actual_cpu_us > 0
        {
            if metrics.resource_debug {
                info!(
                    "[CPU throttle] Publishing keyspace CPU metric";
                    "keyspace_id" => metrics.keyspace_id,
                    "region_id" => metrics.region_id,
                    "peer" => ?metrics.peer,
                    "request_type" => ?metrics.request_type,
                    "is_remote" => metrics.is_remote,
                    "actual_cpu_us" => actual_cpu_us,
                    "cpu_time_secs" => cpu_time_secs,
                );
            }
            resource_publisher.publish(ResourceEvent::CollectMetric(Metric {
                resource: Resource::Cpu {
                    cpu_type: resource_control::CpuType::UnifiedReadPool,
                    cpu_time: cpu_time_secs,
                },
                scope: Scope::Keyspace {
                    keyspace_id: metrics.keyspace_id,
                },
                severity: Severity::Normal,
            }));
        }
    }
}

pub(crate) fn prepare_cpu_token_runtime_check(
    handler: &mut dyn RequestHandler,
    cpu_token_handle: Option<Arc<CpuTokenHandle>>,
    resource_debug: bool,
    keyspace_id: u32,
    region_id: u64,
) -> Option<Arc<CpuTokenHandle>> {
    let handle = cpu_token_handle?;
    if handle.get_runtime_config().is_some()
        && handler
            .set_copr_runtime_budget(Some(Arc::new(CpuTokenRuntimeBudget::new(handle.clone()))))
    {
        if resource_debug {
            info!(
                "[CPU throttle] DAG batch-level runtime management enabled";
                "keyspace_id" => keyspace_id,
                "region_id" => region_id,
            );
        }
        None
    } else {
        Some(handle)
    }
}

/// Coprocessor runs on the cop-worker is much cheaper than on the tikv-server.
/// Modify the size to reduce RU consumption.
const SIZE_DISCOUNT_PERCENT: usize = 50;

fn is_db9_index_scan_kind(scan_kind: kvproto::db9_coprocessor::Db9ScanKind) -> bool {
    matches!(
        scan_kind,
        kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindIndex
            | kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindIndexRange
            | kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindIndexBoundedRange
            | kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindInList
    )
}

fn db9_req_tag_from_scan_kind(scan_kind: kvproto::db9_coprocessor::Db9ScanKind) -> ReqTag {
    if is_db9_index_scan_kind(scan_kind) {
        ReqTag::db9_index
    } else {
        ReqTag::db9_select
    }
}

/// Fixed, low-cardinality top-level type of a remote coprocessor request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteCopRequestType {
    Dag,
    Db9,
    Analyze,
    Checksum,
    Unknown,
}

/// Returns the fixed, low-cardinality top-level type of a remote coprocessor
/// request without decoding its nested payload.
pub fn remote_cop_request_type(req: &coppb::Request) -> RemoteCopRequestType {
    match req.get_tp() {
        REQ_TYPE_DAG => RemoteCopRequestType::Dag,
        REQ_TYPE_DB9_DAG => RemoteCopRequestType::Db9,
        REQ_TYPE_ANALYZE => RemoteCopRequestType::Analyze,
        REQ_TYPE_CHECKSUM => RemoteCopRequestType::Checksum,
        _ => RemoteCopRequestType::Unknown,
    }
}

#[inline]
fn can_handle_by_cached_request<S: Snapshot>(snap: &S, req_ctx: &ReqContext) -> bool {
    req_ctx.cache_match_version.is_some()
        && req_ctx.cache_match_version == snap.ext().get_data_version()
}

#[inline]
fn is_low_priority_dag_request(
    read_limiter: &ReadLimiter,
    request_type: RequestType,
    priority: kvrpcpb::CommandPri,
) -> bool {
    matches!(request_type, RequestType::CoprocessorDag)
        && matches!(priority, kvrpcpb::CommandPri::Low)
        && read_limiter.is_low_priority_dag_cpu_throttle_enabled()
}

thread_local! {
    static LOCAL_COPR_CPU_STATS: RefCell<ThreadLocalKeyspaceCpuStats> = RefCell::new(ThreadLocalKeyspaceCpuStats::new());
}

#[inline]
fn should_log_additional_cpu_token_warn(now_secs: u64) -> bool {
    let mut last = LAST_ADDITIONAL_CPU_TOKEN_WARN_TIME_SECS.load(Ordering::Relaxed);
    loop {
        if now_secs.saturating_sub(last) < ADDITIONAL_CPU_TOKEN_WARN_INTERVAL_SECS {
            return false;
        }
        match LAST_ADDITIONAL_CPU_TOKEN_WARN_TIME_SECS.compare_exchange_weak(
            last,
            now_secs,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return true,
            Err(current) => last = current,
        }
    }
}

struct CoprReadPoolPollCpuRecorder {
    keyspace_id: u32,
    region_id: u64,
    resource_debug: bool,
    token_handle: Mutex<Option<Arc<CpuTokenHandle>>>,
    poll_cpu_us: AtomicU64,
    resource_publisher: Arc<dyn ResourcePublisher>,
}

impl fmt::Debug for CoprReadPoolPollCpuRecorder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoprReadPoolPollCpuRecorder")
            .field("keyspace_id", &self.keyspace_id)
            .field("region_id", &self.region_id)
            .field("poll_cpu_us", &self.poll_cpu_us.load(Ordering::Acquire))
            .finish_non_exhaustive()
    }
}

impl CoprReadPoolPollCpuRecorder {
    fn new(
        keyspace_id: u32,
        region_id: u64,
        resource_debug: bool,
        resource_publisher: Arc<dyn ResourcePublisher>,
    ) -> Self {
        Self {
            keyspace_id,
            region_id,
            resource_debug,
            token_handle: Mutex::new(None),
            poll_cpu_us: AtomicU64::new(0),
            resource_publisher,
        }
    }

    fn set_token_handle(&self, token_handle: Arc<CpuTokenHandle>) {
        *self.token_handle.lock().unwrap() = Some(token_handle);
    }
}

impl ReadPoolTaskPollCpuRecorder for CoprReadPoolPollCpuRecorder {
    fn observe_poll_cpu_time(&self, cpu_time: Duration) {
        self.poll_cpu_us
            .fetch_add(duration_to_us(cpu_time), Ordering::AcqRel);
    }
}

impl Drop for CoprReadPoolPollCpuRecorder {
    fn drop(&mut self) {
        // A synchronous decode can outlive the request deadline. Both tasks
        // own this recorder until they have added their last CPU sample.
        let poll_cpu_us = *self.poll_cpu_us.get_mut();
        if poll_cpu_us == 0 {
            return;
        }

        let keyspace_id = self.keyspace_id.to_string();
        CPU_THROTTLE_REQUEST_CPU_TIME_HISTOGRAM
            .with_label_values(&[&keyspace_id])
            .observe(poll_cpu_us as f64 / 1_000_000.0);

        if let Some(token_handle) = self.token_handle.get_mut().unwrap() {
            token_handle.record_actual_usage(poll_cpu_us);
            let actual_cpu_us = token_handle.actual_used();
            if actual_cpu_us > token_handle.allocated() {
                let additional_us = actual_cpu_us - token_handle.allocated();
                if !token_handle.allocate_more(additional_us) {
                    let now_secs = Instant::now_coarse().second().max(0) as u64;
                    if should_log_additional_cpu_token_warn(now_secs) {
                        tikv_util::warn!(
                            "[CPU throttle] Failed to allocate additional CPU tokens after read-pool task execution";
                            "keyspace_id" => self.keyspace_id,
                            "allocated_us" => token_handle.allocated(),
                            "actual_us" => actual_cpu_us,
                            "poll_cpu_us" => poll_cpu_us,
                            "additional_needed_us" => additional_us,
                        );
                    }
                }
            }
        }

        let cpu_time_secs = poll_cpu_us as f64 / 1_000_000.0;
        if self.resource_debug {
            info!(
                "[CPU throttle] Publishing read-pool task poll CPU metric";
                "keyspace_id" => self.keyspace_id,
                "region_id" => self.region_id,
                "actual_cpu_us" => poll_cpu_us,
                "cpu_time_secs" => cpu_time_secs,
            );
        }
        self.resource_publisher
            .publish(ResourceEvent::CollectMetric(Metric {
                resource: Resource::Cpu {
                    cpu_type: resource_control::CpuType::UnifiedReadPool,
                    cpu_time: cpu_time_secs,
                },
                scope: Scope::Keyspace {
                    keyspace_id: self.keyspace_id,
                },
                severity: Severity::Normal,
            }));
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DagPaging {
    Enabled,
    Disabled,
}

/// A pool to build and run Coprocessor request handlers.
#[derive(Clone)]
pub struct Endpoint<E: Engine> {
    /// The thread pool to run Coprocessor requests.
    read_pool: ReadPoolHandle,

    /// The pre-fairness global concurrency limiter for streaming coprocessor
    /// requests. It remains active on the non-fair YATP path to preserve
    /// existing behavior, while the fair path uses its keyspace-aware task
    /// limiter.
    ///
    /// Unary requests must not wait for this semaphore: a unary request may
    /// already hold shared resources (e.g. an IA segment loading lock) when it
    /// would wait for a permit, while a permit holder waits for that resource,
    /// which deadlocks.
    semaphore: Option<Arc<Semaphore>>,

    /// The memory quota for coprocessor requests.
    memory_quota: Arc<MemoryQuota>,

    concurrency_manager: ConcurrencyManager,

    region_info_accessor: Option<RegionInfoAccessor>,

    resource_tag_factory: ResourceTagFactory,

    /// The recursion limit when parsing Coprocessor Protobuf requests.
    recursion_limit: u32,

    batch_row_limit: usize,
    stream_batch_row_limit: usize,
    stream_channel_size: usize,

    /// The soft time limit of handling Coprocessor requests.
    max_handle_duration: Duration,

    slow_log_threshold: Duration,

    _phantom: PhantomData<E>,

    max_resp_size: Arc<AtomicU64>,

    remote_ctx: Option<RemoteContext>,

    remote_pool: Option<Arc<tokio::runtime::Runtime>>,

    /// Pre-fairness request admission controls. Both are `None` when
    /// keyspace fairness is enabled, making the bypass independent of online
    /// legacy configuration.
    quota_limiter: Option<Arc<QuotaLimiter>>,
    overload_protector: Option<OverloadProtector>,

    security_mgr: Arc<SecurityManager>,

    pub resource_publisher: Option<Arc<dyn ResourcePublisher>>,
    pub resource_controller: Option<ResourceController>,
    pub read_limiter: Option<ReadLimiter>,

    status_addr: String,

    storage_runtime_config: StorageRuntimeConfig,
}

/// The result of parsing a Coprocessor request.
pub struct ParseCopRequestResult<Snap> {
    req_tag: ReqTag,
    req_ctx: ReqContext,
    remote_dispatch_precharge_bytes: usize,
    handler_builder: RequestHandlerBuilder<Snap>,
}

type SharedOwnedAllocated = Arc<Mutex<OwnedAllocated>>;

impl<Snap> ParseCopRequestResult<Snap> {
    #[cfg(test)]
    pub fn default_for_test(handler_builder: RequestHandlerBuilder<Snap>) -> Self {
        Self {
            req_tag: ReqTag::test,
            req_ctx: ReqContext::default_for_test(),
            remote_dispatch_precharge_bytes: 0,
            handler_builder,
        }
    }
}

impl<E: Engine> tikv_util::AssertSend for Endpoint<E> {}

impl<E: Engine> Endpoint<E> {
    async fn allocate_dag_cpu_tokens(
        req_ctx: &ReqContext,
        read_limiter: &ReadLimiter,
        keyspace_read_limiter: Option<&KeyspaceReadLimiter>,
        resource_dry_run: bool,
        resource_debug: bool,
        priority: kvrpcpb::CommandPri,
    ) -> Result<(Option<Arc<CpuTokenHandle>>, Option<u64>)> {
        // This helper is for local DAG admission only. The call site is responsible
        // for gating on `!is_remote` and `request_type == CoprocessorDag`.
        let is_low_priority_dag =
            is_low_priority_dag_request(read_limiter, RequestType::CoprocessorDag, priority);

        let mut low_priority_keyspace_wait_duration = Duration::ZERO;
        if is_low_priority_dag {
            if let Some(keyspace_read_limiter) = keyspace_read_limiter {
                let wait_time = if resource_dry_run {
                    keyspace_read_limiter.take_wait_time()
                } else {
                    keyspace_read_limiter
                        .wait_with_deadline(req_ctx.deadline.to_std_instant())
                        .await?
                };
                REQUEST_WAIT_HISTOGRAM_VEC
                    .with_label_values(&["read"])
                    .observe(wait_time.as_secs_f64());
                low_priority_keyspace_wait_duration = wait_time;
                CPU_THROTTLE_LOW_PRIORITY_DAG_KEYSPACE_WAIT_DURATION_HISTOGRAM
                    .observe(wait_time.as_secs_f64());
                if resource_debug && !wait_time.is_zero() {
                    info!(
                        "resource control keyspace {}, region {}, task {}, mock {} sleep {:?} for DAG request",
                        req_ctx.context.get_keyspace_id(),
                        req_ctx.context.region_id,
                        req_ctx.context.task_id,
                        resource_dry_run,
                        wait_time
                    );
                }
            }
        }

        let Some(cpu_throttle_manager) = read_limiter.get_cpu_throttle_manager() else {
            return Ok((None, None));
        };

        let keyspace_id = req_ctx.context.get_keyspace_id();
        read_limiter.register_keyspace_for_service_limit(keyspace_id);
        let estimated_cpu_us = if is_low_priority_dag {
            cpu_throttle_manager.get_estimated_cpu_per_low_priority_dag_request_us(keyspace_id)
        } else {
            cpu_throttle_manager.get_estimated_cpu_per_request_us(keyspace_id)
        };
        let request_deadline = req_ctx.deadline.to_std_instant();
        let keyspace_id_str = keyspace_id.to_string();

        let allocation_start = std::time::Instant::now();
        let mut retry_count = 0u64;

        loop {
            let allocation_result = if is_low_priority_dag {
                cpu_throttle_manager.try_allocate_low_priority_dag(
                    keyspace_id,
                    estimated_cpu_us,
                    request_deadline,
                )
            } else {
                cpu_throttle_manager.try_allocate(keyspace_id, estimated_cpu_us, request_deadline)
            };
            match allocation_result {
                Ok(handle) => {
                    let handle = Arc::new(handle);

                    let wait_duration = allocation_start.elapsed();
                    CPU_TOKEN_WAIT_DURATION_HISTOGRAM
                        .with_label_values(&[&keyspace_id_str, "success"])
                        .observe(wait_duration.as_secs_f64());
                    if is_low_priority_dag {
                        let total_wait_duration =
                            low_priority_keyspace_wait_duration + wait_duration;
                        CPU_THROTTLE_LOW_PRIORITY_DAG_CPU_TOKEN_WAIT_DURATION_HISTOGRAM
                            .with_label_values(&["success"])
                            .observe(wait_duration.as_secs_f64());
                        CPU_THROTTLE_LOW_PRIORITY_DAG_WAIT_DURATION_HISTOGRAM
                            .with_label_values(&["success"])
                            .observe(total_wait_duration.as_secs_f64());
                    }

                    if retry_count > 0 {
                        CPU_TOKEN_RETRY_COUNT
                            .with_label_values(&[&keyspace_id_str])
                            .inc_by(retry_count);
                    }

                    if resource_debug {
                        info!(
                            "[CPU throttle] Token allocated for keyspace {}, estimated_cpu_us: {}, wait_duration: {:?}, retries: {}",
                            keyspace_id, estimated_cpu_us, wait_duration, retry_count
                        );
                    }
                    return Ok((Some(handle), Some(estimated_cpu_us)));
                }
                Err(err) => {
                    if resource_dry_run {
                        if resource_debug {
                            info!(
                                "[CPU throttle] (dry_run): {:?} for keyspace {}",
                                err, keyspace_id
                            );
                        }
                        // Match the old behavior: in dry-run mode we don't block, and we
                        // don't treat the (expected) allocation failure as an admission event.
                        return Ok((None, None));
                    }

                    let now = std::time::Instant::now();
                    if now >= request_deadline {
                        let wait_duration = allocation_start.elapsed();
                        let timeout_duration =
                            request_deadline.saturating_duration_since(allocation_start);
                        CPU_TOKEN_WAIT_DURATION_HISTOGRAM
                            .with_label_values(&[&keyspace_id_str, "timeout"])
                            .observe(wait_duration.as_secs_f64());
                        if is_low_priority_dag {
                            let total_wait_duration =
                                low_priority_keyspace_wait_duration + wait_duration;
                            CPU_THROTTLE_LOW_PRIORITY_DAG_CPU_TOKEN_WAIT_DURATION_HISTOGRAM
                                .with_label_values(&["timeout"])
                                .observe(wait_duration.as_secs_f64());
                            CPU_THROTTLE_LOW_PRIORITY_DAG_WAIT_DURATION_HISTOGRAM
                                .with_label_values(&["timeout"])
                                .observe(total_wait_duration.as_secs_f64());
                        }

                        if retry_count > 0 {
                            CPU_TOKEN_RETRY_COUNT
                                .with_label_values(&[&keyspace_id_str])
                                .inc_by(retry_count);
                        }

                        if resource_debug {
                            info!(
                                "[CPU throttle] Request deadline exceeded";
                                "keyspace_id" => keyspace_id,
                                "region_id" => req_ctx.context.region_id,
                                "timeout_duration" => ?timeout_duration,
                                "wait_duration" => ?wait_duration,
                                "retry_count" => retry_count,
                                "estimated_cpu_us" => estimated_cpu_us,
                                "error" => ?err,
                            );
                        }

                        let err_msg = match err {
                            ThrottleError::GlobalCpuExhausted => {
                                "[CPU throttle] Global CPU quota exhausted (timeout waiting for tokens)".to_string()
                            }
                            ThrottleError::LowPriorityDagGlobalCpuExhausted => {
                                "[CPU throttle] Low priority DAG global CPU quota exhausted (timeout waiting for tokens)".to_string()
                            }
                            ThrottleError::KeyspaceCpuExhausted => {
                                format!(
                                    "[CPU throttle] Keyspace {} CPU quota exhausted (timeout waiting for tokens)",
                                    keyspace_id
                                )
                            }
                            ThrottleError::KeyspaceFairShareExceeded { .. } => {
                                format!(
                                    "[CPU throttle] Keyspace {} exceeded fair share allocation (timeout waiting for tokens)",
                                    keyspace_id
                                )
                            }
                            ThrottleError::KeyspaceCpuExhaustedNoBurst { .. } => {
                                format!(
                                    "[CPU throttle] Keyspace {} CPU quota exhausted and burst not allowed (timeout waiting for tokens)",
                                    keyspace_id
                                )
                            }
                            ThrottleError::RequestTimeout => {
                                format!(
                                    "[CPU throttle] Keyspace {} request timeout during CPU token allocation",
                                    keyspace_id
                                )
                            }
                        };
                        return Err(Error::CpuThrottled(err_msg));
                    }

                    let retry_at = cpu_throttle_manager
                        .allocation_retry_at(keyspace_id, &err)
                        .min(request_deadline);
                    let wait_duration = retry_at.saturating_duration_since(now);
                    if resource_debug {
                        info!(
                            "[CPU throttle] Token allocation failed for keyspace {}, waiting {:?} before retry: {:?}",
                            keyspace_id, wait_duration, err
                        );
                    }
                    retry_count += 1;
                    tikv_util::retry::sleep_async(wait_duration).await;
                }
            }
        }
    }
    pub fn new(
        cfg: &Config,
        read_pool: ReadPoolHandle,
        concurrency_manager: ConcurrencyManager,
        region_info_accessor: Option<RegionInfoAccessor>,
        resource_tag_factory: ResourceTagFactory,
        security_mgr: Arc<SecurityManager>,
    ) -> Self {
        let semaphore = read_pool
            .uses_coprocessor_concurrency_limiter()
            .then(|| Arc::new(Semaphore::new(cfg.end_point_max_concurrency)));
        let memory_quota = Arc::new(MemoryQuota::new(cfg.end_point_memory_quota.0 as _));
        register_coprocessor_memory_quota_metrics(memory_quota.clone());
        let status_addr = if cfg.advertise_status_addr.is_empty() {
            cfg.status_addr.clone()
        } else {
            cfg.advertise_status_addr.clone()
        };
        Self {
            read_pool,
            semaphore,
            memory_quota,
            concurrency_manager,
            region_info_accessor,
            resource_tag_factory,
            recursion_limit: cfg.end_point_recursion_limit,
            batch_row_limit: cfg.end_point_batch_row_limit,
            stream_batch_row_limit: cfg.end_point_stream_batch_row_limit,
            stream_channel_size: cfg.end_point_stream_channel_size,
            max_handle_duration: cfg.end_point_request_max_handle_duration.0,
            slow_log_threshold: cfg.end_point_slow_log_threshold.0,
            _phantom: Default::default(),
            remote_ctx: None,
            remote_pool: None,
            quota_limiter: None,
            overload_protector: None,
            security_mgr,
            resource_publisher: None,
            resource_controller: None,
            read_limiter: None,
            status_addr,
            max_resp_size: Arc::new(AtomicU64::new(cfg.cop_max_resp_size.0)),
            storage_runtime_config: StorageRuntimeConfig::default(),
        }
    }

    /// Installs the startup-gated pre-fairness admission controls.
    pub fn set_legacy_admission_controls(
        &mut self,
        quota_limiter: Option<Arc<QuotaLimiter>>,
        overload_protector: Option<OverloadProtector>,
    ) {
        self.quota_limiter = quota_limiter;
        self.overload_protector = overload_protector;
    }

    pub fn config_manager(&self) -> Box<dyn ConfigManager> {
        Box::new(CopConfigManager::new(
            self.max_resp_size.clone(),
            self.memory_quota.clone(),
        ))
    }

    /// Builds the remote coprocessor context from the provided configuration.
    ///
    /// The context captures the current resource controller's total CPU
    /// monitor. Installing a resource controller after this call does not
    /// update the context. Use [`Self::configure_remote_coprocessor`] when
    /// configuring both.
    pub fn set_remote_url(&mut self, kvengine_config: Arc<VersionTrack<KvEngineConfig>>) {
        let worker_threads = (SysQuota::cpu_cores_quota() as usize / 4).max(2);
        let pool = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(worker_threads)
                .enable_all()
                .thread_name_fn(|| {
                    static ATOMIC_ID: AtomicUsize = AtomicUsize::new(0);
                    let id = ATOMIC_ID.fetch_add(1, Ordering::SeqCst);
                    format!("remote_coprocessor_{}", id)
                })
                .build()
                .unwrap(),
        );
        self.remote_ctx = Some(RemoteContext::new(
            kvengine_config,
            self.security_mgr.clone(),
            pool.handle().clone(),
            self.resource_controller
                .as_ref()
                .map(|controller| controller.total_cpu_monitor()),
            self.status_addr.clone(),
        ));
        self.remote_pool = Some(pool);
    }

    /// Shares the server's RPC codec dispatcher with the configured remote
    /// coprocessor endpoint. Response bodies that wait for the dispatcher are
    /// charged to this endpoint's memory quota.
    pub fn set_remote_coprocessor_codec(
        &mut self,
        handle: CodecHandle,
        config: RpcWorkerRuntimeConfig,
    ) {
        if let Some(remote_ctx) = &mut self.remote_ctx {
            remote_ctx.set_rpc_codec(handle, config, Arc::clone(&self.memory_quota));
        }
    }

    /// Configures the resource controller before building the remote
    /// coprocessor context.
    ///
    /// `RemoteContext` captures the controller's total CPU monitor when it is
    /// built, so the controller must be installed first for load-aware
    /// dispatch to receive CPU signals.
    pub fn configure_remote_coprocessor(
        &mut self,
        kvengine_config: Arc<VersionTrack<KvEngineConfig>>,
        controller: ResourceController,
    ) {
        self.set_resource_controller(controller);
        self.set_remote_url(kvengine_config);
    }

    /// Shares storage settings that can change online with local coprocessor
    /// requests.
    pub fn set_storage_runtime_config(&mut self, config: StorageRuntimeConfig) {
        self.storage_runtime_config = config;
    }

    /// Installs the resource controller used by the coprocessor endpoint.
    ///
    /// This does not update an existing remote coprocessor context. Use
    /// [`Self::configure_remote_coprocessor`] when configuring both so the
    /// context captures the controller's total CPU monitor.
    pub fn set_resource_controller(&mut self, mut controller: ResourceController) {
        self.resource_publisher = Some(controller.publisher());
        self.read_limiter = controller.get_read_limiter();
        info!(
            "Coprocessor endpoint set resource controller, read_limiter: {}, debug: {}",
            self.read_limiter.is_some(),
            controller.get_debug()
        );
        self.resource_controller = Some(controller);
    }

    fn check_memory_locks(
        concurrency_manager: &ConcurrencyManager,
        req_ctx: &ReqContext,
    ) -> Result<()> {
        check_memory_locks_for_ranges(concurrency_manager, req_ctx, &req_ctx.ranges)
    }

    fn parse_request_and_check_memory_locks(
        &self,
        req: coppb::Request,
        peer: Option<String>,
        is_streaming: bool,
        dag_paging: DagPaging,
        max_resp_size: u64,
        worker_addr: Option<Arc<str>>,
    ) -> Result<ParseCopRequestResult<E::Snap>> {
        let api_version = req.get_context().get_api_version();
        dispatch_api_version!(
            api_version,
            {
                self.parse_request_and_check_memory_locks_impl::<API>(
                    req,
                    peer,
                    is_streaming,
                    dag_paging,
                    max_resp_size,
                    worker_addr,
                )
            },
            Err(box_err!(
                "API V3 is not supported on the cloud-engine branch"
            ))
        )
    }

    /// Parse the raw `Request` to create `RequestHandlerBuilder` and
    /// `ReqContext`. Returns `Err` if fails.
    ///
    /// It also checks if there are locks in memory blocking this read request.
    fn parse_request_and_check_memory_locks_impl<F: KvFormat>(
        &self,
        mut req: coppb::Request,
        peer: Option<String>,
        is_streaming: bool,
        dag_paging: DagPaging,
        max_resp_size: u64,
        worker_addr: Option<Arc<str>>,
    ) -> Result<ParseCopRequestResult<E::Snap>> {
        // Filter before constructing ReqContext, checking memory locks, or
        // serializing the request for remote execution. Keep this request's
        // decision stable across subsequent online configuration changes.
        self.storage_runtime_config
            .lock_hints()
            .filter(req.mut_context());
        fail_point!("coprocessor_parse_request", |_| Err(box_err!(
            "unsupported tp (failpoint)"
        )));
        // Keep this request's range-scan reschedule policy stable if an online
        // update arrives while it is running. CloudStore snapshots its own
        // settings when the corresponding read operation starts.
        let storage_runtime_config = self.storage_runtime_config.clone();
        let read_reschedule_options = storage_runtime_config.read_reschedule().snapshot();
<<<<<<< HEAD
        let cop_req = if self
            .remote_ctx
            .as_ref()
            .and_then(RemoteContext::active_worker_addr)
            .is_some()
            && (req.get_tp() == REQ_TYPE_ANALYZE || req.get_tp() == REQ_TYPE_CHECKSUM)
        {
=======
        let remote =
            worker_addr.and_then(|url| self.remote_ctx.clone().map(|context| (context, url)));
        let remote_analyze_request =
            (remote.is_some() && req.get_tp() == REQ_TYPE_ANALYZE).then(|| req.clone());
        let cop_req = if remote.is_some() && req.get_tp() == REQ_TYPE_CHECKSUM {
>>>>>>> 424ac4e5c5 (coprocessor: fall back to the coprocessor worker for ANALYZE and CHECKSUM (#7357))
            req.write_to_bytes().unwrap()
        } else {
            Vec::new()
        };
        let (context, data, ranges, mut start_ts) = (
            req.take_context(),
            req.take_data(),
            req.take_ranges().to_vec(),
            req.get_start_ts(),
        );
        let cache_match_version = if req.get_is_cache_enabled() {
            Some(req.get_cache_if_match_version())
        } else {
            None
        };

        let mut input = CodedInputStream::from_bytes(&data);
        input.set_recursion_limit(self.recursion_limit);

        let req_ctx: ReqContext;
        let req_tag: ReqTag;
        let builder: RequestHandlerBuilder<E::Snap>;
        let mut remote_dispatch_precharge_bytes = 0;
        match req.get_tp() {
            REQ_TYPE_DAG => {
                let mut dag = DagRequest::default();
                box_try!(dag.merge_from(&mut input));
                let mut table_scan = false;
                let mut is_desc_scan = false;
                if let Some(scan) = dag.get_executors().iter().next() {
                    table_scan = scan.get_tp() == ExecType::TypeTableScan;
                    if table_scan {
                        is_desc_scan = scan.get_tbl_scan().get_desc();
                    } else {
                        is_desc_scan = scan.get_idx_scan().get_desc();
                    }
                }
                if start_ts == 0 {
                    start_ts = dag.get_start_ts_fallback();
                }
                req_tag = if table_scan {
                    ReqTag::select
                } else {
                    ReqTag::index
                };
                // Batch children cannot return a continuation, and retrying a
                // child can interrupt the top request's continuation.
                let allow_paging = dag_paging == DagPaging::Enabled;
                let remote_ctx = if allow_paging {
                    self.remote_ctx.clone()
                } else {
                    None
                };
                let lazy_remote_pattern = remote_ctx
                    .as_ref()
                    .filter(|ctx| {
                        ctx.remote_worker_provider
                            .get(context.get_keyspace_id(), 0)
                            .is_some()
                    })
                    .and_then(|ctx| ctx.extract(context.get_keyspace_id(), &ranges, &dag));
                req_ctx = ReqContext::new(
                    context,
                    ranges,
                    self.max_handle_duration,
                    peer,
                    Some(is_desc_scan),
                    start_ts.into(),
                    cache_match_version,
                    lazy_remote_pattern,
                );
                let scan_limiter = self.build_scan_limiter(&req_ctx);
                with_tls_tracker(|tracker| {
                    tracker.req_info.request_type = RequestType::CoprocessorDag;
                    tracker.req_info.start_ts = start_ts;
                });

                Endpoint::<E>::check_memory_locks(&self.concurrency_manager, &req_ctx)?;

                let batch_row_limit = self.get_batch_row_limit(is_streaming);
                let paging_size = match req.get_paging_size() {
                    i if i != 0 && allow_paging => Some(i),
                    _ => None,
                };
                let paging_size_bytes = match req.get_paging_size_bytes() {
                    i if i != 0 && allow_paging => Some(i),
                    _ => None,
                };
                if !is_streaming {
                    remote_dispatch_precharge_bytes = estimate_remote_dag_dispatch_extra_bytes(
                        &dag,
                        &req_ctx,
                        remote_ctx.as_ref(),
                        paging_size,
                    );
                }
                let region_info_accessor = self.region_info_accessor.clone();
                let concurrency_manager = self.concurrency_manager.clone();
                let quota_limiter = self.quota_limiter.clone();
                let fallback_read_limiter = self.read_limiter.clone();
                let fallback_resource_publisher = self.resource_publisher.clone();
                let fallback_fair_global_cpu_gate_active =
                    self.can_use_fair_global_cpu_gate_for_dag();
                let (fallback_resource_enabled, fallback_resource_dry_run, fallback_resource_debug) =
                    self.resource_controller
                        .as_ref()
                        .map(|controller| {
                            (
                                controller.get_enabled(),
                                controller.get_dry_run(),
                                controller.get_debug(),
                            )
                        })
                        .unwrap_or_default();
                builder = Box::new(move |snap, req_ctx| {
                    let remote_handler = if is_streaming {
                        None
                    } else {
                        try_remote_dag_handler(
                            snap.get_kvengine_snap(),
                            &dag,
                            req_ctx,
                            remote_ctx,
                            paging_size,
                        )
                    };
                    let remote_tag = snap
                        .get_kvengine_snap()
                        .map(|snap| remote_cop_request_tag(snap, req_ctx))
                        .unwrap_or_else(|| "remote_dag".to_owned());

                    let local_req_ctx = req_ctx.clone();
                    let local_region_info_accessor = region_info_accessor.clone();
                    let local_concurrency_manager = concurrency_manager.clone();
                    let local_scan_limiter = scan_limiter.clone();
                    let local_quota_limiter = quota_limiter.clone();
                    let local_max_resp_size = if allow_paging {
                        max_resp_size
                    } else {
                        u64::MAX
                    };
                    let local_paging_size = paging_size;
                    let local_paging_size_bytes = paging_size_bytes;
                    let local_is_cache_enabled = req.get_is_cache_enabled();
                    let local_batch_row_limit = batch_row_limit;
                    let local_start_ts = start_ts;
                    let local_builder = move || {
                        let data_version = snap.ext().get_data_version();
                        let store = CloudStore::new(
                            snap,
                            local_start_ts,
                            local_req_ctx.bypass_locks.clone(),
                            local_req_ctx.access_locks.clone(),
                            !local_req_ctx.context.get_not_fill_cache(),
                            // Only cache-enabled DAG requests need CloudStore to
                            // track hidden newer MVCC data for can_be_cached.
                            local_is_cache_enabled,
                            storage_runtime_config.clone(),
                        );
                        dag::DagHandlerBuilder::new(
                            dag,
                            local_req_ctx.ranges.clone(),
                            store,
                            ExtraSnapStoreAccessor::<E>::new(
                                local_req_ctx.clone(),
                                local_region_info_accessor,
                                local_concurrency_manager,
                                storage_runtime_config.clone(),
                            ),
                            local_req_ctx.deadline,
                            local_batch_row_limit,
                            local_is_cache_enabled,
                            local_paging_size,
                            local_paging_size_bytes,
                            local_max_resp_size,
                            read_reschedule_options.range_scan(),
                        )
                        .quota_limiter(local_quota_limiter)
                        .scan_limiter(local_scan_limiter)
                        .data_version(data_version)
                        .build::<F>()
                    };

                    if let Some(handler) = remote_handler {
                        with_tls_tracker(|tracker| {
                            // Remote handlers must mark the request before returning so the
                            // endpoint keeps the remote dispatch precharge instead of refunding
                            // it as a local request.
                            tracker.req_info.is_remote = true;
                        });
                        let fallback_admission = Self::build_dag_fallback_admission(
                            req_ctx,
                            fallback_read_limiter.clone(),
                            fallback_resource_publisher.clone(),
                            fallback_resource_enabled,
                            fallback_resource_dry_run,
                            fallback_resource_debug,
                            fallback_fair_global_cpu_gate_active,
                        );
                        return Ok(RemoteThenLocalFallbackDagHandler::new(
                            handler,
                            Box::new(local_builder),
                            fallback_admission,
                            remote_tag,
                        )
                        .into_boxed());
                    }
                    local_builder()
                });
            }
            REQ_TYPE_DB9_DAG => {
                let mut db9 = kvproto::db9_coprocessor::Db9DagRequest::default();
                if let Err(err) = db9.merge_from(&mut input) {
                    let err = Error::Other(err.to_string());
                    return Err(err);
                }
                req_tag = db9_req_tag_from_scan_kind(db9.get_scan().get_kind());
                req_ctx = {
                    ReqContextInner::new(
                        context,
                        ranges,
                        self.max_handle_duration,
                        peer,
                        Some(db9.get_scan().get_desc()),
                        start_ts.into(),
                        // DB9 does not populate the normal DAG cache metadata, so
                        // it must not use the generic request-cache fast path.
                        None,
                        None,
                    )
                    .into()
                };
                with_tls_tracker(|tracker| {
                    tracker.req_info.request_type = RequestType::CoprocessorDag;
                    tracker.req_info.start_ts = start_ts;
                });

                Endpoint::<E>::check_memory_locks(&self.concurrency_manager, &req_ctx)?;

                let remote_ctx = self.remote_ctx.clone();
                if !is_streaming {
                    remote_dispatch_precharge_bytes = estimate_remote_db9_dispatch_extra_bytes(
                        &db9,
                        &req_ctx,
                        remote_ctx.as_ref(),
                    );
                }
                let concurrency_manager = self.concurrency_manager.clone();
                builder = Box::new(move |snap, req_ctx| {
                    if !is_streaming {
                        if let Some(handler) = try_remote_db9_handler(
                            snap.get_kvengine_snap(),
                            &db9,
                            req_ctx,
                            remote_ctx,
                        ) {
                            with_tls_tracker(|tracker| {
                                // Remote handlers must mark the request before returning so the
                                // endpoint keeps the remote dispatch precharge instead of refunding
                                // it as a local request.
                                tracker.req_info.is_remote = true;
                            });
                            return Ok(handler);
                        }
                    }
                    let extra_storage_accessor = ExtraSnapStoreAccessor::<E>::new(
                        req_ctx.clone(),
                        None,
                        concurrency_manager.clone(),
                        storage_runtime_config.clone(),
                    );
                    db9::Db9DagHandler::new(
                        db9,
                        snap,
                        req_ctx,
                        max_resp_size,
                        extra_storage_accessor,
                        storage_runtime_config.clone(),
                    )
                    .map(|h| h.into_boxed())
                });
            }
            REQ_TYPE_ANALYZE => {
                let mut analyze = AnalyzeReq::default();
                box_try!(analyze.merge_from(&mut input));
                if start_ts == 0 {
                    start_ts = analyze.get_start_ts_fallback();
                }

                req_tag = match analyze.get_tp() {
                    AnalyzeType::TypeIndex | AnalyzeType::TypeCommonHandle => ReqTag::analyze_index,
                    AnalyzeType::TypeColumn | AnalyzeType::TypeMixed => ReqTag::analyze_table,
                    AnalyzeType::TypeFullSampling => ReqTag::analyze_full_sampling,
                    AnalyzeType::TypeSampleIndex => unimplemented!(),
                };
                req_ctx = ReqContext::new(
                    context,
                    ranges,
                    self.max_handle_duration,
                    peer,
                    None,
                    start_ts.into(),
                    cache_match_version,
                    None,
                );
                with_tls_tracker(|tracker| {
                    tracker.req_info.request_type = RequestType::CoprocessorAnalyze;
                    tracker.req_info.start_ts = start_ts;
                });

                Endpoint::<E>::check_memory_locks(&self.concurrency_manager, &req_ctx)?;

<<<<<<< HEAD
                let remote_req = RemoteRequest {
                    cop_req,
                    ..Default::default()
                };
                let remote_ctx = self.remote_ctx.clone();
                let quota_limiter = self.quota_limiter.clone();
                builder = Box::new(move |snap, req_ctx| {
                    statistics::analyze::AnalyzeContext::<_, F>::new_with_quota(
=======
                let remote = remote_analyze_request.zip(remote);
                let memory_quota = Arc::clone(&self.memory_quota);
                let resource_tag_factory = self.resource_tag_factory.clone();
                builder = Box::new(move |snap, req_ctx| {
                    if let Some((request, (remote_ctx, worker_url))) = remote {
                        with_tls_tracker(|tracker| tracker.req_info.is_remote = true);
                        return RemoteAnalyzeHandler::new(
                            snap,
                            request,
                            req_ctx,
                            remote_ctx,
                            worker_url,
                            memory_quota,
                            resource_tag_factory,
                        )
                        .map(RequestExecution::RemoteAnalyze);
                    }
                    statistics::analyze::AnalyzeContext::<_, F>::new(
>>>>>>> 424ac4e5c5 (coprocessor: fall back to the coprocessor worker for ANALYZE and CHECKSUM (#7357))
                        analyze,
                        req_ctx.ranges.clone(),
                        start_ts,
                        snap,
                        req_ctx,
                        quota_limiter,
                        remote_ctx,
                        remote_req,
                        storage_runtime_config.clone(),
                    )
                    .map(|h| h.into_boxed())
                });
            }
            REQ_TYPE_CHECKSUM => {
                let mut checksum = ChecksumRequest::default();
                box_try!(checksum.merge_from(&mut input));
                let table_scan = checksum.get_scan_on() == ChecksumScanOn::Table;
                if start_ts == 0 {
                    start_ts = checksum.get_start_ts_fallback();
                }

                req_tag = if table_scan {
                    ReqTag::checksum_table
                } else {
                    ReqTag::checksum_index
                };
                req_ctx = ReqContext::new(
                    context,
                    ranges,
                    self.max_handle_duration,
                    peer,
                    None,
                    start_ts.into(),
                    cache_match_version,
                    None,
                );
                with_tls_tracker(|tracker| {
                    tracker.req_info.request_type = RequestType::CoprocessorChecksum;
                    tracker.req_info.start_ts = start_ts;
                });

                Endpoint::<E>::check_memory_locks(&self.concurrency_manager, &req_ctx)?;

                let (remote_ctx, worker_url) = remote.unzip();
                let remote_req = RemoteRequest {
                    cop_req,
                    worker_url: worker_url.unwrap_or_default(),
                    ..Default::default()
                };
                builder = Box::new(move |snap, req_ctx| {
                    checksum::ChecksumContext::new(
                        checksum,
                        req_ctx.ranges.clone(),
                        start_ts,
                        snap,
                        req_ctx,
                        remote_ctx,
                        remote_req,
                        storage_runtime_config.clone(),
                    )
                    .map(|h| h.into_boxed())
                });
            }
            tp => return Err(box_err!("unsupported tp {}", tp)),
        };

        Ok(ParseCopRequestResult {
            req_tag,
            req_ctx,
            remote_dispatch_precharge_bytes,
            handler_builder: builder,
        })
    }

    /// Get the batch row limit configuration.
    #[inline]
    fn get_batch_row_limit(&self, is_streaming: bool) -> usize {
        if is_streaming {
            self.stream_batch_row_limit
        } else {
            self.batch_row_limit
        }
    }

    fn build_scan_limiter(&self, req_ctx: &ReqContext) -> Option<ScanLimiterRef> {
        self.resource_controller.as_ref().and_then(|controller| {
            if !controller.get_enabled() {
                return None;
            }
            let keyspace_id = req_ctx.context.get_keyspace_id();
            let region_id = req_ctx.context.region_id;
            let task_id = req_ctx.context.task_id;
            let dry_run = controller.get_dry_run();
            let debug = controller.get_debug();
            self.read_limiter
                .as_ref()
                .and_then(|read_limiter| read_limiter.get_limiter(keyspace_id))
                .map(|limiter| {
                    Arc::new(ScanRateLimiter::new(
                        limiter,
                        req_ctx.deadline.to_std_instant(),
                        dry_run,
                        debug,
                        keyspace_id,
                        region_id,
                        task_id,
                    )) as ScanLimiterRef
                })
        })
    }

    fn add_ranges_to_snap_context(ctx: &ReqContext, snap_ctx: &mut SnapContext<'_>) {
        // Need to pass start_ts and ranges to check memory locks for replica read
        for r in &ctx.ranges {
            let start_key = txn_types::Key::from_raw(r.get_start());
            let end_key = txn_types::Key::from_raw(r.get_end());
            let mut key_range = kvrpcpb::KeyRange::default();
            key_range.set_start_key(start_key.into_encoded());
            key_range.set_end_key(end_key.into_encoded());
            snap_ctx.key_ranges.push(key_range);
        }
    }

    #[inline]
    fn async_snapshot(
        engine: &mut E,
        req_ctx: &ReqContext,
    ) -> impl std::future::Future<Output = Result<E::Snap>> {
        let mut snap_ctx = SnapContext {
            pb_ctx: &req_ctx.context,
            start_ts: Some(req_ctx.txn_start_ts),
            ..Default::default()
        };
        if need_check_locks_in_replica_read(&req_ctx.context) {
            Self::add_ranges_to_snap_context(req_ctx, &mut snap_ctx);
        }
        kv::snapshot(engine, snap_ctx).map_err(Error::from)
    }

    fn build_dag_fallback_admission(
        req_ctx: &ReqContext,
        read_limiter: Option<ReadLimiter>,
        resource_publisher: Option<Arc<dyn ResourcePublisher>>,
        resource_enabled: bool,
        resource_dry_run: bool,
        resource_debug: bool,
        fair_global_cpu_gate_active: bool,
    ) -> Option<FallbackAdmission> {
        if !resource_enabled
            || !read_limiter
                .as_ref()
                .is_some_and(ReadLimiter::is_legacy_read_limiter_allowed)
        {
            return None;
        }

        let keyspace_read_limiter = read_limiter
            .as_ref()
            .and_then(|limiter| limiter.get_limiter(req_ctx.context.get_keyspace_id()));
        let req_ctx = req_ctx.clone();
        Some(Box::new(move || {
            Box::pin(async move {
                let (handle, estimated_cpu_us_opt) = if fair_global_cpu_gate_active {
                    (None, None)
                } else if let Some(read_limiter) = read_limiter.as_ref() {
                    Self::allocate_dag_cpu_tokens(
                        &req_ctx,
                        read_limiter,
                        keyspace_read_limiter.as_ref(),
                        resource_dry_run,
                        resource_debug,
                        req_ctx.context.get_priority(),
                    )
                    .await?
                } else {
                    (None, None)
                };

                Ok(handle.map(|cpu_token_handle| FallbackLocalAdmission {
                    cpu_token_handle,
                    keyspace_id: req_ctx.context.get_keyspace_id(),
                    region_id: req_ctx.context.region_id,
                    peer: req_ctx.context.peer.clone().into_option(),
                    estimated_cpu_us: estimated_cpu_us_opt,
                    is_low_priority_dag: read_limiter.as_ref().is_some_and(|limiter| {
                        is_low_priority_dag_request(
                            limiter,
                            RequestType::CoprocessorDag,
                            req_ctx.context.get_priority(),
                        )
                    }),
                    resource_publisher,
                    resource_debug,
                }))
            }) as FallbackAdmissionFuture
        }))
    }

    fn can_use_fair_global_cpu_gate_for_dag(&self) -> bool {
        self.read_pool.uses_fair_global_cpu_gate()
            && self
                .resource_controller
                .as_ref()
                .is_some_and(|controller| controller.get_enabled())
            && self
                .read_limiter
                .as_ref()
                .is_some_and(|limiter| limiter.is_cpu_throttle_enabled())
            && self.resource_publisher.is_some()
    }

    #[inline]
    pub fn async_snapshot_for_extra(
        engine: &mut E,
        req_ctx: &ReqContext,
        extra: ExtraRegionOverride,
    ) -> impl std::future::Future<Output = Result<E::Snap>> {
        let snap_ctx = SnapContext {
            pb_ctx: &req_ctx.context,
            start_ts: Some(req_ctx.txn_start_ts),
            extra_region_override: Some(extra),
            ..Default::default()
        };
        kv::snapshot(engine, snap_ctx).map_err(Error::from)
    }

    /// The real implementation of handling a unary request.
    ///
    /// It first retrieves a snapshot, then builds the `RequestHandler` over the
    /// snapshot and the given `handler_builder`. Finally, it calls the unary
    /// request interface of the `RequestHandler` to process the request and
    /// produce a result.
    async fn handle_unary_request_impl(
        mut tracker: Box<Tracker<E>>,
        handler_builder: RequestHandlerBuilder<E::Snap>,
        remote_dispatch_precharge_bytes: usize,
        request_memory_quota_guard: Option<SharedOwnedAllocated>,
        remote_ctx: Option<RemoteContext>,
        tracker_token: TrackerToken,
        resource_tag: ResourceMeteringTag,
        resource_publisher: Option<Arc<dyn ResourcePublisher>>,
        poll_cpu_recorder: Option<Arc<CoprReadPoolPollCpuRecorder>>,
        fair_global_cpu_gate_active: bool,
        read_limiter: Option<ReadLimiter>,
        keyspace_read_limiter: Option<KeyspaceReadLimiter>,
        resource_dry_run: bool,
        resource_debug: bool,
    ) -> Result<HandlerOutput> {
        with_tls_tracker(|tracker1| {
            record_network_in_bytes(tracker1.metrics.grpc_req_size);
        });
        // When this function is being executed, it may be queued for a long time, so
        // that deadline may exceed.
        tracker.on_scheduled();
        tracker.req_ctx.deadline.check()?;

        // Safety: spawning this function using a `FuturePool` ensures that a TLS engine
        // exists.
        let snapshot =
            unsafe { with_tls_engine(|engine| Self::async_snapshot(engine, &tracker.req_ctx)) }
                .await?;
        let latest_buckets = snapshot.ext().get_buckets();

        // Check if the buckets version is latest.
        if let Some(ref buckets) = latest_buckets {
            if buckets.version > tracker.req_ctx.context.buckets_version {
                // check if the request has large range, we don't need to return error if the
                // range is small.
                let lower_bound_key = encode_bytes(&tracker.req_ctx.lower_bound);
                let upper_bound_key = encode_bytes(&tracker.req_ctx.upper_bound);
                if buckets.span_count(&lower_bound_key, &upper_bound_key) > 1 {
                    let mut bucket_not_match = errorpb::BucketVersionNotMatch::default();
                    bucket_not_match.set_version(buckets.version);
                    bucket_not_match.set_keys(buckets.keys.clone().into());
                    let mut err = errorpb::Error::default();
                    err.set_bucket_version_not_match(bucket_not_match);
                    return Err(Error::Region(err));
                }
            }
        }
        // When snapshot is retrieved, deadline may exceed.
        tracker.on_snapshot_finished();
        tracker.req_ctx.deadline.check()?;
        tracker.buckets = latest_buckets;
        let buckets_version = tracker.buckets.as_ref().map_or(0, |b| b.version);

        let mut handler = if can_handle_by_cached_request(&snapshot, &tracker.req_ctx) {
            // Build a cached request handler instead if cache version is matching.
            CachedRequestHandler::builder()(snapshot, &tracker.req_ctx)?
        } else {
            handler_builder(snapshot, &tracker.req_ctx)?
        };
        Self::refund_remote_dispatch_precharge_if_local(
            &request_memory_quota_guard,
            remote_dispatch_precharge_bytes,
        );

        tracker.on_slow_down();

        let (mut request_type, mut is_remote) = (RequestType::Unknown, false);
        GLOBAL_TRACKERS.with_tracker(tracker_token, |tracker| {
            request_type = tracker.req_info.request_type;
            is_remote = tracker.req_info.is_remote;
        });
        if is_remote {
            // Share the request's CPU recorder with offloaded decodes.
            handler.set_codec_metering(CodecTaskMetering {
                resource_tag,
                cpu_recorder: poll_cpu_recorder
                    .clone()
                    .map(|recorder| recorder as Arc<dyn ReadPoolTaskPollCpuRecorder>),
            });
            if let Some(recorder) = &poll_cpu_recorder {
                let recorder = recorder.clone();
                handler.set_fallback_cpu_token_observer(Box::new(move |handle| {
                    recorder.set_token_handle(handle);
                }));
            }
        }
        let priority = tracker.req_ctx.context.get_priority();
        let legacy_dag_admission_allowed = read_limiter
            .as_ref()
            .is_some_and(ReadLimiter::is_legacy_read_limiter_allowed);
        let is_low_priority_dag = legacy_dag_admission_allowed
            && !is_remote
            && read_limiter.as_ref().is_some_and(|limiter| {
                is_low_priority_dag_request(limiter, request_type, priority)
            });
        let deadline_remaining = tracker.req_ctx.deadline.check().unwrap_or_default();
        if resource_debug {
            info!(
                "Handling unary cop request";
                "keyspace_id" => tracker.req_ctx.context.get_keyspace_id(),
                "region_id" => tracker.req_ctx.context.region_id,
                "peer" => ?tracker.req_ctx.context.peer,
                "priority" => ?priority,
                "request_type" => ?request_type,
                "is_remote" => is_remote,
                "is_low_priority_dag" => is_low_priority_dag,
                "deadline_remaining" => ?deadline_remaining,
            );
        }
        // Pre-admission: allocate CPU tokens with deadline-aware retry.
        //
        // TODO(#5480): intermediate fair-gate state. When the fair global CPU gate
        // is active, this legacy DAG admission path is intentionally skipped,
        // including the low-priority DAG sub-bucket, keyspace buckets, and tenant
        // caps. Admission then happens in the fair read-pool wrapper against the
        // global bucket only. Converge these paths when keyspace-level throttle
        // moves into the fair pool.
        let (cpu_token_handle, estimated_cpu_us_opt) = if let Some(read_limiter) =
            read_limiter.as_ref().filter(|_| {
                legacy_dag_admission_allowed
                    && !fair_global_cpu_gate_active
                    && !is_remote
                    && matches!(request_type, RequestType::CoprocessorDag)
            }) {
            let (handle, estimated_cpu_us) = Self::allocate_dag_cpu_tokens(
                &tracker.req_ctx,
                read_limiter,
                keyspace_read_limiter.as_ref(),
                resource_dry_run,
                resource_debug,
                priority,
            )
            .await?;
            if let (Some(recorder), Some(handle)) = (&poll_cpu_recorder, &handle) {
                recorder.set_token_handle(handle.clone());
            }
            (handle, estimated_cpu_us)
        } else {
            (None, None)
        };

        tracker.on_begin_all_items();

        // Step 2: Execute request with CPU token checking and CpuObserveFuture
        // Extract necessary values before passing tracker to track()
        let deadline = tracker.req_ctx.deadline;
        let keyspace_id = tracker.req_ctx.context.get_keyspace_id();
        let region_id = tracker.req_ctx.context.region_id;
        let peer = tracker.req_ctx.context.peer.clone().into_option();

        let runtime_check_handle = if fair_global_cpu_gate_active || !legacy_dag_admission_allowed {
            None
        } else {
            prepare_cpu_token_runtime_check(
                handler.as_mut(),
                cpu_token_handle.as_ref().cloned(),
                resource_debug,
                keyspace_id,
                region_id,
            )
        };

        let handle_request_future = check_deadline(handler.handle_request(), deadline);
        let handle_request_future = track(handle_request_future, &mut tracker);

        let cpu_metrics_ctx = CpuThrottleMetricsContext {
            keyspace_id,
            region_id,
            peer,
            request_type,
            is_remote,
            is_low_priority_dag,
            estimated_cpu_us: estimated_cpu_us_opt,
            resource_publisher: resource_publisher.clone(),
            resource_debug,
        };
        let (cpu_time, deadline_res) = run_with_cpu_token_check(
            handle_request_future,
            runtime_check_handle,
            resource_debug,
            keyspace_id,
            region_id,
        )
        .await?;

        if let Some(ref handle) = cpu_token_handle {
            finalize_cpu_throttle_metrics(
                &cpu_metrics_ctx,
                handle,
                cpu_time,
                poll_cpu_recorder.is_none(),
            );
        }

        // Keep the handle alive so it gets dropped and tokens are returned
        drop(cpu_token_handle);

        let result = deadline_res.map_err(Error::from).and_then(|res| res);

        // There might be errors when handling requests. In this case, we still need its
        // execution metrics.
        let mut exec_summary = ExecSummary::default();
        handler.collect_scan_summary(&mut exec_summary);
        tracker.collect_scan_process_time(exec_summary);
        let mut storage_stats = Statistics::default();
        handler.collect_scan_statistics(&mut storage_stats);
        let total_size = storage_stats.total_size;
        tracker.collect_storage_statistics(storage_stats);
        let final_is_remote = {
            let mut final_is_remote = is_remote;
            GLOBAL_TRACKERS.with_tracker(tracker_token, |tracker| {
                final_is_remote = tracker.req_info.is_remote;
            });
            final_is_remote
        };
        if is_remote && !final_is_remote {
            Self::refund_remote_dispatch_precharge_if_local(
                &request_memory_quota_guard,
                remote_dispatch_precharge_bytes,
            );
        }
        let (exec_details, exec_details_v2) = tracker.get_exec_details();
        tracker.on_finish_all_items();
        record_logical_read_bytes(exec_details_v2.get_scan_detail_v2().processed_versions_size);
        // Using "process_wall_time_ns"(in exec_details) here is better than
        // "time_processed_ns" (in ExecSummary) as the latter may also include
        // task suspending duration.
        let processed_time =
            Duration::from_nanos(exec_details_v2.get_time_detail_v2().process_wall_time_ns);
        // Remote runs are skipped: their process time excludes the cop-worker wait.
        with_tls_tracker(|tls_tracker| {
            let reason = tls_tracker.req_info.remote_decision_reason;
            if !reason.is_empty() && !tls_tracker.req_info.is_remote {
                COPR_REMOTE_DECISION_DURATION_HISTOGRAM
                    .with_label_values(&[reason])
                    .observe(processed_time.as_secs_f64());
            }
        });
        if let Some(lazy_remote_pattern) = tracker.req_ctx.lazy_remote_pattern.clone() {
            if let Some(remote_ctx) = remote_ctx {
                remote_ctx.report_lazy_remote_pattern(
                    lazy_remote_pattern,
                    total_size,
                    processed_time,
                );
            }
        }
        LOCAL_COPR_CPU_STATS.with_borrow_mut(|local_stats| {
            local_stats.record_cpu_time(tracker.req_ctx.context.get_keyspace_id(), processed_time);
        });

        let mut output = match result {
            Ok(output) => {
                let resp_size = output.response.data.len() as u64;
                COPR_RESP_SIZE.inc_by(resp_size);
                record_network_out_bytes(resp_size);
                output
            }
            Err(e) => HandlerOutput::ready(make_error_response(e)),
        };
        output.response.set_exec_details(exec_details);
        if !output.response.has_exec_details_v2() {
            output.response.set_exec_details_v2(exec_details_v2);
        }
        // Fill RUV2 coprocessor-specific fields.
        let resp_bytes = output.response.get_data().len() as u64;
        handler.set_ru_v2_metrics(
            output.response.mut_exec_details_v2().mut_ru_v2(),
            resp_bytes,
        );
        output.response.set_latest_buckets_version(buckets_version);
        if let Some(resource_publisher) = &resource_publisher {
            if !final_is_remote
                && matches!(request_type, RequestType::CoprocessorDag)
                && total_size > 0
                && read_limiter
                    .as_ref()
                    .is_some_and(ReadLimiter::is_legacy_read_limiter_enabled)
            {
                resource_publisher.publish(ResourceEvent::CollectMetric(Metric {
                    resource: Resource::Read {
                        bytes: total_size as u64,
                    },
                    scope: Scope::Region {
                        keyspace_id: tracker.req_ctx.context.get_keyspace_id(),
                        region_id: tracker.req_ctx.context.region_id,
                    },
                    severity: Severity::Normal,
                }));
            }
        }
        Ok(output)
    }

    /// Handle a unary request and run on the read pool.
    ///
    /// Returns `Err(err)` if the read pool is full. Returns `Ok(future)` in
    /// other cases. The future inside may be an error however.
    fn handle_unary_request(
        &self,
        r: ParseCopRequestResult<E::Snap>,
    ) -> impl Future<Output = Result<TracedResponse>> {
        let remote_dispatch_precharge_bytes = r.remote_dispatch_precharge_bytes;
        let req_ctx = r.req_ctx;
        let req_tag = r.req_tag;
        let priority = req_ctx.context.get_priority();
        let keyspace_id = req_ctx.context.get_keyspace_id();
        let region_id = req_ctx.context.region_id;
        let task_id = req_ctx.build_task_id();
        #[cfg(feature = "testexport")]
        let task_id = crate::read_pool::test_util::mock_spawn_task_id(
            req_ctx.context.get_resource_group_tag(),
            req_ctx.context.get_region_id(),
        )
        .unwrap_or(task_id);
        let request_deadline = req_ctx.deadline.to_std_instant();
        let raw_key_ranges = if is_user_read_req(req_tag) {
            req_ctx
                .ranges
                .iter()
                .map(|key_range| (key_range.get_start().to_vec(), key_range.get_end().to_vec()))
                .collect()
        } else {
            Vec::new()
        };
        let resource_tag = self
            .resource_tag_factory
            .new_tag_with_key_ranges(&req_ctx.context, raw_key_ranges);
        let mut allocated_bytes = resource_tag.approximate_heap_size();
        // box the tracker so that moving it is cheap.
        let tracker = Box::new(Tracker::new(req_ctx, r.req_tag, self.slow_log_threshold));
        allocated_bytes += tracker.approximate_mem_size();

        let remote_ctx = self.remote_ctx.clone();
        let (resource_enabled, resource_dry_run, resource_debug) = self
            .resource_controller
            .as_ref()
            .map(|controller| {
                (
                    controller.get_enabled(),
                    controller.get_dry_run(),
                    controller.get_debug(),
                )
            })
            .unwrap_or_default();
        let (resource_publisher, read_limiter, keyspace_read_limiter) = if resource_enabled {
            let read_limiter = self.read_limiter.clone();
            let keyspace_read_limiter = read_limiter
                .as_ref()
                .and_then(|limiter| limiter.get_limiter(keyspace_id));
            (
                self.resource_publisher.clone(),
                read_limiter,
                keyspace_read_limiter,
            )
        } else {
            (None, None, None)
        };
        let tracker_token = get_tls_tracker_token();
        let (tx, rx) = oneshot::channel();
        let request_memory_quota_guard =
            Arc::new(Mutex::new(OwnedAllocated::new(self.memory_quota.clone())));
        let fair_cpu_task_type = match req_tag {
            ReqTag::select => Some(FairCpuTaskType::DagSelect),
            ReqTag::index => Some(FairCpuTaskType::DagIndex),
            _ => None,
        };
        let poll_cpu_recorder = read_limiter.as_ref().and_then(|read_limiter| {
            if !read_limiter.is_cpu_throttle_enabled() || fair_cpu_task_type.is_none() {
                return None;
            }
            resource_publisher.as_ref().map(|publisher| {
                Arc::new(CoprReadPoolPollCpuRecorder::new(
                    keyspace_id,
                    region_id,
                    resource_debug,
                    publisher.clone(),
                ))
            })
        });
        let fair_global_cpu_gate_active =
            self.read_pool.uses_fair_global_cpu_gate() && poll_cpu_recorder.is_some();
        let future = Self::handle_unary_request_impl(
            tracker,
            r.handler_builder,
            remote_dispatch_precharge_bytes,
            Some(Arc::clone(&request_memory_quota_guard)),
            remote_ctx,
            tracker_token,
            resource_tag.clone(),
            resource_publisher,
            poll_cpu_recorder.clone(),
            fair_global_cpu_gate_active,
            read_limiter,
            keyspace_read_limiter,
            resource_dry_run,
            resource_debug,
        )
        .in_resource_metering_tag(resource_tag)
        .map(|res| {
            sync_read_pool_metrics_to_current_tracker(true);
            let _ = tx.send(res);
        });
        let task_options = match (poll_cpu_recorder.as_ref(), fair_cpu_task_type) {
            (Some(recorder), Some(task_type)) => ReadPoolTaskOptions::default()
                .with_poll_cpu_recorder(recorder.clone() as Arc<dyn ReadPoolTaskPollCpuRecorder>)
                .with_fair_cpu_admission(task_type, Some(request_deadline)),
            _ => ReadPoolTaskOptions::default(),
        };
        let res = self.read_pool_spawn_with_memory_quota_check(
            allocated_bytes,
            remote_dispatch_precharge_bytes,
            future,
            request_memory_quota_guard,
            priority,
            keyspace_id,
            task_id,
            task_options,
        );
        TrackedFuture::new(async move {
            res?;
            let HandlerOutput { response, state } =
                rx.map_err(|_| Error::MaxPendingTasksExceeded).await??;
            match state {
                HandlerOutputState::Ready => Ok(response),
            }
        })
    }

    /// Parses and handles a unary request. Returns a future that will never
    /// fail. If there are errors during parsing or handling, they will be
    /// converted into a `Response` as the success result of the future.
    #[inline]
    pub fn parse_and_handle_unary_request(
        &self,
        mut req: coppb::Request,
        peer: Option<String>,
    ) -> impl Future<Output = MemoryTraceGuard<coppb::Response>> {
        let overload_protector = self.overload_protector.clone();
        let start_ts = req.start_ts;
        if let Some(protector) = &overload_protector {
            if let Some(stats) = protector.is_overloaded(start_ts) {
                let store_id = req.get_context().get_peer().get_store_id();
                return async move {
                    make_error_response(Error::OverloadProtection(format!(
                        "{:?} on store {}",
                        stats, store_id
                    )))
                    .into()
                }
                .boxed();
            }
        }
        {
            let ctx_ref = req.get_context();
            let keyspace_id = ctx_ref.get_keyspace_id();
            let region_id = ctx_ref.get_region_id();
            let range_count = req.get_ranges().len();
            let first_range = req
                .get_ranges()
                .first()
                .map(|r| (r.get_start().to_vec(), r.get_end().to_vec()));
            let last_range = req
                .get_ranges()
                .last()
                .map(|r| (r.get_start().to_vec(), r.get_end().to_vec()));
            txn_debug!(trace_event::types::Category::ReqResp,
                "Coprocessor request entry";
                "start_ts" => req.start_ts,
                "keyspace_id" => keyspace_id,
                "region_id" => region_id,
                "range_count" => range_count,
                "first_range_start" => first_range
                    .as_ref()
                    .map(|r| log_wrappers::Value::key(&r.0)),
                "first_range_end" => first_range
                    .as_ref()
                    .map(|r| log_wrappers::Value::key(&r.1)),
                "last_range_start" => last_range
                    .as_ref()
                    .map(|r| log_wrappers::Value::key(&r.0)),
                "last_range_end" => last_range
                    .as_ref()
                    .map(|r| log_wrappers::Value::key(&r.1)),
                "request_source" => %ctx_ref.get_request_source(),
                "peer" => ?peer
            );
        }
<<<<<<< HEAD
        let tracker = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(RequestInfo::new(
            req.get_context(),
            RequestType::Unknown,
            req.start_ts,
        )));
=======

        let worker_addr = if matches!(req.get_tp(), REQ_TYPE_ANALYZE | REQ_TYPE_CHECKSUM) {
            self.remote_ctx
                .as_ref()
                .and_then(RemoteContext::active_worker_addr)
        } else {
            None
        };
        match self.remote_analyze_batch_context(&req, worker_addr.as_ref()) {
            Some((remote_ctx, addr)) => {
                self.handle_remote_analyze_batch(req, peer, remote_ctx, addr)
            }
            None => self.parse_and_handle_unary_request_baseline(req, peer, worker_addr),
        }
    }

    /// Returns the remote context when `req` can use the V2 batch route: an
    /// Analyze that asks for merged batch results and has a selected worker.
    /// TiDB asks for that only on full-sampling Analyze.
    fn remote_analyze_batch_context(
        &self,
        req: &coppb::Request,
        worker_addr: Option<&Arc<str>>,
    ) -> Option<(RemoteContext, Arc<str>)> {
        if req.get_tp() != REQ_TYPE_ANALYZE
            || !req.get_allow_batch_task_data_merge()
            || req.get_tasks().is_empty()
        {
            return None;
        }
        self.remote_ctx.clone().zip(worker_addr.cloned())
    }

    /// The V1 unary path: parses the top request and its store batch tasks,
    /// executes them locally or through per-task remote dispatch, and
    /// assembles the batch responses on the store without merging their data.
    fn parse_and_handle_unary_request_baseline(
        &self,
        mut req: coppb::Request,
        peer: Option<String>,
        worker_addr: Option<Arc<str>>,
    ) -> future::BoxFuture<'static, MemoryTraceGuard<coppb::Response>> {
        let tracker_guard = RequestTrackerGuard::new(&req);
        let tracker = tracker_guard.token;
>>>>>>> 424ac4e5c5 (coprocessor: fall back to the coprocessor worker for ANALYZE and CHECKSUM (#7357))
        let client_requested_paging =
            req.get_paging_size() != 0 || req.get_paging_size_bytes() != 0;
        let dag_paging = if req.get_tasks().is_empty() {
            DagPaging::Enabled
        } else {
            DagPaging::Disabled
        };
<<<<<<< HEAD
        let result_of_batch = self.process_batch_tasks(&mut req, &peer);
=======
        let execute_batch_tasks_serially =
            req.get_execute_batch_tasks_serially() && mode == CopRequestMode::StoreBatch;
        let result_of_batch = self.process_batch_tasks(
            &mut req,
            &peer,
            execute_batch_tasks_serially,
            worker_addr.clone(),
        );
>>>>>>> 424ac4e5c5 (coprocessor: fall back to the coprocessor worker for ANALYZE and CHECKSUM (#7357))
        set_tls_tracker_token(tracker);
        with_tls_tracker(|tracker| {
            tracker.metrics.grpc_req_size = req.compute_size() as u64;
        });
        let result_of_future = self
            .parse_request_and_check_memory_locks(
                req,
                peer,
                false,
                dag_paging,
                self.max_resp_size.load(Ordering::Relaxed),
                worker_addr,
            )
            .map(|r| self.handle_unary_request(r));
        async move {
            let res = match result_of_future {
                Err(e) => {
                    let mut res = make_error_response(e);
                    let batch_res = result_of_batch.await;
                    res.set_batch_responses(batch_res.into());
                    res.into()
                }
                Ok(handle_fut) => {
                    let (handle_res, batch_res) = futures::join!(handle_fut, result_of_batch);
                    let mut res = handle_res.unwrap_or_else(|e| make_error_response(e).into());
                    // Remote execution can add a paging budget. TiDB restores
                    // cached continuations only when the client requested paging.
                    if !client_requested_paging && res.has_range() {
                        res.set_can_be_cached(false);
                    }
                    res.set_batch_responses(batch_res.into());
                    GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
                        let exec_details_v2 = res.mut_exec_details_v2();
                        tracker.write_scan_detail(exec_details_v2.mut_scan_detail_v2());
                        if let Some(details) = tracker.read_pool_task_details() {
                            exec_details_v2.set_read_pool_task_details(details);
                        }
                    });
                    if let Some(protector) = overload_protector {
                        protector.report_cop_task_stats(make_cop_task_stats(start_ts, &res));
                    }
                    res
                }
            };
            GLOBAL_TRACKERS.remove(tracker);
            res
        }
        .boxed()
    }

    // process_batch_tasks process the input batched coprocessor tasks if any,
    // prepare all the requests and schedule them into the read pool, then
    // collect all the responses and convert them into the `StoreBatchResponse`
    // type.
    fn process_batch_tasks(
        &self,
        req: &mut coppb::Request,
        peer: &Option<String>,
<<<<<<< HEAD
    ) -> impl Future<Output = Vec<coppb::StoreBatchTaskResponse>> {
=======
        execute_serially: bool,
        worker_addr: Option<Arc<str>>,
    ) -> impl Stream<Item = BatchTaskOutput> {
>>>>>>> 424ac4e5c5 (coprocessor: fall back to the coprocessor worker for ANALYZE and CHECKSUM (#7357))
        let mut batch_futs = Vec::with_capacity(req.tasks.len());
        let previous_tracker = get_tls_tracker_token();
        let mut tasks = req.take_tasks();
        let base_req = req.clone();
        let batch_reqs: Vec<(coppb::Request, u64)> = tasks
            .iter_mut()
            .map(|task| Self::make_store_batch_request(&base_req, task))
            .collect();
<<<<<<< HEAD
        for (cur_req, task_id) in batch_reqs.into_iter() {
            let request_info = RequestInfo::new(
                cur_req.get_context(),
                RequestType::Unknown,
                cur_req.start_ts,
            );
            let cur_tracker = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(request_info));
            set_tls_tracker_token(cur_tracker);
            let parse_result = self.parse_request_and_check_memory_locks(
                cur_req,
                peer.clone(),
                false,
                DagPaging::Disabled,
                self.max_resp_size.load(Ordering::Relaxed),
            );
            let mut response = coppb::StoreBatchTaskResponse::new();
            response.set_task_id(task_id);
            match parse_result {
                Ok(r) => {
                    let fut = self.handle_unary_request(r);
=======
        for (cur_req, task_id) in batch_reqs {
            let (tracker_guard, parsed) =
                self.parse_store_batch_task(cur_req, peer.clone(), worker_addr.clone());
            let token = tracker_guard.token;
            match parsed {
                Ok(parsed) => {
                    let future = self.handle_unary_request(parsed);
>>>>>>> 424ac4e5c5 (coprocessor: fall back to the coprocessor worker for ANALYZE and CHECKSUM (#7357))
                    set_tls_tracker_token(previous_tracker);
                    let fut = async move {
                        let res = fut.await;
                        match res {
                            Ok(mut resp) => {
                                response.set_data(resp.take_data());
                                if let Some(err) = resp.region_error.take() {
                                    response.set_region_error(err);
                                }
                                if let Some(lock_info) = resp.locked.take() {
                                    response.set_locked(lock_info);
                                }
                                response.set_other_error(resp.take_other_error());
                                // keep the exec details already generated.
                                response.set_exec_details_v2(resp.take_exec_details_v2());
                                GLOBAL_TRACKERS.with_tracker(cur_tracker, |tracker| {
                                    tracker.write_scan_detail(
                                        response.mut_exec_details_v2().mut_scan_detail_v2(),
                                    );
                                });
                            }
                            Err(e) => {
                                make_error_batch_response(&mut response, e);
                            }
                        }
                        GLOBAL_TRACKERS.with_tracker(cur_tracker, |tracker| {
                            if let Some(details) = tracker.read_pool_task_details() {
                                response
                                    .mut_exec_details_v2()
                                    .set_read_pool_task_details(details);
                            }
                        });
                        GLOBAL_TRACKERS.remove(cur_tracker);
                        response
                    };

                    batch_futs.push(future::Either::Left(fut));
                }
                Err(e) => {
                    set_tls_tracker_token(previous_tracker);
                    GLOBAL_TRACKERS.remove(cur_tracker);
                    batch_futs.push(future::Either::Right(async move {
                        make_error_batch_response(&mut response, e);
                        response
                    }));
                }
            }
        }
<<<<<<< HEAD
        stream::FuturesOrdered::from_iter(batch_futs).collect()
=======
        ordered_batch_task_stream(batch_futs, execute_serially)
    }

    /// Registers a tracker for one part and parses the part under it.
    ///
    /// Leaves the new tracker installed as the TLS token, because
    /// the request task captures it when its future is built; the caller
    /// restores the previous token once the part's future is built.
    fn parse_store_batch_task(
        &self,
        request: coppb::Request,
        peer: Option<String>,
        worker_addr: Option<Arc<str>>,
    ) -> (RequestTrackerGuard, Result<ParseCopRequestResult<E::Snap>>) {
        let tracker_guard = RequestTrackerGuard::new(&request);
        set_tls_tracker_token(tracker_guard.token);
        let parsed = self.parse_request_and_check_memory_locks(
            request,
            peer,
            CopRequestMode::StoreBatch,
            self.max_resp_size.load(Ordering::Relaxed),
            worker_addr,
        );
        (tracker_guard, parsed)
>>>>>>> 424ac4e5c5 (coprocessor: fall back to the coprocessor worker for ANALYZE and CHECKSUM (#7357))
    }

    fn make_store_batch_request(
        req: &coppb::Request,
        task: &mut coppb::StoreBatchTask,
    ) -> (coppb::Request, u64) {
        let mut new_req = req.clone();
        // Disable the coprocessor cache path for the batched tasks, the
        // coprocessor cache related fields are not passed in the "task" by now.
        new_req.is_cache_enabled = false;
        new_req.ranges = task.take_ranges();
        let new_context = new_req.mut_context();
        new_context.set_region_id(task.get_region_id());
        new_context.set_region_epoch(task.take_region_epoch());
        new_context.set_peer(task.take_peer());
        let buckets_version = task.get_buckets_version();
        if buckets_version != 0 {
            new_context.set_buckets_version(buckets_version);
        }
        (new_req, task.get_task_id())
    }

    /// The real implementation of handling a stream request.
    ///
    /// It first retrieves a snapshot, then builds the `RequestHandler` over the
    /// snapshot and the given `handler_builder`. Finally, it calls the stream
    /// request interface of the `RequestHandler` multiple times to process the
    /// request and produce multiple results.
    fn handle_stream_request_impl(
        semaphore: Option<Arc<Semaphore>>,
        mut tracker: Box<Tracker<E>>,
        handler_builder: RequestHandlerBuilder<E::Snap>,
        remote_dispatch_precharge_bytes: usize,
        request_memory_quota_guard: Option<SharedOwnedAllocated>,
    ) -> impl futures::stream::Stream<Item = Result<coppb::Response>> {
        try_stream! {
            let _permit = if let Some(semaphore) = semaphore.as_ref() {
                Some(semaphore.acquire().await.expect("the semaphore never be closed"))
            } else {
                None
            };

            // When this function is being executed, it may be queued for a long time, so that
            // deadline may exceed.
            tracker.on_scheduled();
            tracker.req_ctx.deadline.check()?;

            // Safety: spawning this function using a `FuturePool` ensures that a TLS engine
            // exists.
            let snapshot = unsafe {
                with_tls_engine(|engine| Self::async_snapshot(engine, &tracker.req_ctx))
            }
            .await?;

            // When snapshot is retrieved, deadline may exceed.
            tracker.on_snapshot_finished();
            tracker.req_ctx.deadline.check()?;

            let mut handler = handler_builder(snapshot, &tracker.req_ctx)?;
            Self::refund_remote_dispatch_precharge_if_local(
                &request_memory_quota_guard,
                remote_dispatch_precharge_bytes,
            );

            tracker.on_slow_down();
            tracker.on_begin_all_items();

            loop {
                let result = {
                    tracker.on_begin_item();

                    let result = handler.handle_streaming_request().await;

                    let mut storage_stats = Statistics::default();
                    handler.collect_scan_statistics(&mut storage_stats);
                    tracker.on_finish_item(Some(storage_stats));

                    result
                };

                let (exec_details, exec_details_v2) = tracker.get_item_exec_details();

                LOCAL_COPR_CPU_STATS.with_borrow_mut(|local_stats| {
                    local_stats.record_cpu_time(tracker.req_ctx.context.get_keyspace_id(), Duration::from_nanos(exec_details_v2.get_time_detail_v2().process_wall_time_ns));
                });

                match result {
                    Err(e) => {
                        let mut resp = make_error_response(e);
                        resp.set_exec_details(exec_details);
                        resp.set_exec_details_v2(exec_details_v2);
                        let resp_bytes = resp.get_data().len() as u64;
                        handler.set_ru_v2_metrics(resp.mut_exec_details_v2().mut_ru_v2(), resp_bytes);
                        yield resp;
                        break;
                    },
                    Ok((None, _)) => break,
                    Ok((Some(mut resp), finished)) => {
                        let resp_size = resp.data.len() as u64;
                        COPR_RESP_SIZE.inc_by(resp_size);
                        record_network_out_bytes(resp_size);
                        record_logical_read_bytes(exec_details_v2.get_scan_detail_v2().processed_versions_size);
                        resp.set_exec_details(exec_details);
                        resp.set_exec_details_v2(exec_details_v2);
                        let resp_bytes = resp.get_data().len() as u64;
                        handler.set_ru_v2_metrics(resp.mut_exec_details_v2().mut_ru_v2(), resp_bytes);
                        yield resp;
                        if finished {
                            break;
                        }
                    }
                }
            }
            tracker.on_finish_all_items();
        }
    }

    /// Handle a stream request and run on the read pool.
    ///
    /// Returns `Err(err)` if the read pool is full. Returns `Ok(stream)` in
    /// other cases. The stream inside may produce errors however.
    fn handle_stream_request(
        &self,
        r: ParseCopRequestResult<E::Snap>,
    ) -> Result<impl futures::stream::Stream<Item = Result<coppb::Response>>> {
        let remote_dispatch_precharge_bytes = r.remote_dispatch_precharge_bytes;
        let req_tag = r.req_tag;
        let req_ctx = r.req_ctx;
        let (tx, rx) = mpsc::channel::<Result<coppb::Response>>(self.stream_channel_size);
        let priority = req_ctx.context.get_priority();
        let keyspace_id = req_ctx.context.get_keyspace_id();
        let raw_key_ranges = if is_user_read_req(req_tag) {
            req_ctx
                .ranges
                .iter()
                .map(|key_range| (key_range.get_start().to_vec(), key_range.get_end().to_vec()))
                .collect()
        } else {
            Vec::new()
        };
        let resource_tag = self
            .resource_tag_factory
            .new_tag_with_key_ranges(&req_ctx.context, raw_key_ranges);
        let mut allocated_bytes = resource_tag.approximate_heap_size();
        let task_id = req_ctx.build_task_id();
        let tracker = Box::new(Tracker::new(req_ctx, r.req_tag, self.slow_log_threshold));
        allocated_bytes += tracker.approximate_mem_size();
        let request_memory_quota_guard =
            Arc::new(Mutex::new(OwnedAllocated::new(self.memory_quota.clone())));

        let future = Self::handle_stream_request_impl(
            self.semaphore.clone(),
            tracker,
            r.handler_builder,
            remote_dispatch_precharge_bytes,
            Some(Arc::clone(&request_memory_quota_guard)),
        )
        .in_resource_metering_tag(resource_tag)
        .then(futures::future::ok::<_, mpsc::SendError>)
        .forward(tx)
        .unwrap_or_else(|e| {
            warn!("coprocessor stream send error"; "error" => %e);
        });

        self.read_pool_spawn_with_memory_quota_check(
            allocated_bytes,
            remote_dispatch_precharge_bytes,
            future,
            request_memory_quota_guard,
            priority,
            keyspace_id,
            task_id,
            ReadPoolTaskOptions::default(),
        )?;
        Ok(rx)
    }

    /// Parses and handles a stream request. Returns a stream that produce each
    /// result in a `Response` and will never fail. If there are errors during
    /// parsing or handling, they will be converted into a `Response` as the
    /// only stream item.
    #[inline]
    pub fn parse_and_handle_stream_request(
        &self,
        req: coppb::Request,
        peer: Option<String>,
    ) -> impl futures::stream::Stream<Item = coppb::Response> {
        let max_resp_size = if req.get_tp() == REQ_TYPE_DB9_DAG {
            self.max_resp_size.load(Ordering::Relaxed)
        } else {
            u64::MAX
        };
        let result_of_stream = self
            .parse_request_and_check_memory_locks(
                req,
                peer,
                true,
                DagPaging::Enabled,
                max_resp_size,
            )
            .and_then(|r| self.handle_stream_request(r)); // Result<Stream<Resp, Error>, Error>

        futures::stream::once(futures::future::ready(result_of_stream))
            .try_flatten()
            .or_else(|e| futures::future::ok(make_error_response(e)))
            .map(|item: std::result::Result<_, ()>| item.unwrap())
    }

    pub fn handle_delegate_request(
        &self,
        mut req: coppb::DelegateRequest,
    ) -> impl Future<Output = coppb::DelegateResponse> {
        let mut ranges = Vec::new();
        let key_ranges = req.take_ranges().into_vec();
        for key_range in key_ranges.clone() {
            let kv_range = (
                bytes::Bytes::from(key_range.start.clone()),
                bytes::Bytes::from(key_range.end.clone()),
            );
            ranges.push(kv_range)
        }
        let req_ctx = ReqContext::new(
            req.take_context(),
            key_ranges,
            self.max_handle_duration,
            None,
            None,
            req.start_ts.into(),
            None,
            None,
        );
        let check_mem_res = Endpoint::<E>::check_memory_locks(&self.concurrency_manager, &req_ctx);
        let priority = req_ctx.context.get_priority();
        let keyspace_id = req_ctx.context.get_keyspace_id();
        let task_id = req_ctx.build_task_id();
        // Legacy path from
        // https://github.com/tidbcloud/cloud-storage-engine/pull/698,
        // superseded by the HTTP-based `RemoteDagDispatcher` in
        // https://github.com/tidbcloud/cloud-storage-engine/pull/1096. No
        // production traffic reaches it today, but this route still bypasses
        // `read_pool_spawn_with_memory_quota_check`, so we make any unexpected
        // traffic explicit via the warning log and
        // `COPR_DELEGATE_LEGACY_REQUEST_TOTAL`.
        COPR_DELEGATE_LEGACY_REQUEST_TOTAL.inc();
        warn!(
            "legacy delegate coprocessor request bypasses coprocessor memory quota admission";
            "start_ts" => req.start_ts,
        );
        let res = self
            .read_pool
            .spawn_handle(
                async move {
                    check_mem_res?;
                    let snapshot =
                        unsafe { with_tls_engine(|engine| Self::async_snapshot(engine, &req_ctx)) }
                            .await?;
                    let snap_access = snapshot.get_kvengine_snap().unwrap().clone();
                    let cloud_store = CloudStore::new(
                        snapshot,
                        req.start_ts,
                        req_ctx.bypass_locks.clone(),
                        // This legacy path is no longer used in production. Keep access
                        // locks empty to preserve its previous behavior and avoid expanding
                        // committed-lock support into this path as part of this change.
                        TsSet::Empty,
                        !req_ctx.context.get_not_fill_cache(),
                        false,
                        StorageRuntimeConfig::default(),
                    );
                    cloud_store.check_locks_in_range(
                        &req_ctx.lower_bound,
                        &req_ctx.upper_bound,
                        false,
                        false,
                    )?;
                    let mut resp = coppb::DelegateResponse::default();
                    let (mem_data, _) = snap_access.build_mem_data(&ranges, req.start_ts);
                    resp.set_mem_table_data(mem_data);
                    let (_, snapshot) = snap_access.marshal(ranges.as_slice(), true, false);
                    resp.set_snapshot(snapshot);
                    Ok(resp)
                },
                priority,
                keyspace_id,
                task_id,
            )
            .map_err(|_| Error::MaxPendingTasksExceeded);
        async move {
            match res.await {
                Ok(Ok(resp)) => resp,
                Ok(Err(e)) => make_error_delegate_response(e),
                Err(e) => make_error_delegate_response(e),
            }
        }
    }

    fn read_pool_spawn_with_memory_quota_check<F>(
        &self,
        allocated_bytes: usize,
        remote_dispatch_precharge_bytes: usize,
        future: F,
        request_memory_quota_guard: SharedOwnedAllocated,
        priority: kvrpcpb::CommandPri,
        keyspace_id: u32,
        task_id: u64,
        task_options: ReadPoolTaskOptions,
    ) -> Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let request_memory_quota_bytes =
            allocated_bytes + remote_dispatch_precharge_bytes + mem::size_of_val(&future);
        request_memory_quota_guard
            .lock()
            .unwrap()
            .alloc(request_memory_quota_bytes)?;
        let fut = future.map(move |_| {
            // Release the remaining quota after handle completed. Local requests
            // may already have refunded the remote-dispatch extra portion.
            drop(request_memory_quota_guard);
        });
        self.read_pool
            .spawn_with_options(fut, priority, keyspace_id, task_id, task_options)
            .map_err(|_| Error::MaxPendingTasksExceeded)
    }

    fn refund_remote_dispatch_precharge_if_local(
        request_memory_quota_guard: &Option<SharedOwnedAllocated>,
        remote_dispatch_precharge_bytes: usize,
    ) {
        if remote_dispatch_precharge_bytes == 0 {
            return;
        }
        let mut is_remote = false;
        with_tls_tracker(|tracker| {
            is_remote = tracker.req_info.is_remote;
        });
        if !is_remote {
            if let Some(request_memory_quota_guard) = request_memory_quota_guard {
                request_memory_quota_guard
                    .lock()
                    .unwrap()
                    .free(remote_dispatch_precharge_bytes);
            }
        }
    }
}

fn check_memory_locks_for_ranges(
    concurrency_manager: &ConcurrencyManager,
    req_ctx: &ReqContext,
    key_ranges: &[coppb::KeyRange],
) -> Result<()> {
    let start_ts = req_ctx.txn_start_ts;
    if !req_ctx.context.get_stale_read() {
        concurrency_manager.update_max_ts(start_ts, || format!("coprocessor-{}", start_ts))?;
    }
    if need_check_locks(req_ctx.context.get_isolation_level()) {
        let begin_instant = Instant::now();
        for range in key_ranges {
            let start_key = txn_types::Key::from_raw_maybe_unbounded(range.get_start());
            let end_key = txn_types::Key::from_raw_maybe_unbounded(range.get_end());
            concurrency_manager
                .read_range_check(start_key.as_ref(), end_key.as_ref(), |key, lock| {
                    Lock::check_ts_conflict(
                        Cow::Borrowed(lock),
                        key,
                        start_ts,
                        &req_ctx.bypass_locks,
                        // Committed locks cannot be in the memory lock table,
                        // so no committed_locks hints are needed.
                        &TsSet::Empty,
                        req_ctx.context.get_isolation_level(),
                    )
                    .map(|_| ())
                })
                .map_err(|e| {
                    MEM_LOCK_CHECK_HISTOGRAM_VEC_STATIC
                        .locked
                        .observe(begin_instant.saturating_elapsed().as_secs_f64());
                    MvccError::from(e)
                })?;
        }
        MEM_LOCK_CHECK_HISTOGRAM_VEC_STATIC
            .unlocked
            .observe(begin_instant.saturating_elapsed().as_secs_f64());
    }
    Ok(())
}

/// Fixed, low-cardinality execution kind of a completed remote coprocessor
/// request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteCopRequestKind {
    Select,
    Index,
    Db9Select,
    Db9Index,
    AnalyzeTable,
    AnalyzeIndex,
    AnalyzeFullSampling,
    ChecksumTable,
    ChecksumIndex,
}

/// Scan work completed by a remote coprocessor request before RU discounting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RemoteCopScanStats {
    pub request_kind: RemoteCopRequestKind,
    pub processed_keys: u64,
    pub total_keys: u64,
    pub processed_bytes: u64,
    pub total_bytes: u64,
}

/// Successful remote coprocessor response and its undiscounted scan work.
pub struct RemoteCopResult {
    pub response: MemoryTraceGuard<coppb::Response>,
    pub scan_stats: RemoteCopScanStats,
}

pub async fn parse_request_and_handle_remote_cop<S: 'static + Snapshot>(
    req: coppb::Request,
    peer: Option<String>,
    max_handle_duration: Duration,
    max_resp_size: u64,
    snap: S,
) -> Result<RemoteCopResult> {
    debug_assert_ne!(get_tls_tracker_token(), INVALID_TRACKER_TOKEN);
    let api_version = req.get_context().get_api_version();
    dispatch_api_version!(
        api_version,
        {
            parse_request_and_handle_remote_cop_impl::<S, API>(
                req,
                peer,
                max_handle_duration,
                max_resp_size,
                snap,
            )
            .await
        },
        Err(box_err!(
            "API V3 is not supported on the cloud-engine branch"
        ))
    )
}

pub async fn parse_request_and_handle_remote_cop_impl<S: 'static + Snapshot, F: KvFormat>(
    req: coppb::Request,
    peer: Option<String>,
    max_handle_duration: Duration,
    max_resp_size: u64,
    snap: S,
) -> Result<RemoteCopResult> {
    parse_request_and_handle_remote_cop_impl_with_quota::<S, F>(
        req,
        peer,
        max_handle_duration,
        max_resp_size,
        None,
        snap,
    )
    .await
}

async fn parse_request_and_handle_remote_cop_impl_with_quota<S: 'static + Snapshot, F: KvFormat>(
    mut req: coppb::Request,
    peer: Option<String>,
    max_handle_duration: Duration,
    max_resp_size: u64,
    quota_limiter: Option<Arc<QuotaLimiter>>,
    snap: S,
) -> Result<RemoteCopResult> {
    let (context, data, ranges, mut start_ts) = (
        req.take_context(),
        req.take_data(),
        req.take_ranges().to_vec(),
        req.get_start_ts(),
    );
    let is_cache_enabled = req.get_is_cache_enabled();
    let request_type = req.get_tp();
    let req_ctx: ReqContext;
    let request_kind: RemoteCopRequestKind;
    let mut handler = match request_type {
        REQ_TYPE_DAG => {
            let mut dag = DagRequest::default();
            box_try!(dag.merge_from_bytes(&data));
            let mut table_scan = false;
            let mut is_desc_scan = false;
            if let Some(scan) = dag.get_executors().iter().next() {
                table_scan = scan.get_tp() == ExecType::TypeTableScan;
                if table_scan {
                    is_desc_scan = scan.get_tbl_scan().get_desc();
                } else {
                    is_desc_scan = scan.get_idx_scan().get_desc();
                }
            }
            request_kind = if table_scan {
                RemoteCopRequestKind::Select
            } else {
                RemoteCopRequestKind::Index
            };
            if start_ts == 0 {
                start_ts = dag.get_start_ts_fallback();
            }
            req_ctx = {
                let mut inner = ReqContextInner::new(
                    context,
                    ranges,
                    max_handle_duration,
                    peer,
                    Some(is_desc_scan),
                    start_ts.into(),
                    // Do not set `cache_matched_version` as the local endpoint
                    // has already checked `CachedRequestHandler` eligibility
                    // before it offloads to a remote handler.
                    None,
                    None,
                );
                // FIXME: Fix the `Locked` error of async commit.
                inner.bypass_locks = TsSet::All;
                inner.into()
            };
            with_tls_tracker(|tracker| {
                tracker.req_info.request_type = RequestType::CoprocessorDag;
                tracker.req_info.start_ts = start_ts;
            });

            // Remote cop receives the rebuilt request after local cache-hit
            // handling. Preserve cacheability checking for cache-enabled DAGs
            // so refreshed responses are marked cacheable only when safe.
            let check_has_newer_ts_data = is_cache_enabled;
            let store = CloudStore::new(
                snap,
                start_ts,
                req_ctx.bypass_locks.clone(),
                req_ctx.access_locks.clone(),
                !req_ctx.context.get_not_fill_cache(),
                check_has_newer_ts_data,
                StorageRuntimeConfig::default(),
            );
            let paging_size = match req.get_paging_size() {
                0 => None,
                i => Some(i),
            };
            let paging_size_bytes = match req.get_paging_size_bytes() {
                0 => None,
                i => Some(i),
            };
            dag::DagHandlerBuilder::new(
                dag,
                req_ctx.ranges.clone(),
                store,
                tidb_query_common::storage::StubAccessor::none(),
                req_ctx.deadline,
                64,
                is_cache_enabled,
                paging_size,
                paging_size_bytes,
                max_resp_size,
                ReadRescheduleOptions::default().range_scan(),
            )
            .quota_limiter(quota_limiter)
            .build::<F>()?
        }
        REQ_TYPE_DB9_DAG => {
            let db9 = {
                let mut input = CodedInputStream::from_bytes(&data);
                input.set_recursion_limit(1000);
                let mut db9 = kvproto::db9_coprocessor::Db9DagRequest::default();
                if let Err(err) = db9.merge_from(&mut input) {
                    let err = Error::Other(err.to_string());
                    return Err(err);
                }
                db9
            };
            request_kind = if is_db9_index_scan_kind(db9.get_scan().get_kind()) {
                RemoteCopRequestKind::Db9Index
            } else {
                RemoteCopRequestKind::Db9Select
            };
            if let Some(reason) = unsupported_remote_db9_request_reason(&db9) {
                warn!(
                    "remote DB9 cop worker rejected unsupported request";
                    "reason" => reason,
                    "keyspace_id" => context.get_keyspace_id(),
                    "start_ts" => start_ts,
                    "scan_kind" => ?db9.get_scan().get_kind(),
                    "has_limit" => db9.has_limit(),
                    "ranges" => ranges.len(),
                );
                return Err(Error::Other(reason.to_owned()));
            }
            let mut req_ctx_inner = ReqContextInner::new(
                context,
                ranges,
                max_handle_duration,
                peer,
                Some(db9.get_scan().get_desc()),
                start_ts.into(),
                // DB9 does not populate the normal DAG cache metadata, so
                // it must not use the generic request-cache fast path.
                None,
                None,
            );
            req_ctx_inner.bypass_locks = TsSet::All;

            req_ctx = req_ctx_inner.into();
            with_tls_tracker(|tracker| {
                tracker.req_info.request_type = RequestType::CoprocessorDag;
                tracker.req_info.start_ts = start_ts;
            });
            Box::new(db9::Db9DagHandler::new(
                db9,
                snap,
                &req_ctx,
                max_resp_size,
                tidb_query_common::storage::StubAccessor::none(),
                StorageRuntimeConfig::default(),
            )?)
        }
        REQ_TYPE_ANALYZE => {
            let analyze = {
                let mut input = CodedInputStream::from_bytes(&data);
                input.set_recursion_limit(1000);
                let mut analyze = AnalyzeReq::default();
                match analyze.merge_from(&mut input) {
                    Ok(_) => (),
                    Err(e) => return Err(Error::Other(e.to_string())),
                };
                analyze
            };
            request_kind = match analyze.get_tp() {
                AnalyzeType::TypeIndex
                | AnalyzeType::TypeCommonHandle
                | AnalyzeType::TypeSampleIndex => RemoteCopRequestKind::AnalyzeIndex,
                AnalyzeType::TypeColumn | AnalyzeType::TypeMixed => {
                    RemoteCopRequestKind::AnalyzeTable
                }
                AnalyzeType::TypeFullSampling => RemoteCopRequestKind::AnalyzeFullSampling,
            };
            if start_ts == 0 {
                start_ts = analyze.get_start_ts_fallback();
            }
            req_ctx = ReqContext::new(
                context,
                ranges,
                max_handle_duration,
                peer,
                None,
                start_ts.into(),
                None,
                None,
            );
            with_tls_tracker(|tracker| {
                tracker.req_info.request_type = RequestType::CoprocessorAnalyze;
                tracker.req_info.start_ts = start_ts;
            });
            Box::new(
                statistics::analyze::AnalyzeContext::<_, F>::new_with_quota(
                    analyze,
                    req_ctx.ranges.clone(),
                    start_ts,
                    snap,
                    &req_ctx,
                    quota_limiter,
                    None,
                    RemoteRequest::default(),
                    StorageRuntimeConfig::default(),
                )
                .unwrap(),
            )
        }
        REQ_TYPE_CHECKSUM => {
            let checksum = {
                let mut input = CodedInputStream::from_bytes(&data);
                input.set_recursion_limit(1000);
                let mut checksum = ChecksumRequest::default();
                box_try!(checksum.merge_from(&mut input));
                checksum
            };
            request_kind = if checksum.get_scan_on() == ChecksumScanOn::Table {
                RemoteCopRequestKind::ChecksumTable
            } else {
                RemoteCopRequestKind::ChecksumIndex
            };
            if start_ts == 0 {
                start_ts = checksum.get_start_ts_fallback();
            }
            req_ctx = ReqContext::new(
                context,
                ranges,
                max_handle_duration,
                peer,
                None,
                start_ts.into(),
                None,
                None,
            );
            with_tls_tracker(|tracker| {
                tracker.req_info.request_type = RequestType::CoprocessorChecksum;
                tracker.req_info.start_ts = start_ts;
            });
            Box::new(
                checksum::ChecksumContext::new(
                    checksum,
                    req_ctx.ranges.clone(),
                    start_ts,
                    snap,
                    &req_ctx,
                    None,
                    RemoteRequest::default(),
                    StorageRuntimeConfig::default(),
                )
                .unwrap(),
            )
        }
        tp => return Err(Error::Other(format!("unsupported tp {}", tp))),
    };
    let deadline = Deadline::from_now(max_handle_duration);
    let HandlerOutput {
        response: mut resp,
        state,
    } = kvengine::ia::abort_on_memory_limit(check_deadline(handler.handle_request(), deadline))
        .await
        .map_err(|_| Error::MemoryQuotaExceeded)???;
    match state {
        HandlerOutputState::Ready => {}
    }

    let mut exec_summary = ExecSummary::default();
    handler.collect_scan_summary(&mut exec_summary);
    let mut time_detail = TimeDetail::default();
    time_detail.set_process_wall_time_ms((exec_summary.time_processed_ns / 1000000) as u64);

    let mut time_detail_v2 = TimeDetailV2::default();
    time_detail_v2.set_process_wall_time_ns(exec_summary.time_processed_ns as u64);

    let mut storage_stats = Statistics::default();
    handler.collect_scan_statistics(&mut storage_stats);
    let scan_stats = RemoteCopScanStats {
        request_kind,
        processed_keys: storage_stats.write.processed_keys as u64,
        total_keys: storage_stats.write.total_op_count() as u64,
        processed_bytes: storage_stats.processed_size as u64,
        total_bytes: storage_stats.total_size as u64,
    };

    let mut detail_v2 = ScanDetailV2::default();
    storage_stats.write_scan_detail(&mut detail_v2);
    with_tls_tracker(|tracker| tracker.write_scan_detail(&mut detail_v2));
    // To be compatible with TiDB, we need to discount both processed_size and
    // total_size.
    // See https://github.com/tidbcloud/client-go-cse/blob/a6c924350/internal/resourcecontrol/resource_control.go#L154
    let discounted_processed_size = storage_stats.processed_size * SIZE_DISCOUNT_PERCENT / 100;
    let discounted_total_size = storage_stats.total_size * SIZE_DISCOUNT_PERCENT / 100;
    detail_v2.set_processed_versions_size(discounted_processed_size as u64);
    detail_v2.set_total_versions_size(discounted_total_size as u64);

    let mut exec_details_v2 = kvrpcpb::ExecDetailsV2::default();
    exec_details_v2.set_scan_detail_v2(detail_v2);
    exec_details_v2.set_time_detail(time_detail);
    exec_details_v2.set_time_detail_v2(time_detail_v2);
    // Fill RUV2 for remote coprocessor.
    handler.set_ru_v2_metrics(exec_details_v2.mut_ru_v2(), resp.get_data().len() as u64);
    with_tls_tracker(|tracker| {
        tracker.write_ru_v2(exec_details_v2.mut_ru_v2());
        if let Some(details) = tracker.read_pool_task_details() {
            exec_details_v2.set_read_pool_task_details(details);
        }
    });
    resp.set_exec_details_v2(exec_details_v2);
    Ok(RemoteCopResult {
        response: resp,
        scan_stats,
    })
}

/// Prefetch missing SST segments and retain the returned guards through request
/// execution. Memory stores skip the batch when full admission is unavailable.
pub async fn prefetch_ia_remote_segments(
    tag: &str,
    snap_ctx: &SnapCtx,
    snap_access: &SnapAccess,
    ranges: &[coppb::KeyRange],
    deadline: Deadline,
) -> Result<(
    Option<f64>, // cache_hit
    Vec<kvengine::ia::manager::PrefetchedSegment>,
)> {
    if snap_access.is_sync() {
        return Ok((None, Vec::new()));
    }
    let IaCtx::Enabled(ia_mgr, _) = &snap_ctx.ia_ctx else {
        debug_assert!(false, "IA must be enabled when snap is async");
        return Ok((None, Vec::new()));
    };
    fail_point!("prefetch_ia_remote_segments_err", |action| {
        match action.as_deref() {
            Some("deadline") => Err(Error::DeadlineExceeded),
            _ => Err(box_err!("injected prefetch segments failure")),
        }
    });

    let mut segments = vec![];
    let mut total_segments = 0;
    for ran in ranges {
        if snap_ctx.prepare_on_caller {
            tikv_util::cooperative_checkpoint().await;
        }
        let (segs, total) = snap_access
            .get_ia_remote_segments((ran.get_start(), ran.get_end()))
            .map_err(|err| -> Error {
                error!("{} get remote segments failed", tag; "range" => ?ran, "err" => ?err);
                box_err!("get remote segments failed: {:?}", err)
            })?;
        segments.extend(segs);
        total_segments += total;
    }

    if segments.is_empty() {
        return Ok((Some(1.0), Vec::new()));
    }
    segments.sort();
    segments.dedup();
    let Some(reservations) = timeout_at(deadline, ia_mgr.reserve_prefetch(&segments))
        .await
        .map_err(|_| Error::DeadlineExceeded)?
        .map_err(|err| -> Error { box_err!("reserve prefetch segments failed: {:?}", err) })?
    else {
        return Ok((None, Vec::new()));
    };
    let mut reservations = reservations.into_iter();
    info!("{} prefetch remote segments", tag; "segments" => ?segments);

    let prefetch_segments = segments.len();
    let keyspace_id = snap_access.get_keyspace_id();
    let from_ia_region = snap_access.from_ia_region();
    let mut tasks = tokio::task::JoinSet::new();
    let inline_tasks = snap_ctx.prepare_on_caller.then(FuturesUnordered::new);
    for (ident, ftype) in segments {
        let reservation = reservations.next();
        let tag = tag.to_string();
        let mgr = ia_mgr.clone();
        let dfs = snap_ctx.dfs.clone();
        let task = async move {
            fail_point!("cop_prefetch_segment");
            mgr.prefetch_segment(
                ident,
                ftype,
                keyspace_id,
                deadline,
                Some(dfs.deref()),
                from_ia_region,
                reservation,
            ).map_err(|err| -> Error {
                error!("{} prefetch segment failed", tag; "ident" => %ident, "ftype" => ?ftype, "err" => ?err);
                if let kvengine::table::Error::DeadlineExceeded(_) = err {
                    Error::DeadlineExceeded
                } else {
                    box_err!("prefetch segment failed: {}: {:?}", ident, err)
                }
            }).await
        };
        if let Some(inline_tasks) = &inline_tasks {
            let ia_mgr = ia_mgr.clone();
            inline_tasks.push(async move {
                let mut task = std::pin::pin!(task);
                futures::future::poll_fn(|cx| {
                    let _enter = ia_mgr.enter_runtime();
                    task.as_mut().poll(cx)
                })
                .await
            });
        } else {
            let _enter = ia_mgr.enter_runtime();
            tasks.spawn(tikv_util::init_task_local(TrackedFuture::new(task)));
        }
    }

    let collect = async move {
        let mut retained = Vec::new();
        if let Some(mut inline_tasks) = inline_tasks {
            while let Some(segment) = inline_tasks.try_next().await? {
                retained.extend(segment);
            }
            return Ok(retained);
        }
        while let Some(result) = tasks.join_next().await {
            let segment = result.map_err(|err| -> Error {
                box_err!("{} prefetch: join tasks failed: {:?}", tag, err)
            })??;
            if let Some(segment) = segment {
                retained.push(segment);
            }
        }
        Ok::<_, Error>(retained)
    };
    match timeout_at(deadline, collect).await {
        Ok(res) => {
            let retained = res?;
            let cache_hit = (total_segments - prefetch_segments) as f64 / total_segments as f64;
            info!("{} prefetch ia remote segments", tag;
                "prefetch_segments" => prefetch_segments, "cache_hit" => cache_hit);
            Ok((Some(cache_hit), retained))
        }
        Err(_) => Err(Error::DeadlineExceeded),
    }
}

macro_rules! make_error_response_common {
    ($resp:expr, $tag:expr, $e:expr) => {{
        match $e {
            Error::Region(e) => {
                $tag = storage::get_tag_from_header(&e);
                $resp.set_region_error(e);
            }
            Error::Locked(info) => {
                $tag = "meet_lock";
                $resp.set_locked(info);
            }
            Error::DeadlineExceeded => {
                $tag = "deadline_exceeded";
                let mut err = errorpb::Error::default();
                set_deadline_exceeded_busy_error(&mut err);
                err.set_message($e.to_string());
                $resp.set_region_error(err);
            }
            Error::MaxPendingTasksExceeded => {
                $tag = "max_pending_tasks_exceeded";
                let reason = $e.to_string();
                let mut errorpb = errorpb::Error::default();
                errorpb.set_message(reason.clone());
                errorpb.set_server_is_busy(new_server_is_busy(
                    ServerIsBusyType::CoprocessorMaxPendingTasks,
                    reason,
                ));
                $resp.set_region_error(errorpb);
            }
            Error::OverloadProtection(_) => {
                $tag = "overload_protection";
                $resp.set_other_error($e.to_string());
            }
            Error::RemoteNetwork(_) => {
                $tag = "remote_network";
                $resp.set_other_error($e.to_string());
            }
            Error::RemoteServiceUnavailable(_) => {
                $tag = "remote_service_unavailable";
                $resp.set_other_error($e.to_string());
            }
            Error::InvalidMaxTsUpdate(e) => {
                $tag = "invalid_max_ts_update";
                let mut err = errorpb::Error::default();
                err.set_message(e.to_string());
                $resp.set_region_error(err);
            }
            Error::CpuThrottled(_) => {
                $tag = "cpu_throttled";
                let reason = $e.to_string();
                let mut errorpb = errorpb::Error::default();
                errorpb.set_message(reason.clone());
                errorpb.set_server_is_busy(new_server_is_busy(
                    ServerIsBusyType::CoprocessorCpuThrottled,
                    reason,
                ));
                $resp.set_region_error(errorpb);
            }
            Error::MemoryQuotaExceeded => {
                $tag = "memory_quota_exceeded";
                let reason = $e.to_string();
                let mut errorpb = errorpb::Error::default();
                errorpb.set_message(reason.clone());
                errorpb.set_server_is_busy(new_server_is_busy(
                    ServerIsBusyType::CoprocessorMemoryQuota,
                    reason,
                ));
                $resp.set_region_error(errorpb);
            }
            Error::Other(_) => {
                $tag = "other";
                warn!("unexpected other error encountered processing coprocessor task";
                    "error" => ?&$e,
                );
                $resp.set_other_error($e.to_string());
            }
        };
        COPR_REQ_ERROR.with_label_values(&[$tag]).inc();
    }};
}

fn make_error_batch_response(batch_resp: &mut coppb::StoreBatchTaskResponse, e: Error) {
    debug!(
        "batch cop task error-response";
        "err" => %e
    );
    let tag;
    make_error_response_common!(batch_resp, tag, e);
}

pub fn make_error_response(e: Error) -> coppb::Response {
    debug!(
        "error-response";
        "err" => %e
    );
    let tag;
    let mut resp = coppb::Response::default();
    make_error_response_common!(resp, tag, e);
    resp
}

fn make_error_delegate_response(e: Error) -> coppb::DelegateResponse {
    warn!(
        "error-response";
        "err" => %e
    );
    let mut resp = coppb::DelegateResponse::default();
    let tag;
    match e {
        Error::Region(e) => {
            tag = storage::get_tag_from_header(&e);
            resp.set_region_error(e);
        }
        Error::Locked(info) => {
            tag = "meet_lock";
            resp.set_locked(info);
        }
        Error::DeadlineExceeded => {
            tag = "deadline_exceeded";
            resp.set_other_error(e.to_string());
        }
        Error::MaxPendingTasksExceeded => {
            tag = "max_pending_tasks_exceeded";
            let reason = e.to_string();
            let mut errorpb = errorpb::Error::default();
            errorpb.set_message(reason.clone());
            errorpb.set_server_is_busy(new_server_is_busy(
                ServerIsBusyType::CoprocessorMaxPendingTasks,
                reason,
            ));
            resp.set_region_error(errorpb);
        }
        Error::OverloadProtection(_) => {
            tag = "overload_protection";
            resp.set_other_error(e.to_string());
        }
        Error::RemoteNetwork(_) => {
            tag = "remote_network";
            resp.set_other_error(e.to_string());
        }
        Error::RemoteServiceUnavailable(_) => {
            tag = "remote_service_unavailable";
            resp.set_other_error(e.to_string());
        }
        Error::CpuThrottled(_) => {
            tag = "cpu_throttled";
            let reason = e.to_string();
            let mut errorpb = errorpb::Error::default();
            errorpb.set_message(reason.clone());
            errorpb.set_server_is_busy(new_server_is_busy(
                ServerIsBusyType::CoprocessorCpuThrottled,
                reason,
            ));
            resp.set_region_error(errorpb);
        }
        Error::Other(_) => {
            tag = "other";
            resp.set_other_error(e.to_string());
        }
        Error::InvalidMaxTsUpdate(_) => {
            tag = "invalid_max_ts_update";
            resp.set_other_error(e.to_string());
        }
        Error::MemoryQuotaExceeded => {
            tag = "memory_quota_exceeded";
            let reason = e.to_string();
            let mut errorpb = errorpb::Error::default();
            errorpb.set_message(reason.clone());
            errorpb.set_server_is_busy(new_server_is_busy(
                ServerIsBusyType::CoprocessorMemoryQuota,
                reason,
            ));
            resp.set_region_error(errorpb);
        }
    };
    COPR_REQ_ERROR.with_label_values(&[tag]).inc();
    resp
}

fn make_cop_task_stats(start_ts: u64, resp: &coppb::Response) -> CopTaskStats {
    let mut stats = CopTaskStats {
        task_id: start_ts,
        num_reqs: 1,
        ..Default::default()
    };
    let exec_details = resp.get_exec_details_v2();
    stats.num_keys = exec_details.get_scan_detail_v2().get_processed_versions();
    stats.data_size = exec_details
        .get_scan_detail_v2()
        .get_processed_versions_size();
    stats.duration_ms = exec_details.get_time_detail().get_process_wall_time_ms() as u32;
    for batch_resp in resp.get_batch_responses() {
        stats.num_reqs += 1;
        let exec_details = batch_resp.get_exec_details_v2();
        stats.num_keys += exec_details.get_scan_detail_v2().get_processed_versions();
        stats.data_size += exec_details
            .get_scan_detail_v2()
            .get_processed_versions_size();
        stats.duration_ms += exec_details.get_time_detail().get_process_wall_time_ms() as u32;
    }
    stats
}

/// ExtraSnapStoreAccessor is used to get the snapshot stores for the
/// extra regions.
/// The "extra region" means the regions that are not the source region in a
/// request.
/// For example, if a cop-task contains a `IndexLookUp` executor which needs to
/// access look up the primary rows, it will use this accessor to locate and get
/// the snapshot of the regions which these primary rows located.
#[derive(Clone)]
pub struct ExtraSnapStoreAccessor<E> {
    region_info_accessor: RegionInfoAccessor,
    concurrency_manager: ConcurrencyManager,
    store_id: u64,
    req_ctx: ReqContext,
    storage_runtime_config: StorageRuntimeConfig,
    _phantom: PhantomData<fn() -> E>,
}

impl<E: Engine> ExtraSnapStoreAccessor<E> {
    /// Creates an accessor using shared storage runtime configuration.
    /// Unsupported requests return `None` and access only the source region.
    pub fn new(
        req_ctx: ReqContext,
        region_info_accessor: Option<RegionInfoAccessor>,
        concurrency_manager: ConcurrencyManager,
        storage_runtime_config: StorageRuntimeConfig,
    ) -> Option<Self> {
        match region_info_accessor {
            Some(region_info_accessor) => {
                let pb_ctx = &req_ctx.context;
                let store_id = match pb_ctx.peer.as_ref() {
                    // Though it is possible that the request carries a wrong store_id, we can still
                    // use it to find the peer in the region because it will be
                    // validated in get snapshot phase.
                    Some(peer) => peer.get_store_id(),
                    None => return None,
                };

                if pb_ctx.get_isolation_level() == kvrpcpb::IsolationLevel::Si
                    && !pb_ctx.get_stale_read()
                    && !pb_ctx.get_replica_read()
                {
                    // Some scenes are not supported before an effective argument, including:
                    // - stale-read & replica-read, TODO: support it later
                    // - non-SI isolation level, TODO: support it later
                    return Some(Self {
                        region_info_accessor,
                        concurrency_manager,
                        store_id,
                        req_ctx,
                        storage_runtime_config,
                        _phantom: PhantomData,
                    });
                }
                None
            }
            None => None,
        }
    }

    #[inline]
    fn err<S: Display>(s: S) -> StorageError {
        StorageError::from(anyhow!("{}", s))
    }
}

#[async_trait]
impl<E: Engine> RegionStorageAccessor for ExtraSnapStoreAccessor<E> {
    type Storage = CloudStore<E::Snap>;

    /// find the region by the specified key.
    /// The argument `key` should be the comparable format, you should use
    /// `Key::from_raw` encode the raw key.
    async fn find_region_by_key(&self, key: &[u8]) -> FindRegionResult {
        let key_in_vec = key.to_vec();
        match self.region_info_accessor.find_region_info_by_key(key) {
            Some(info) => {
                if info.region.get_start_key() <= key_in_vec.as_slice() {
                    return FindRegionResult::with_found(info.region.clone(), info.role);
                }
                FindRegionResult::with_not_found(Some(info.region.start_key.clone()))
            }
            None => FindRegionResult::with_not_found(None),
        }
    }

    async fn get_local_region_storage(
        &self,
        region: &metapb::Region,
        key_range: &[coppb::KeyRange],
    ) -> StorageResult<Self::Storage> {
        let peer = match find_peer(region, self.store_id) {
            Some(peer) => peer.clone(),
            None => {
                return Err(Self::err(format!(
                    "cannot find peer in region, region_id: {}, request store_id: {}",
                    self.store_id,
                    region.get_id()
                )));
            }
        };

        check_memory_locks_for_ranges(&self.concurrency_manager, &self.req_ctx, key_range)?;
        let start_ts = self.req_ctx.txn_start_ts;
        let extra = ExtraRegionOverride {
            region_id: region.get_id(),
            region_epoch: region.get_region_epoch().clone(),
            peer,
            // Do not need to check the term because only readonly requests are
            // supported currently.
            check_term: None,
        };
        let snapshot = unsafe {
            with_tls_engine(|engine: &mut E| {
                Endpoint::async_snapshot_for_extra(engine, &self.req_ctx, extra)
            })
        }
        .await?;

        if snapshot.get_kvengine_snap().is_none() {
            return Err(Self::err("unexpected snapshot"));
        }

        tikv_util::set_current_region(region.get_id());
        Ok(CloudStore::new(
            snapshot,
            start_ts.into_inner(),
            self.req_ctx.bypass_locks.clone(),
            self.req_ctx.access_locks.clone(),
            !self.req_ctx.context.get_not_fill_cache(),
            // If `check_has_newer_ts_data` is enabled, the internal scanner will check if there is
            // newer data in the region to tell the TiDB whether to cache the cop response or not.
            // However, the current cop-cache implementation only supports the source region.
            // So here we force to set it to `false` to avoid caching the cop response when
            // any other region snapshot is accessed in a request.
            false,
            self.storage_runtime_config.clone(),
        ))
    }

    fn get_original_region_id(&self) -> Option<u64> {
        Some(self.req_ctx.context.get_region_id())
    }
}

struct KeyspaceCpuCounter {
    cpu_us: u64,
    last_updated_at: Instant,
}

struct ThreadLocalKeyspaceCpuStats {
    last_flush_time: Instant,
    cpu_metrics: HashMap<u32, KeyspaceCpuCounter>,
}

impl ThreadLocalKeyspaceCpuStats {
    fn new() -> Self {
        Self {
            last_flush_time: Instant::now_coarse(),
            cpu_metrics: HashMap::new(),
        }
    }

    const EVICT_LOCAL_METRICS_IDLE_DUR: Duration = Duration::from_secs(600);
    const FLUSH_METRICS_DUR: Duration = Duration::from_secs(1);
    fn record_cpu_time(&mut self, keyspace_id: u32, dur: Duration) {
        let now = Instant::now_coarse();
        let cpu_us = duration_to_us(dur);
        if let Some(entry) = self.cpu_metrics.get_mut(&keyspace_id) {
            entry.cpu_us += cpu_us;
            entry.last_updated_at = now;
        } else {
            self.cpu_metrics.insert(
                keyspace_id,
                KeyspaceCpuCounter {
                    cpu_us,
                    last_updated_at: now,
                },
            );
        }
        self.maybe_flush_metrics(now);
    }

    #[inline]
    fn maybe_flush_metrics(&mut self, now: Instant) {
        if now.saturating_duration_since(self.last_flush_time) >= Self::FLUSH_METRICS_DUR {
            let mut usages = Vec::with_capacity(self.cpu_metrics.len());
            self.cpu_metrics.retain(|keyspace_id, metric| {
                if metric.cpu_us > 0 {
                    usages.push((*keyspace_id, metric.cpu_us));
                    metric.cpu_us = 0;
                }
                now.saturating_duration_since(metric.last_updated_at)
                    <= Self::EVICT_LOCAL_METRICS_IDLE_DUR
            });
            report_keyspace_cpu_time(usages);
            self.cpu_metrics.shrink_to_fit();
            self.last_flush_time = now;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Mutex,
            atomic::{self, AtomicBool},
            mpsc,
        },
        thread, vec,
    };

    use ::tracker::{
        GLOBAL_TRACKERS, RequestInfo, RequestType, clear_tls_tracker_token, set_tls_tracker_token,
    };
    use api_version::ApiV2;
    use cloud_server::mock_kv_engine::TestKvEngine;
    use futures::executor::{block_on, block_on_stream};
    use kvproto::{
        db9_coprocessor::{
            Db9BinaryExpr, Db9BinaryOp, Db9ColumnInfo, Db9ColumnRefExpr, Db9ConstantExpr,
            Db9DagRequest, Db9Expr, Db9FuncCallExpr, Db9IndexInfo, Db9NamedExpr, Db9Row,
            Db9ScanKind, Db9SelectResponse, Db9Type, Db9TypeKind, Db9Value,
        },
        kvrpcpb::{ApiVersion, IsolationLevel, LockInfo},
    };
    use matches::assert_matches;
    use more_asserts::{assert_ge, assert_lt};
    use protobuf::Message;
    use raft::StateRole;
    use raftstore::{
        RegionInfo,
        store::{ReadStats, WriteStats},
    };
    use resource_control::CpuThrottleManager;
    use test_coprocessor::ProductTable;
    use tidb_query_common::util::convert_to_prefix_next;
    use tidb_query_datatype::{
        codec::{Datum, table},
        expr::EvalContext,
    };
    use tikv_kv::{MockEngine, MockEngineBuilder, destroy_tls_engine, set_tls_engine};
    use tikv_util::config::ReadableSize;
    use tipb::{AnalyzeColumnsReq, AnalyzeColumnsResp, AnalyzeReq, AnalyzeType, Executor, Expr};
    use txn_types::{Key, LockType};

    use super::*;
    use crate::{
        config::{CoprReadPoolConfig, FairnessConfig, UnifiedReadPoolConfig},
        coprocessor::readpool_impl::build_read_pool_for_test,
        read_pool::{ReadPool, build_yatp_read_pool},
        storage::{
            Store, TestEngineBuilder,
            kv::{BTreeEngine, FlowStatsReporter},
            txn::tests::{must_commit, must_prewrite_put},
        },
    };

    #[derive(Clone)]
    struct DummyReadPoolReporter;

    impl FlowStatsReporter for DummyReadPoolReporter {
        fn report_read_stats(&self, _read_stats: ReadStats) {}

        fn report_write_stats(&self, _write_stats: WriteStats) {}
    }

    /// Builds an endpoint over a unified YATP read pool. The returned
    /// `ReadPool` must be kept alive while requests run on the endpoint.
    fn build_endpoint_with_unified_yatp(
        keyspace_fairness_enabled: bool,
        end_point_max_concurrency: usize,
    ) -> (Endpoint<BTreeEngine>, ReadPool) {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool_config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 2,
            keyspace_fairness: FairnessConfig {
                enabled: keyspace_fairness_enabled,
                ..Default::default()
            },
            ..Default::default()
        };
        let read_pool =
            build_yatp_read_pool(&read_pool_config, DummyReadPoolReporter, engine, None);
        let server_config = Config {
            end_point_max_concurrency,
            ..Default::default()
        };
        let endpoint = Endpoint::new(
            &server_config,
            read_pool.handle(),
            ConcurrencyManager::new(1.into()),
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );
        (endpoint, read_pool)
    }

    #[test]
    fn test_endpoint_uses_configured_concurrency_limit_without_fairness() {
        const MAX_CONCURRENCY: usize = 37;
        let (endpoint, _read_pool) = build_endpoint_with_unified_yatp(false, MAX_CONCURRENCY);
        let semaphore = endpoint
            .semaphore
            .expect("non-fair YATP should retain the concurrency limiter");
        assert_eq!(semaphore.available_permits(), MAX_CONCURRENCY);
    }

    #[test]
    fn test_endpoint_bypasses_concurrency_limit_with_fairness() {
        let (endpoint, _read_pool) = build_endpoint_with_unified_yatp(true, 37);
        assert!(endpoint.semaphore.is_none());
    }

    /// A unary request that runs past its first poll must not wait for a
    /// concurrency permit, because it may hold resources that a permit holder
    /// is waiting for (issue #7372).
    #[test]
    fn test_long_unary_request_does_not_wait_for_concurrency_permit() {
        let (endpoint, _read_pool) = build_endpoint_with_unified_yatp(false, 1);
        let semaphore = endpoint
            .semaphore
            .clone()
            .expect("non-fair YATP should retain the concurrency limiter");
        let permit = semaphore.try_acquire().unwrap();

        let handler_builder = Box::new(|_, _: &_| {
            Ok(
                UnaryFixture::new_with_duration_yieldable(Ok(coppb::Response::default()), 250)
                    .into_boxed(),
            )
        });
        let resp_future = endpoint.handle_unary_request(ParseCopRequestResult {
            req_tag: ReqTag::test,
            req_ctx: ReqContextInner::default_for_test().into(),
            remote_dispatch_precharge_bytes: 0,
            handler_builder,
        });
        let (resp_tx, resp_rx) = mpsc::channel();
        thread::scope(|s| {
            s.spawn(move || resp_tx.send(block_on(resp_future)).unwrap());
            let resp = resp_rx.recv_timeout(Duration::from_secs(10));
            // Release the permit first so that a blocked request can finish and
            // the scoped thread can be joined even if the assertion fails.
            drop(permit);
            let resp = resp
                .expect("the unary request is blocked by the concurrency limiter")
                .unwrap();
            assert!(!resp.has_region_error(), "{:?}", resp);
            assert!(resp.get_other_error().is_empty(), "{:?}", resp);
        });
    }

    fn build_endpoint_with_cpu_throttle(
        cpu_throttle_config: resource_control::CpuThrottleConfig,
        global_cpu_us: u64,
        keyspace_cpu_us: std::collections::HashMap<u32, u64>,
        read_pool_config: CoprReadPoolConfig,
    ) -> (Endpoint<BTreeEngine>, BTreeEngine) {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(&read_pool_config, engine.clone()));
        let cm = ConcurrencyManager::new(1.into());
        let mut copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let mut resource_control_config = resource_control::Config::default();
        resource_control_config.enabled = true;

        let mut controller = ResourceController::new(resource_control_config.clone());
        let read_limiter = ReadLimiter::new(resource_control_config);
        let manager = Arc::new(CpuThrottleManager::new(
            cpu_throttle_config,
            global_cpu_us,
            keyspace_cpu_us,
        ));
        read_limiter.set_cpu_throttle_manager(manager);
        controller.set_read_limiter(read_limiter);
        copr.set_resource_controller(controller);
        (copr, engine)
    }

    fn make_req_ctx_with_priority(
        keyspace_id: u32,
        priority: kvrpcpb::CommandPri,
        deadline: Duration,
    ) -> ReqContext {
        let mut context = kvrpcpb::Context::default();
        context.set_keyspace_id(keyspace_id);
        context.set_priority(priority);
        ReqContext::new(
            context,
            Vec::new(),
            deadline,
            None,
            None,
            txn_types::TimeStamp::max(),
            None,
            None,
        )
    }

    fn make_batch_dag_request(
        keyspace_id: u32,
        priority: kvrpcpb::CommandPri,
        max_execution_duration_ms: u64,
    ) -> coppb::Request {
        let mut req = coppb::Request::default();
        req.mut_context().set_isolation_level(IsolationLevel::Si);
        req.mut_context().set_keyspace_id(keyspace_id);
        req.mut_context().set_priority(priority);
        req.mut_context()
            .set_max_execution_duration_ms(max_execution_duration_ms);
        req.set_start_ts(100);
        req.set_tp(REQ_TYPE_DAG);

        let mut main_range = coppb::KeyRange::default();
        main_range.set_start(tidb_query_datatype::codec::table::encode_row_key(1, 0));
        main_range.set_end(tidb_query_datatype::codec::table::encode_row_key(1, 10));
        req.mut_ranges().push(main_range);

        let mut scan = Executor::default();
        scan.set_tp(ExecType::TypeTableScan);
        scan.mut_tbl_scan().set_table_id(1);
        let mut col = tipb::ColumnInfo::new();
        col.set_column_id(1);
        scan.mut_tbl_scan().mut_columns().push(col);
        let mut dag = DagRequest::default();
        dag.mut_executors().push(scan);
        req.set_data(dag.write_to_bytes().unwrap());

        let mut batch_task = coppb::StoreBatchTask::new();
        batch_task.set_task_id(42);
        let mut batch_range = coppb::KeyRange::default();
        batch_range.set_start(tidb_query_datatype::codec::table::encode_row_key(1, 10));
        batch_range.set_end(tidb_query_datatype::codec::table::encode_row_key(1, 20));
        batch_task.mut_ranges().push(batch_range);
        req.mut_tasks().push(batch_task);

        req
    }

    fn run_tracked_unary_request(
        copr: Endpoint<BTreeEngine>,
        engine: BTreeEngine,
        req_ctx: ReqContext,
        handler_builder: RequestHandlerBuilder<<BTreeEngine as Engine>::Snap>,
    ) -> Result<MemoryTraceGuard<coppb::Response>> {
        run_tracked_unary_request_with_fair_gate(
            copr,
            engine,
            req_ctx,
            handler_builder,
            false,
            None,
        )
    }

    fn run_tracked_unary_request_with_fair_gate(
        copr: Endpoint<BTreeEngine>,
        engine: BTreeEngine,
        req_ctx: ReqContext,
        handler_builder: RequestHandlerBuilder<<BTreeEngine as Engine>::Snap>,
        fair_global_cpu_gate_active: bool,
        read_limiter_override: Option<ReadLimiter>,
    ) -> Result<MemoryTraceGuard<coppb::Response>> {
        run_tracked_unary_request_with_fair_gate_and_recorder(
            copr,
            engine,
            req_ctx,
            handler_builder,
            fair_global_cpu_gate_active,
            read_limiter_override,
            None,
            None,
        )
    }

    fn run_tracked_unary_request_with_limiters(
        copr: Endpoint<BTreeEngine>,
        engine: BTreeEngine,
        req_ctx: ReqContext,
        handler_builder: RequestHandlerBuilder<<BTreeEngine as Engine>::Snap>,
        read_limiter_override: Option<ReadLimiter>,
        keyspace_read_limiter_override: Option<KeyspaceReadLimiter>,
    ) -> Result<MemoryTraceGuard<coppb::Response>> {
        run_tracked_unary_request_with_fair_gate_and_recorder(
            copr,
            engine,
            req_ctx,
            handler_builder,
            false,
            read_limiter_override,
            keyspace_read_limiter_override,
            None,
        )
    }

    fn run_tracked_unary_request_with_fair_gate_and_recorder(
        copr: Endpoint<BTreeEngine>,
        engine: BTreeEngine,
        req_ctx: ReqContext,
        handler_builder: RequestHandlerBuilder<<BTreeEngine as Engine>::Snap>,
        fair_global_cpu_gate_active: bool,
        read_limiter_override: Option<ReadLimiter>,
        keyspace_read_limiter_override: Option<KeyspaceReadLimiter>,
        poll_cpu_recorder: Option<Arc<CoprReadPoolPollCpuRecorder>>,
    ) -> Result<MemoryTraceGuard<coppb::Response>> {
        let keyspace_id = req_ctx.context.get_keyspace_id();
        let tracker_token = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(RequestInfo::new(
            &req_ctx.context,
            RequestType::CoprocessorDag,
            0,
        )));
        set_tls_tracker_token(tracker_token);
        let tracker = Box::new(Tracker::new(req_ctx, ReqTag::test, copr.slow_log_threshold));
        set_tls_engine(engine);
        let read_limiter = read_limiter_override.or_else(|| copr.read_limiter.clone());
        let keyspace_read_limiter = keyspace_read_limiter_override.or_else(|| {
            read_limiter
                .as_ref()
                .and_then(|limiter| limiter.get_limiter(keyspace_id))
        });
        let result = block_on(Endpoint::<BTreeEngine>::handle_unary_request_impl(
            tracker,
            handler_builder,
            0,
            None,
            copr.remote_ctx.clone(),
            tracker_token,
            resource_metering::ResourceTagFactory::new_for_test().new_tag(&Default::default()),
            copr.resource_publisher.clone(),
            poll_cpu_recorder,
            fair_global_cpu_gate_active,
            read_limiter,
            keyspace_read_limiter,
            false,
            false,
        ))
        .map(|HandlerOutput { response, state }| match state {
            HandlerOutputState::Ready => response,
        });
        unsafe { destroy_tls_engine::<BTreeEngine>() };
        clear_tls_tracker_token();
        GLOBAL_TRACKERS.remove(tracker_token);
        result
    }

    fn wait_for_low_priority_bucket_available(
        copr: &Endpoint<BTreeEngine>,
        expected_available: u64,
    ) {
        let manager = copr
            .read_limiter
            .as_ref()
            .and_then(|read_limiter| read_limiter.get_cpu_throttle_manager())
            .expect("cpu throttle manager should exist");
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if manager.low_priority_dag_available() == expected_available {
                return;
            }
            thread::sleep(Duration::from_millis(5));
        }
        panic!(
            "low-priority bucket did not reach expected availability {}, actual {}",
            expected_available,
            manager.low_priority_dag_available()
        );
    }

    /// A unary `RequestHandler` that always produces a fixture.
    struct UnaryFixture {
        handle_duration_millis: u64,
        yieldable: bool,
        start_signal: Option<mpsc::Sender<()>>,
        runtime_budget_installed: Option<Arc<AtomicBool>>,
        result: Option<Result<coppb::Response>>,
    }

    impl UnaryFixture {
        pub fn new(result: Result<coppb::Response>) -> UnaryFixture {
            UnaryFixture {
                handle_duration_millis: 0,
                yieldable: false,
                start_signal: None,
                runtime_budget_installed: None,
                result: Some(result),
            }
        }

        pub fn new_with_duration(
            result: Result<coppb::Response>,
            handle_duration_millis: u64,
        ) -> UnaryFixture {
            UnaryFixture {
                handle_duration_millis,
                yieldable: false,
                start_signal: None,
                runtime_budget_installed: None,
                result: Some(result),
            }
        }

        pub fn new_with_duration_and_start_signal(
            result: Result<coppb::Response>,
            handle_duration_millis: u64,
            start_signal: mpsc::Sender<()>,
        ) -> UnaryFixture {
            UnaryFixture {
                handle_duration_millis,
                yieldable: false,
                start_signal: Some(start_signal),
                runtime_budget_installed: None,
                result: Some(result),
            }
        }

        pub fn new_with_duration_yieldable(
            result: Result<coppb::Response>,
            handle_duration_millis: u64,
        ) -> UnaryFixture {
            UnaryFixture {
                handle_duration_millis,
                yieldable: true,
                start_signal: None,
                runtime_budget_installed: None,
                result: Some(result),
            }
        }

        pub fn new_with_runtime_budget_observer(
            result: Result<coppb::Response>,
            runtime_budget_installed: Arc<AtomicBool>,
        ) -> UnaryFixture {
            UnaryFixture {
                handle_duration_millis: 0,
                yieldable: false,
                start_signal: None,
                runtime_budget_installed: Some(runtime_budget_installed),
                result: Some(result),
            }
        }
    }

    #[async_trait]
    impl RequestHandler for UnaryFixture {
        async fn handle_request(&mut self) -> Result<HandlerOutput> {
            if let Some(start_signal) = self.start_signal.take() {
                let _ = start_signal.send(());
            }
            if self.yieldable {
                // We split the task into small executions of 100 milliseconds.
                for _ in 0..self.handle_duration_millis / 100 {
                    thread::sleep(Duration::from_millis(100));
                    yatp::task::future::reschedule().await;
                }
                thread::sleep(Duration::from_millis(self.handle_duration_millis % 100));
            } else {
                thread::sleep(Duration::from_millis(self.handle_duration_millis));
            }

            self.result.take().unwrap().map(HandlerOutput::ready)
        }

        fn set_copr_runtime_budget(
            &mut self,
            budget: Option<tidb_query_executors::interface::CoprRuntimeBudgetRef>,
        ) -> bool {
            let Some(runtime_budget_installed) = &self.runtime_budget_installed else {
                return false;
            };
            runtime_budget_installed.store(budget.is_some(), Ordering::SeqCst);
            true
        }
    }

    /// A streaming `RequestHandler` that always produces a fixture.
    struct StreamFixture {
        result_len: usize,
        result_iter: vec::IntoIter<Result<coppb::Response>>,
        handle_durations_millis: vec::IntoIter<u64>,
        nth: usize,
    }

    impl StreamFixture {
        pub fn new(result: Vec<Result<coppb::Response>>) -> StreamFixture {
            let len = result.len();
            StreamFixture {
                result_len: len,
                result_iter: result.into_iter(),
                handle_durations_millis: vec![0; len].into_iter(),
                nth: 0,
            }
        }

        pub fn new_with_duration(
            result: Vec<Result<coppb::Response>>,
            handle_durations_millis: Vec<u64>,
        ) -> StreamFixture {
            assert_eq!(result.len(), handle_durations_millis.len());
            StreamFixture {
                result_len: result.len(),
                result_iter: result.into_iter(),
                handle_durations_millis: handle_durations_millis.into_iter(),
                nth: 0,
            }
        }
    }

    #[async_trait]
    impl RequestHandler for StreamFixture {
        async fn handle_streaming_request(&mut self) -> Result<(Option<coppb::Response>, bool)> {
            let is_finished = if self.result_len == 0 {
                true
            } else {
                self.nth >= (self.result_len - 1)
            };
            let ret = match self.result_iter.next() {
                None => {
                    assert!(is_finished);
                    Ok((None, is_finished))
                }
                Some(val) => {
                    let handle_duration_ms = self.handle_durations_millis.next().unwrap();
                    thread::sleep(Duration::from_millis(handle_duration_ms));
                    match val {
                        Ok(resp) => Ok((Some(resp), is_finished)),
                        Err(e) => Err(e),
                    }
                }
            };
            self.nth += 1;

            ret
        }
    }

    /// A streaming `RequestHandler` that produces values according a closure.
    struct StreamFromClosure {
        result_generator: Box<dyn Fn(usize) -> HandlerStreamStepResult + Send>,
        nth: usize,
    }

    impl StreamFromClosure {
        pub fn new<F>(result_generator: F) -> StreamFromClosure
        where
            F: Fn(usize) -> HandlerStreamStepResult + Send + 'static,
        {
            StreamFromClosure {
                result_generator: Box::new(result_generator),
                nth: 0,
            }
        }
    }

    #[async_trait]
    impl RequestHandler for StreamFromClosure {
        async fn handle_streaming_request(&mut self) -> Result<(Option<coppb::Response>, bool)> {
            let result = (self.result_generator)(self.nth);
            self.nth += 1;
            result
        }
    }

    #[test]
    fn test_outdated_request() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        // a normal request
        let handler_builder =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed()));
        let resp = block_on(
            copr.handle_unary_request(ParseCopRequestResult::default_for_test(handler_builder)),
        )
        .unwrap();
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );

        // an outdated request
        let handler_builder =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed()));
        let outdated_req_ctx = ReqContext::new(
            Default::default(),
            Vec::new(),
            Duration::from_secs(0),
            None,
            None,
            TimeStamp::max(),
            None,
            None,
        );
        block_on(copr.handle_unary_request(ParseCopRequestResult {
            req_ctx: outdated_req_ctx,
            req_tag: ReqTag::test,
            remote_dispatch_precharge_bytes: 0,
            handler_builder,
        }))
        .unwrap_err();
    }

    #[test]
    fn test_stack_guard() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let mut copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );
        copr.recursion_limit = 100;

        let req = {
            let mut expr = Expr::default();
            for _ in 0..101 {
                let mut e = Expr::default();
                e.mut_children().push(expr);
                expr = e;
            }
            let mut e = Executor::default();
            e.mut_selection().mut_conditions().push(expr);
            let mut dag = DagRequest::default();
            dag.mut_executors().push(e);
            let mut req = coppb::Request::default();
            req.set_tp(REQ_TYPE_DAG);
            req.set_data(dag.write_to_bytes().unwrap());
            req
        };

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(!resp.get_other_error().is_empty());
    }

    #[test]
    fn test_invalid_req_type() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let mut req = coppb::Request::default();
        req.set_tp(9999);

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(!resp.get_other_error().is_empty());
    }

    #[test]
    fn test_api_v3_request_is_rejected() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let mut req = coppb::Request::default();
        req.mut_context().set_api_version(ApiVersion::V3);

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(
            resp.get_other_error()
                .contains("API V3 is not supported on the cloud-engine branch"),
            "unexpected response: {:?}",
            resp
        );
    }

    #[test]
    fn test_invalid_req_body() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_DAG);
        req.set_data(vec![1, 2, 3]);

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(!resp.get_other_error().is_empty());
    }

    const DB9_TEST_REGION_ID: u64 = 23;
    const DB9_TEST_PEER_ID: u64 = 12;
    const DB9_TEST_STORE_ID: u64 = 100;

    fn build_db9_test_endpoint(engine: TestKvEngine) -> Endpoint<TestKvEngine> {
        let (start_key, end_key) = db9_test_snapshot_range(&engine);
        let region_info_accessor =
            RegionInfoAccessor::new_with_regions_for_test(vec![RegionInfo::new(
                metapb::Region {
                    id: DB9_TEST_REGION_ID,
                    start_key,
                    end_key,
                    peers: vec![metapb::Peer {
                        id: DB9_TEST_PEER_ID,
                        store_id: DB9_TEST_STORE_ID,
                        ..Default::default()
                    }]
                    .into(),
                    ..Default::default()
                },
                StateRole::Leader,
                0,
            )]);
        build_db9_test_endpoint_with_config(
            engine,
            Config::default(),
            ConcurrencyManager::new(1.into()),
            Some(region_info_accessor),
        )
    }

    #[test]
    fn test_batched_full_sampling_responses_are_separate_by_default() {
        let product = ProductTable::new();
        let mut engine = TestKvEngine::new().unwrap();
        let column_ids: Vec<_> = product
            .columns
            .iter()
            .map(|(_, column)| column.id)
            .collect();
        for (offset, id) in [1, 4, 5, 9, 10, 11].iter().copied().enumerate() {
            let key = table::encode_row_key(product.id, id);
            let value = table::encode_row(
                &mut EvalContext::default(),
                vec![
                    Datum::I64(id),
                    Datum::Bytes(format!("name:{id}").into_bytes()),
                    Datum::I64(id),
                ],
                &column_ids,
            )
            .unwrap();
            let start_ts = 10 + offset as u64 * 2;
            put_db9_committed_row(&mut engine, key, value, start_ts, start_ts + 1);
        }
        let copr = build_db9_test_endpoint(engine);

        let mut columns_req = AnalyzeColumnsReq::default();
        columns_req.set_columns_info(product.columns_info().into());
        columns_req.set_sample_rate(1.0);
        columns_req.set_sketch_size(1_000);
        let mut analyze_req = AnalyzeReq::default();
        analyze_req.set_tp(AnalyzeType::TypeFullSampling);
        analyze_req.set_col_req(columns_req);

        let peer = metapb::Peer {
            id: DB9_TEST_PEER_ID,
            store_id: DB9_TEST_STORE_ID,
            ..Default::default()
        };
        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_ANALYZE);
        req.set_data(analyze_req.write_to_bytes().unwrap());
        req.set_start_ts(100);
        req.mut_context().set_api_version(ApiVersion::V2);
        req.mut_context().set_keyspace_id(1);
        req.mut_context().set_region_id(DB9_TEST_REGION_ID);
        req.mut_context().set_peer(peer.clone());

        let add_keyspace_prefix = |mut range: coppb::KeyRange| {
            let prefix = ApiV2::get_txn_keyspace_prefix(1);
            range.set_start([prefix.as_slice(), range.get_start()].concat());
            range.set_end([prefix.as_slice(), range.get_end()].concat());
            range
        };
        req.set_ranges(vec![add_keyspace_prefix(product.get_record_range(1, 1))].into());
        for (task_id, (start, end)) in [(1, (4, 5)), (2, (9, 11))] {
            let mut task = coppb::StoreBatchTask::default();
            task.set_task_id(task_id);
            task.set_region_id(DB9_TEST_REGION_ID);
            task.set_peer(peer.clone());
            task.set_ranges(vec![add_keyspace_prefix(product.get_record_range(start, end))].into());
            req.tasks.push(task);
        }
        let parse_collector = |data: &[u8]| {
            let mut response = AnalyzeColumnsResp::default();
            response.merge_from_bytes(data).unwrap();
            response.take_row_collector()
        };

        let mut response = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(!response.has_region_error(), "{:?}", response);
        assert!(response.get_other_error().is_empty(), "{:?}", response);
        assert_eq!(parse_collector(response.get_data()).get_count(), 1);
        let batch_responses = response.take_batch_responses();
        assert_eq!(batch_responses.len(), 2);
        for (batch_response, (task_id, expected_count)) in
            batch_responses.iter().zip([(1, 2), (2, 3)])
        {
            assert_eq!(batch_response.get_task_id(), task_id);
            assert!(!batch_response.get_data_merged_into_response());
            assert_eq!(
                parse_collector(batch_response.get_data()).get_count(),
                expected_count
            );
        }
    }

    fn build_db9_test_endpoint_with_config<E: crate::storage::Engine>(
        engine: E,
        config: Config,
        concurrency_manager: ConcurrencyManager,
        region_info_accessor: Option<RegionInfoAccessor>,
    ) -> Endpoint<E> {
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        Endpoint::<E>::new(
            &config,
            read_pool.handle(),
            concurrency_manager,
            region_info_accessor,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        )
    }

    fn make_db9_unary_request_with_ranges(
        dag: Db9DagRequest,
        ranges: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> coppb::Request {
        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_DB9_DAG);
        req.set_start_ts(u64::MAX);
        req.mut_context().set_isolation_level(IsolationLevel::Si);
        req.mut_context().set_region_id(DB9_TEST_REGION_ID);
        req.mut_context().set_peer(metapb::Peer {
            id: DB9_TEST_PEER_ID,
            store_id: DB9_TEST_STORE_ID,
            ..Default::default()
        });

        for (start, end) in ranges {
            let mut key_range = coppb::KeyRange::default();
            key_range.set_start(start);
            key_range.set_end(end);
            req.mut_ranges().push(key_range);
        }
        req.set_data(dag.write_to_bytes().unwrap());
        req
    }

    fn make_db9_unary_request(dag: Db9DagRequest, start: Vec<u8>, end: Vec<u8>) -> coppb::Request {
        make_db9_unary_request_with_ranges(dag, vec![(start, end)])
    }

    fn make_remote_test_dag_request(engine: &TestKvEngine, scan_type: ExecType) -> coppb::Request {
        let mut scan = Executor::default();
        scan.set_tp(scan_type);
        let mut col = tipb::ColumnInfo::new();
        col.set_column_id(1);
        match scan_type {
            ExecType::TypeTableScan => {
                scan.mut_tbl_scan().set_table_id(1);
                scan.mut_tbl_scan().mut_columns().push(col);
            }
            ExecType::TypeIndexScan => {
                scan.mut_idx_scan().set_table_id(1);
                scan.mut_idx_scan().set_index_id(1);
                scan.mut_idx_scan().mut_columns().push(col);
            }
            _ => unreachable!("test only supports table and index scans"),
        }

        let mut dag = DagRequest::default();
        dag.mut_executors().push(scan);

        let (start, end) = match scan_type {
            ExecType::TypeTableScan => (
                tidb_query_datatype::codec::table::encode_row_key(1, 0),
                tidb_query_datatype::codec::table::encode_row_key(1, 1),
            ),
            ExecType::TypeIndexScan => {
                let start = tidb_query_datatype::codec::table::encode_index_seek_key(1, 1, &[]);
                let mut end = start.clone();
                convert_to_prefix_next(&mut end);
                (start, end)
            }
            _ => unreachable!("test only supports table and index scans"),
        };
        let snap = engine.engine.get_shard(1).unwrap().new_snap_access();
        let keyspace_id = snap.get_keyspace_id();
        let prefix = api_version::ApiV2::get_txn_keyspace_prefix(keyspace_id);
        let mut scoped_start = prefix.clone();
        scoped_start.extend(start);
        let mut scoped_end = prefix;
        scoped_end.extend(end);

        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_DAG);
        req.set_start_ts(u64::MAX);
        req.mut_context().set_isolation_level(IsolationLevel::Si);
        req.mut_context().set_api_version(ApiVersion::V2);
        req.mut_context().set_keyspace_id(keyspace_id);
        req.mut_context().set_region_id(DB9_TEST_REGION_ID);
        req.mut_context().set_peer(metapb::Peer {
            id: DB9_TEST_PEER_ID,
            store_id: DB9_TEST_STORE_ID,
            ..Default::default()
        });

        let mut key_range = coppb::KeyRange::default();
        key_range.set_start(scoped_start);
        key_range.set_end(scoped_end);
        req.mut_ranges().push(key_range);
        req.set_data(dag.write_to_bytes().unwrap());
        req
    }

    // Keep the full shard range and legacy request context so these cache tests
    // still exercise the remote dispatch policy on a cache miss.
    fn make_remote_cache_test_dag_request(
        engine: &TestKvEngine,
        cache_version: u64,
    ) -> coppb::Request {
        let mut scan = Executor::default();
        scan.set_tp(ExecType::TypeTableScan);
        scan.mut_tbl_scan().set_table_id(1);
        let mut col = tipb::ColumnInfo::new();
        col.set_column_id(1);
        scan.mut_tbl_scan().mut_columns().push(col);

        let mut dag = DagRequest::default();
        dag.mut_executors().push(scan);

        let (start, end) = db9_test_snapshot_range(engine);
        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_DAG);
        req.set_start_ts(u64::MAX);
        req.set_is_cache_enabled(true);
        req.set_cache_if_match_version(cache_version);
        req.mut_context().set_isolation_level(IsolationLevel::Si);
        req.mut_context().set_region_id(DB9_TEST_REGION_ID);
        req.mut_context().set_peer(metapb::Peer {
            id: DB9_TEST_PEER_ID,
            store_id: DB9_TEST_STORE_ID,
            ..Default::default()
        });

        let mut key_range = coppb::KeyRange::default();
        key_range.set_start(start);
        key_range.set_end(end);
        req.mut_ranges().push(key_range);
        req.set_data(dag.write_to_bytes().unwrap());
        req
    }

    fn make_db9_row_fetch_request(
        engine: &mut TestKvEngine,
        db_id: u64,
        table_id: u64,
        index_id: u64,
    ) -> (Db9DagRequest, Vec<u8>) {
        let pk_bytes = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(7),
        ]);
        put_db9_committed_row(
            engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &pk_bytes),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(7),
                crate::coprocessor::db9::TestStoredValue::Text("alpha".to_owned()),
            ]),
            120,
            121,
        );

        let index_key = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Text(
                "alpha".to_owned(),
            )],
            None,
        );
        put_db9_committed_row(engine, index_key.clone(), pk_bytes, 130, 131);

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_table().mut_pk_indices().push(0);
        dag.mut_table()
            .mut_indexes()
            .push(db9_index(index_id, "name_idx", &["name"], true));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindIndex);
        dag.mut_scan().set_index_id(index_id);
        dag.mut_scan().set_index_name("name_idx".to_owned());
        dag.mut_scan().set_require_row_fetch(true);

        (dag, index_key)
    }

    fn run_remote_cop_result(
        req: coppb::Request,
        snap: <TestKvEngine as crate::storage::Engine>::Snap,
    ) -> Result<RemoteCopResult> {
        let tracker_token = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(RequestInfo::new(
            req.get_context(),
            RequestType::CoprocessorDag,
            req.get_start_ts(),
        )));
        set_tls_tracker_token(tracker_token);
        let result = block_on(parse_request_and_handle_remote_cop(
            req,
            None,
            Duration::from_secs(60),
            1024,
            snap,
        ));
        clear_tls_tracker_token();
        GLOBAL_TRACKERS.remove(tracker_token);
        result
    }

    fn run_remote_cop_request(
        req: coppb::Request,
        snap: <TestKvEngine as crate::storage::Engine>::Snap,
    ) -> Result<MemoryTraceGuard<coppb::Response>> {
        run_remote_cop_result(req, snap).map(|result| result.response)
    }

    #[test]
    fn test_store_batch_dag_paging_returns_complete_top_and_child_results() {
        let mut engine = TestKvEngine::new().unwrap();
        let mut req = make_remote_test_dag_request(&engine, ExecType::TypeTableScan);
        let scope =
            api_version::ApiV2::get_txn_keyspace_prefix(req.get_context().get_keyspace_id());
        let key = |handle| [scope.clone(), table::encode_row_key(1, handle)].concat();
        for handle in 0..100 {
            put_db9_committed_row(&mut engine, key(handle), vec![0], 10, 11);
        }

        let mut dag = DagRequest::default();
        dag.merge_from_bytes(req.get_data()).unwrap();
        let column = &mut dag.mut_executors()[0].mut_tbl_scan().mut_columns()[0];
        column.set_pk_handle(true);
        column.set_tp(tidb_query_datatype::FieldTypeTp::LongLong as i32);
        dag.set_output_offsets(vec![0]);
        req.set_data(dag.write_to_bytes().unwrap());
        req.mut_ranges()[0].set_end(key(50));

        let mut config = Config::default();
        config.cop_max_resp_size = ReadableSize(1);
        let copr = build_db9_test_endpoint_with_config(
            engine,
            config,
            ConcurrencyManager::new(1.into()),
            None,
        );
        let unary = block_on(copr.parse_and_handle_unary_request(req.clone(), None));
        assert!(
            unary.has_range(),
            "expected the response-size threshold to trigger paging"
        );

        req.set_paging_size(1);
        let mut child = coppb::StoreBatchTask::new();
        child.set_task_id(42);
        child.set_region_id(req.get_context().get_region_id());
        child.set_peer(req.get_context().get_peer().clone());
        child.set_region_epoch(req.get_context().get_region_epoch().clone());
        child.mut_ranges().push(coppb::KeyRange {
            start: key(50),
            end: key(100),
            ..Default::default()
        });
        req.mut_tasks().push(child);
        let response = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(!response.has_range());
        assert_eq!(response.get_batch_responses().len(), 1);
        let child = &response.get_batch_responses()[0];
        assert_eq!(child.get_task_id(), 42);
        for data in [response.get_data(), child.get_data()] {
            let mut output = tipb::SelectResponse::default();
            output.merge_from_bytes(data).unwrap();
            assert_eq!(output.get_output_counts(), &[50]);
        }
    }

    #[test]
    fn test_remote_cop_scan_stats_distinguish_table_and_index_requests() {
        for (scan_type, expected_kind) in [
            (ExecType::TypeTableScan, RemoteCopRequestKind::Select),
            (ExecType::TypeIndexScan, RemoteCopRequestKind::Index),
        ] {
            let mut engine = TestKvEngine::new().unwrap();
            let snap = block_on(crate::storage::Engine::async_snapshot(
                &mut engine,
                Default::default(),
            ))
            .unwrap();

            let result =
                run_remote_cop_result(make_remote_test_dag_request(&engine, scan_type), snap)
                    .unwrap();

            assert_eq!(result.scan_stats.request_kind, expected_kind);
        }
    }

    #[test]
    fn test_cache_hit_skips_remote_coprocessor_dispatch() {
        let mut engine = TestKvEngine::new().unwrap();
        let snap = block_on(crate::storage::Engine::async_snapshot(
            &mut engine,
            Default::default(),
        ))
        .unwrap();
        let data_version = snap.ext().get_data_version().unwrap();
        let mut copr = build_db9_test_endpoint(engine.clone());
        copr.set_remote_url(Arc::new(VersionTrack::new(KvEngineConfig {
            remote_coprocessor_addr: "%%%invalid-dag-remote-uri%%%".to_owned(),
            remote_coprocessor_min_blocks_size: 0,
            remote_coprocessor_min_process_duration: tikv_util::config::ReadableDuration::millis(1),
            remote_coprocessor_load_aware: false,
            ..KvEngineConfig::default()
        })));

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_remote_cache_test_dag_request(&engine, data_version),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "cache hit should not reach invalid remote URL: {}",
            resp.get_other_error()
        );
        assert!(resp.get_is_cache_hit());
        assert_eq!(resp.get_cache_last_version(), data_version);
        assert!(resp.get_data().is_empty());

        let remote_resp = block_on(copr.parse_and_handle_unary_request(
            make_remote_cache_test_dag_request(&engine, data_version.saturating_add(1)),
            None,
        ));
        assert!(!remote_resp.get_is_cache_hit());
        assert!(
            remote_resp.get_other_error().contains("invalid"),
            "mismatched cache version should still exercise the remote path, got: {}",
            remote_resp.get_other_error()
        );
    }

    #[test]
    fn test_remote_continuation_cache_admission_uses_client_paging_budget() {
        let mut page = coppb::Response::default();
        page.mut_range().set_end(vec![1]);
        page.set_can_be_cached(true);
        let body = bytes::Bytes::from(page.write_to_bytes().unwrap());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        runtime.spawn(async move {
            let service = hyper::service::make_service_fn(move |_| {
                let body = body.clone();
                async move {
                    Ok::<_, std::convert::Infallible>(hyper::service::service_fn(
                        move |request: hyper::Request<hyper::Body>| {
                            let response = hyper::Response::new(hyper::Body::from(body.clone()));
                            async move {
                                hyper::body::to_bytes(request.into_body()).await.unwrap();
                                Ok::<_, std::convert::Infallible>(response)
                            }
                        },
                    ))
                }
            });
            hyper::Server::from_tcp(listener)
                .unwrap()
                .serve(service)
                .await
                .unwrap();
        });
        let engine = TestKvEngine::new().unwrap();
        let mut copr = build_db9_test_endpoint(engine.clone());
        copr.set_remote_url(Arc::new(VersionTrack::new(KvEngineConfig {
            remote_coprocessor_addr: format!("http://{addr}/coprocessor"),
            remote_coprocessor_min_blocks_size: 0,
            remote_coprocessor_load_aware: false,
            ..KvEngineConfig::default()
        })));

        for (rows, bytes, cacheable) in [(0, 0, false), (1, 0, true), (0, 1, true)] {
            let mut req = make_remote_cache_test_dag_request(&engine, u64::MAX);
            req.set_paging_size(rows);
            req.set_paging_size_bytes(bytes);
            let resp = block_on(copr.parse_and_handle_unary_request(req, None));
            assert_eq!(resp.get_range(), page.get_range(), "{:?}", &*resp);
            assert_eq!(resp.get_can_be_cached(), cacheable);
        }
    }

    #[test]
    fn test_stream_cache_match_does_not_use_copr_cache_hit() {
        let mut engine = TestKvEngine::new().unwrap();
        let row_key = table::encode_row_key(1, 0);
        let row_value =
            table::encode_row(&mut EvalContext::default(), vec![Datum::I64(1)], &[1]).unwrap();
        put_db9_committed_row(&mut engine, row_key, row_value, 1, 2);
        let snap = block_on(crate::storage::Engine::async_snapshot(
            &mut engine,
            Default::default(),
        ))
        .unwrap();
        let data_version = snap.ext().get_data_version().unwrap();
        let mut copr = build_db9_test_endpoint(engine.clone());
        copr.set_remote_url(Arc::new(VersionTrack::new(KvEngineConfig {
            remote_coprocessor_addr: "%%%invalid-dag-remote-uri%%%".to_owned(),
            remote_coprocessor_min_blocks_size: 0,
            remote_coprocessor_min_process_duration: tikv_util::config::ReadableDuration::millis(1),
            remote_coprocessor_load_aware: false,
            ..KvEngineConfig::default()
        })));

        let mut request = make_remote_test_dag_request(&engine, ExecType::TypeTableScan);
        request.set_is_cache_enabled(true);
        request.set_cache_if_match_version(data_version);
        let responses = block_on_stream(copr.parse_and_handle_stream_request(request, None))
            .collect::<Vec<_>>();
        assert_eq!(responses.len(), 1);
        assert!(
            !responses[0].get_is_cache_hit(),
            "streaming requests must not use the coprocessor cache-hit response"
        );
        assert!(
            responses[0].get_other_error().is_empty(),
            "cache-valid streaming request should run locally, got: {}",
            responses[0].get_other_error()
        );
    }

    fn put_db9_committed_row<E: crate::storage::Engine>(
        engine: &mut E,
        key: Vec<u8>,
        value: Vec<u8>,
        start_ts: u64,
        commit_ts: u64,
    ) {
        must_prewrite_put(engine, &key, &value, &key, start_ts);
        must_commit(engine, &key, start_ts, commit_ts);
    }

    fn db9_test_snapshot_range(engine: &TestKvEngine) -> (Vec<u8>, Vec<u8>) {
        // TestKvEngine snapshots expose shard outer bounds, so endpoint requests
        // must stay within that physical range even though DB9 keys are logical.
        let snap = engine.engine.get_shard(1).unwrap().new_snap_access();
        (
            snap.clone_start_key().to_vec(),
            snap.clone_end_key().to_vec(),
        )
    }

    fn db9_test_scope_raw_key(engine: &TestKvEngine, raw_key: Vec<u8>) -> Vec<u8> {
        let snap = engine.engine.get_shard(1).unwrap().new_snap_access();
        crate::coprocessor::db9::test_encode_snapshot_scoped_txn_raw_key(
            snap.clone_start_key().as_ref(),
            &raw_key,
        )
    }

    fn db9_test_table_data_range(db_id: u64, table_id: u64) -> (Vec<u8>, Vec<u8>) {
        let start = crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[]);
        let mut end = start.clone();
        convert_to_prefix_next(&mut end);
        (start, end)
    }

    fn db9_test_scoped_table_data_range(
        engine: &TestKvEngine,
        db_id: u64,
        table_id: u64,
    ) -> (Vec<u8>, Vec<u8>) {
        let (start, end) = db9_test_table_data_range(db_id, table_id);
        (
            db9_test_scope_raw_key(engine, start),
            db9_test_scope_raw_key(engine, end),
        )
    }

    fn db9_type(kind: Db9TypeKind) -> Db9Type {
        let mut out = Db9Type::default();
        out.set_kind(kind);
        out
    }

    fn db9_column(name: &str, kind: Db9TypeKind) -> Db9ColumnInfo {
        let mut out = Db9ColumnInfo::default();
        out.set_name(name.to_owned());
        out.set_data_type(db9_type(kind));
        out.set_nullable(false);
        out
    }

    fn db9_index(index_id: u64, index_name: &str, columns: &[&str], unique: bool) -> Db9IndexInfo {
        let mut out = Db9IndexInfo::default();
        out.set_index_id(index_id);
        out.set_index_name(index_name.to_owned());
        for column in columns {
            out.mut_columns().push((*column).to_owned());
        }
        out.set_unique(unique);
        out
    }

    fn db9_column_expr(index: u32, name: &str, kind: Db9TypeKind) -> Db9Expr {
        let mut expr = Db9Expr::default();
        expr.set_return_type(db9_type(kind));
        let mut column = Db9ColumnRefExpr::default();
        column.set_column_index(index);
        column.set_column_name(name.to_owned());
        expr.set_column_ref(column);
        expr
    }

    fn db9_bool_const_expr(value: bool) -> Db9Expr {
        let mut expr = Db9Expr::default();
        expr.set_return_type(db9_type(Db9TypeKind::Db9TypeKindBoolean));
        let mut constant = Db9ConstantExpr::default();
        let mut wire = Db9Value::default();
        wire.set_bool_value(value);
        constant.set_value(wire);
        expr.set_constant(constant);
        expr
    }

    fn db9_text_const_expr(value: &str) -> Db9Expr {
        let mut expr = Db9Expr::default();
        expr.set_return_type(db9_type(Db9TypeKind::Db9TypeKindText));
        let mut constant = Db9ConstantExpr::default();
        let mut wire = Db9Value::default();
        wire.set_text_value(value.to_owned());
        constant.set_value(wire);
        expr.set_constant(constant);
        expr
    }

    fn db9_int32_const_expr(value: i32) -> Db9Expr {
        let mut expr = Db9Expr::default();
        expr.set_return_type(db9_type(Db9TypeKind::Db9TypeKindInt32));
        let mut constant = Db9ConstantExpr::default();
        let mut wire = Db9Value::default();
        wire.set_int32_value(value);
        constant.set_value(wire);
        expr.set_constant(constant);
        expr
    }

    fn db9_func_expr(name: &str, return_kind: Db9TypeKind, args: Vec<Db9Expr>) -> Db9Expr {
        let mut expr = Db9Expr::default();
        expr.set_return_type(db9_type(return_kind));
        let mut func = Db9FuncCallExpr::default();
        func.set_function_name(name.to_owned());
        func.set_args(args.into());
        expr.set_func_call(func);
        expr
    }

    fn db9_named_expr(name: &str, expr: Db9Expr) -> Db9NamedExpr {
        let mut out = Db9NamedExpr::default();
        out.set_output_name(name.to_owned());
        out.set_expr(expr);
        out
    }

    #[test]
    fn test_db9_unary_table_scan_response() {
        let db_id = 7;
        let table_id = 11;

        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(1),
                crate::coprocessor::db9::TestStoredValue::Text("alpha".to_owned()),
                crate::coprocessor::db9::TestStoredValue::Boolean(true),
            ]),
            10,
            20,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 2]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(7),
                crate::coprocessor::db9::TestStoredValue::Text("bravo".to_owned()),
                crate::coprocessor::db9::TestStoredValue::Boolean(false),
            ]),
            30,
            40,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);

        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("c1", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("c2", Db9TypeKind::Db9TypeKindText));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("c3", Db9TypeKind::Db9TypeKindBoolean));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 2);
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 2);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 2);
        assert_eq!(db9_resp.get_warnings().len(), 0);

        let first_row = &db9_resp.get_rows()[0];
        assert_eq!(first_row.get_values().len(), 3);
        assert_eq!(first_row.get_values()[0].get_int64_value(), 1);
        assert_eq!(first_row.get_values()[1].get_text_value(), "alpha");
        assert!(first_row.get_values()[2].get_bool_value());

        let second_row = &db9_resp.get_rows()[1];
        assert_eq!(second_row.get_values().len(), 3);
        assert_eq!(second_row.get_values()[0].get_int64_value(), 7);
        assert_eq!(second_row.get_values()[1].get_text_value(), "bravo");
        assert!(!second_row.get_values()[2].get_bool_value());
    }

    #[test]
    fn test_db9_unary_table_scan_api_v2_scoped_table_range_response() {
        let db_id = 7;
        let table_id = 11;

        let mut engine = TestKvEngine::new().unwrap();
        let scoped_row_key = db9_test_scope_raw_key(
            &engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
        );
        put_db9_committed_row(
            &mut engine,
            scoped_row_key,
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(1),
                crate::coprocessor::db9::TestStoredValue::Text("alpha".to_owned()),
            ]),
            10,
            20,
        );
        let (range_start, range_end) = db9_test_scoped_table_data_range(&engine, db_id, table_id);
        let snap = engine.engine.get_shard(1).unwrap().new_snap_access();
        let keyspace_id = snap.get_keyspace_id();
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("c1", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("c2", Db9TypeKind::Db9TypeKindText));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        let mut req = make_db9_unary_request(dag, range_start, range_end);
        req.mut_context().set_api_version(ApiVersion::V2);
        req.mut_context().set_keyspace_id(keyspace_id);

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 1);
        assert_eq!(
            db9_resp.get_rows()[0].get_values()[1].get_text_value(),
            "alpha"
        );
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 1);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 1);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 1);
    }

    #[test]
    fn test_db9_table_scan_ignores_out_of_scope_keys_in_wide_snapshot_range() {
        let db_id = 8;
        let table_id = 12;
        let other_table_id = 13;

        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(1),
            ]),
            10,
            20,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, other_table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(999),
            ]),
            30,
            40,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("value", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected DB9 other_error: {}",
            resp.get_other_error()
        );

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 1);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 1);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 1);
    }

    #[test]
    fn test_db9_limit_is_applied() {
        let db_id = 9;
        let table_id = 21;

        let mut engine = TestKvEngine::new().unwrap();
        for (index, (row_key, value)) in [
            ([0_u8, 1_u8], 10_i64),
            ([0_u8, 2_u8], 20_i64),
            ([0_u8, 3_u8], 30_i64),
        ]
        .iter()
        .copied()
        .enumerate()
        {
            let start_ts = 50 + (index as u64 * 10);
            put_db9_committed_row(
                &mut engine,
                crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &row_key),
                crate::coprocessor::db9::test_encode_row(vec![
                    crate::coprocessor::db9::TestStoredValue::Int64(value),
                ]),
                start_ts,
                start_ts + 1,
            );
        }
        let (range_start, range_end) = db9_test_snapshot_range(&engine);

        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("value", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.mut_limit().set_limit(2);

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 2);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 10);
        assert_eq!(db9_resp.get_rows()[1].get_values()[0].get_int64_value(), 20);
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 2);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 2);
    }

    #[test]
    fn test_db9_filter_and_projection_are_applied() {
        let db_id = 12;
        let table_id = 34;
        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(1),
                crate::coprocessor::db9::TestStoredValue::Text("alpha".to_owned()),
                crate::coprocessor::db9::TestStoredValue::Boolean(false),
            ]),
            100,
            101,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 2]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(2),
                crate::coprocessor::db9::TestStoredValue::Text("bravo".to_owned()),
                crate::coprocessor::db9::TestStoredValue::Boolean(true),
            ]),
            110,
            111,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("active", Db9TypeKind::Db9TypeKindBoolean));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        let mut selection = Db9Expr::default();
        selection.set_return_type(db9_type(Db9TypeKind::Db9TypeKindBoolean));
        let mut binary = Db9BinaryExpr::default();
        binary.set_left(db9_column_expr(
            2,
            "active",
            Db9TypeKind::Db9TypeKindBoolean,
        ));
        binary.set_op(Db9BinaryOp::Db9BinaryOpEq);
        binary.set_right(db9_bool_const_expr(true));
        selection.set_binary(binary);
        dag.set_selection(selection);
        dag.mut_projections().push(db9_named_expr(
            "id",
            db9_column_expr(0, "id", Db9TypeKind::Db9TypeKindInt64),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name",
            db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText),
        ));

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 2);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 1);

        let row = &db9_resp.get_rows()[0];
        assert_eq!(row.get_values().len(), 2);
        assert_eq!(row.get_values()[0].get_int64_value(), 2);
        assert_eq!(row.get_values()[1].get_text_value(), "bravo");
    }

    #[test]
    fn test_db9_function_filter_and_projection_are_applied() {
        let db_id = 18;
        let table_id = 52;
        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(1),
                crate::coprocessor::db9::TestStoredValue::Text("Alpha".to_owned()),
                crate::coprocessor::db9::TestStoredValue::Int64(-3),
                crate::coprocessor::db9::TestStoredValue::Null,
            ]),
            180,
            181,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 2]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(2),
                crate::coprocessor::db9::TestStoredValue::Text("Bravo".to_owned()),
                crate::coprocessor::db9::TestStoredValue::Int64(-7),
                crate::coprocessor::db9::TestStoredValue::Null,
            ]),
            190,
            191,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("delta", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("note", Db9TypeKind::Db9TypeKindText));

        let mut selection = Db9Expr::default();
        selection.set_return_type(db9_type(Db9TypeKind::Db9TypeKindBoolean));
        let mut binary = Db9BinaryExpr::default();
        binary.set_left(db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText));
        binary.set_op(Db9BinaryOp::Db9BinaryOpEq);
        binary.set_right(db9_text_const_expr("Bravo"));
        selection.set_binary(binary);
        dag.set_selection(selection);

        dag.mut_projections().push(db9_named_expr(
            "name_len",
            db9_func_expr(
                "length",
                Db9TypeKind::Db9TypeKindInt32,
                vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "abs_delta",
            db9_func_expr(
                "abs",
                Db9TypeKind::Db9TypeKindInt64,
                vec![db9_column_expr(2, "delta", Db9TypeKind::Db9TypeKindInt64)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "note_or_default",
            db9_func_expr(
                "coalesce",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_column_expr(3, "note", Db9TypeKind::Db9TypeKindText),
                    db9_text_const_expr("fallback"),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "same_name_becomes_null",
            db9_func_expr(
                "nullif",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText),
                    db9_text_const_expr("Bravo"),
                ],
            ),
        ));

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 2);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 1);

        let row = &db9_resp.get_rows()[0];
        assert_eq!(row.get_values().len(), 4);
        assert_eq!(row.get_values()[0].get_int32_value(), 5);
        assert_eq!(row.get_values()[1].get_int64_value(), 7);
        assert_eq!(row.get_values()[2].get_text_value(), "fallback");
        assert!(row.get_values()[3].has_null_value());
    }

    #[test]
    fn test_db9_index_scan_fetches_unique_entry_pk_from_value() {
        let db_id = 15;
        let table_id = 44;
        let index_id = 9;

        let mut engine = TestKvEngine::new().unwrap();
        let pk_bytes = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(7),
        ]);
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &pk_bytes),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(7),
                crate::coprocessor::db9::TestStoredValue::Text("alpha".to_owned()),
            ]),
            120,
            121,
        );

        let index_key = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Text(
                "alpha".to_owned(),
            )],
            None,
        );
        put_db9_committed_row(&mut engine, index_key.clone(), pk_bytes, 130, 131);

        let copr = build_db9_test_endpoint(engine.clone());
        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_table().mut_pk_indices().push(0);
        dag.mut_table()
            .mut_indexes()
            .push(db9_index(index_id, "name_idx", &["name"], true));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindIndex);
        dag.mut_scan().set_index_id(index_id);
        dag.mut_scan().set_index_name("name_idx".to_owned());
        dag.mut_scan().set_require_row_fetch(false);

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(
                dag,
                db9_test_scope_raw_key(&engine, index_key.clone()),
                db9_test_scope_raw_key(
                    &engine,
                    crate::coprocessor::db9::test_prefix_end(&index_key),
                ),
            ),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 1);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 1);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 1);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 7);
        assert_eq!(
            db9_resp.get_rows()[0].get_values()[1].get_text_value(),
            "alpha"
        );
    }

    #[test]
    fn test_db9_row_fetch_ignores_dag_region_accessor() {
        let db_id = 15;
        let table_id = 44;
        let index_id = 9;

        let mut engine = TestKvEngine::new().unwrap();
        let (dag, index_key) = make_db9_row_fetch_request(&mut engine, db_id, table_id, index_id);

        let (start_key, end_key) = db9_test_snapshot_range(&engine);
        let region_info_accessor =
            RegionInfoAccessor::new_with_regions_for_test(vec![RegionInfo::new(
                metapb::Region {
                    id: DB9_TEST_REGION_ID,
                    start_key,
                    end_key,
                    peers: vec![metapb::Peer {
                        id: DB9_TEST_PEER_ID,
                        store_id: DB9_TEST_STORE_ID,
                        ..Default::default()
                    }]
                    .into(),
                    ..Default::default()
                },
                StateRole::Leader,
                0,
            )]);
        let copr = build_db9_test_endpoint_with_config(
            engine.clone(),
            Config::default(),
            ConcurrencyManager::new(1.into()),
            Some(region_info_accessor),
        );

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(
                dag,
                db9_test_scope_raw_key(&engine, index_key.clone()),
                db9_test_scope_raw_key(
                    &engine,
                    crate::coprocessor::db9::test_prefix_end(&index_key),
                ),
            ),
            None,
        ));
        assert_eq!(
            resp.get_other_error(),
            "DB9 index scan row fetch requires extra region storage accessor"
        );
    }

    #[test]
    fn test_db9_row_fetch_fails_without_extra_region_accessor() {
        let db_id = 15;
        let table_id = 44;
        let index_id = 9;

        let mut engine = TestKvEngine::new().unwrap();
        let (dag, index_key) = make_db9_row_fetch_request(&mut engine, db_id, table_id, index_id);
        let copr = build_db9_test_endpoint_with_config(
            engine.clone(),
            Config::default(),
            ConcurrencyManager::new(1.into()),
            None,
        );

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(
                dag,
                db9_test_scope_raw_key(&engine, index_key.clone()),
                db9_test_scope_raw_key(
                    &engine,
                    crate::coprocessor::db9::test_prefix_end(&index_key),
                ),
            ),
            None,
        ));
        assert!(
            resp.get_other_error()
                .contains("DB9 index scan row fetch requires extra region storage accessor"),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
    }

    #[test]
    fn test_db9_index_only_scan_projects_index_key_and_pk_without_row_fetch() {
        let db_id = 18;
        let table_id = 47;
        let index_id = 12;

        let mut engine = TestKvEngine::new().unwrap();
        let pk_bytes = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(7),
        ]);
        let index_key = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Text(
                "alpha".to_owned(),
            )],
            Some(&pk_bytes),
        );
        put_db9_committed_row(&mut engine, index_key.clone(), vec![0x01], 130, 131);

        let copr = build_db9_test_endpoint(engine.clone());
        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("payload", Db9TypeKind::Db9TypeKindText));
        dag.mut_table().mut_pk_indices().push(0);
        dag.mut_table()
            .mut_indexes()
            .push(db9_index(index_id, "name_idx", &["name"], false));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindIndex);
        dag.mut_scan().set_index_id(index_id);
        dag.mut_scan().set_index_name("name_idx".to_owned());
        dag.mut_scan().set_require_row_fetch(false);
        dag.mut_projections().push(db9_named_expr(
            "id",
            db9_column_expr(0, "id", Db9TypeKind::Db9TypeKindInt64),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name",
            db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText),
        ));

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(
                dag,
                db9_test_scope_raw_key(&engine, index_key.clone()),
                db9_test_scope_raw_key(
                    &engine,
                    crate::coprocessor::db9::test_prefix_end(&index_key),
                ),
            ),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 1);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 1);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 1);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 7);
        assert_eq!(
            db9_resp.get_rows()[0].get_values()[1].get_text_value(),
            "alpha"
        );
    }

    #[test]
    fn test_db9_index_only_scan_rejects_uncovered_projection() {
        let db_id = 18;
        let table_id = 48;
        let index_id = 13;

        let mut engine = TestKvEngine::new().unwrap();
        let pk_bytes = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(7),
        ]);
        let index_key = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Text(
                "alpha".to_owned(),
            )],
            Some(&pk_bytes),
        );
        put_db9_committed_row(&mut engine, index_key.clone(), vec![0x01], 130, 131);

        let copr = build_db9_test_endpoint(engine.clone());
        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("payload", Db9TypeKind::Db9TypeKindText));
        dag.mut_table().mut_pk_indices().push(0);
        dag.mut_table()
            .mut_indexes()
            .push(db9_index(index_id, "name_idx", &["name"], false));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindIndex);
        dag.mut_scan().set_index_id(index_id);
        dag.mut_scan().set_index_name("name_idx".to_owned());
        dag.mut_scan().set_require_row_fetch(false);
        dag.mut_projections().push(db9_named_expr(
            "payload",
            db9_column_expr(2, "payload", Db9TypeKind::Db9TypeKindText),
        ));

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(
                dag,
                db9_test_scope_raw_key(&engine, index_key.clone()),
                db9_test_scope_raw_key(
                    &engine,
                    crate::coprocessor::db9::test_prefix_end(&index_key),
                ),
            ),
            None,
        ));
        assert!(
            resp.get_other_error()
                .contains("DB9 index-only scan references columns not covered"),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
        assert!(resp.get_other_error().contains("payload"));
    }

    #[test]
    fn test_db9_in_list_scan_fetches_key_suffix_pk_entries() {
        let db_id = 16;
        let table_id = 45;
        let index_id = 10;

        let mut engine = TestKvEngine::new().unwrap();
        let alpha_pk = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(1),
        ]);
        let bravo_pk = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(2),
        ]);

        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &alpha_pk),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(1),
                crate::coprocessor::db9::TestStoredValue::Text("alpha".to_owned()),
            ]),
            140,
            141,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &bravo_pk),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(2),
                crate::coprocessor::db9::TestStoredValue::Text("bravo".to_owned()),
            ]),
            150,
            151,
        );

        let alpha_prefix = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Text(
                "alpha".to_owned(),
            )],
            None,
        );
        let bravo_prefix = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Text(
                "bravo".to_owned(),
            )],
            None,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_index_key(
                db_id,
                table_id,
                index_id,
                vec![crate::coprocessor::db9::TestStoredValue::Text(
                    "alpha".to_owned(),
                )],
                Some(&alpha_pk),
            ),
            vec![0x01],
            160,
            161,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_index_key(
                db_id,
                table_id,
                index_id,
                vec![crate::coprocessor::db9::TestStoredValue::Text(
                    "bravo".to_owned(),
                )],
                Some(&bravo_pk),
            ),
            vec![0x01],
            170,
            171,
        );

        let copr = build_db9_test_endpoint(engine.clone());
        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_table().mut_pk_indices().push(0);
        dag.mut_table()
            .mut_indexes()
            .push(db9_index(index_id, "name_idx", &["name"], false));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindInList);
        dag.mut_scan().set_index_id(index_id);
        dag.mut_scan().set_index_name("name_idx".to_owned());
        dag.mut_scan().set_require_row_fetch(false);
        dag.mut_projections().push(db9_named_expr(
            "id",
            db9_column_expr(0, "id", Db9TypeKind::Db9TypeKindInt64),
        ));

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request_with_ranges(
                dag,
                vec![
                    (
                        db9_test_scope_raw_key(&engine, alpha_prefix.clone()),
                        db9_test_scope_raw_key(
                            &engine,
                            crate::coprocessor::db9::test_prefix_end(&alpha_prefix),
                        ),
                    ),
                    (
                        db9_test_scope_raw_key(&engine, bravo_prefix.clone()),
                        db9_test_scope_raw_key(
                            &engine,
                            crate::coprocessor::db9::test_prefix_end(&bravo_prefix),
                        ),
                    ),
                ],
            ),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 2);
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 2);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 2);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 1);
        assert_eq!(db9_resp.get_rows()[1].get_values()[0].get_int64_value(), 2);
    }

    #[test]
    fn test_db9_desc_index_scan_preserves_global_order_across_ranges() {
        let db_id = 19;
        let table_id = 49;
        let index_id = 14;

        let mut engine = TestKvEngine::new().unwrap();
        let first_pk = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(1),
        ]);
        let second_pk = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(2),
        ]);
        let first_prefix = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Int64(100)],
            None,
        );
        let second_prefix = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Int64(200)],
            None,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_index_key(
                db_id,
                table_id,
                index_id,
                vec![crate::coprocessor::db9::TestStoredValue::Int64(100)],
                Some(&first_pk),
            ),
            vec![0x01],
            180,
            181,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_index_key(
                db_id,
                table_id,
                index_id,
                vec![crate::coprocessor::db9::TestStoredValue::Int64(200)],
                Some(&second_pk),
            ),
            vec![0x01],
            190,
            191,
        );

        let copr = build_db9_test_endpoint(engine.clone());
        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("created_at", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table().mut_pk_indices().push(0);
        dag.mut_table().mut_indexes().push(db9_index(
            index_id,
            "created_at_idx",
            &["created_at"],
            false,
        ));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindIndexRange);
        dag.mut_scan().set_index_id(index_id);
        dag.mut_scan().set_index_name("created_at_idx".to_owned());
        dag.mut_scan().set_require_row_fetch(false);
        dag.mut_scan().set_desc(true);
        dag.mut_projections().push(db9_named_expr(
            "id",
            db9_column_expr(0, "id", Db9TypeKind::Db9TypeKindInt64),
        ));
        dag.mut_projections().push(db9_named_expr(
            "created_at",
            db9_column_expr(1, "created_at", Db9TypeKind::Db9TypeKindInt64),
        ));

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request_with_ranges(
                dag,
                vec![
                    (
                        db9_test_scope_raw_key(&engine, first_prefix.clone()),
                        db9_test_scope_raw_key(
                            &engine,
                            crate::coprocessor::db9::test_prefix_end(&first_prefix),
                        ),
                    ),
                    (
                        db9_test_scope_raw_key(&engine, second_prefix.clone()),
                        db9_test_scope_raw_key(
                            &engine,
                            crate::coprocessor::db9::test_prefix_end(&second_prefix),
                        ),
                    ),
                ],
            ),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 2);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 2);
        assert_eq!(
            db9_resp.get_rows()[0].get_values()[1].get_int64_value(),
            200
        );
        assert_eq!(db9_resp.get_rows()[1].get_values()[0].get_int64_value(), 1);
        assert_eq!(
            db9_resp.get_rows()[1].get_values()[1].get_int64_value(),
            100
        );
    }

    #[test]
    fn test_db9_index_scan_ignores_out_of_scope_keys_in_wide_snapshot_range() {
        let db_id = 17;
        let table_id = 46;
        let index_id = 11;
        let other_index_id = 12;

        let mut engine = TestKvEngine::new().unwrap();
        let target_pk = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(7),
        ]);
        let other_pk = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(9),
        ]);
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &target_pk),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(7),
                crate::coprocessor::db9::TestStoredValue::Text("alpha".to_owned()),
            ]),
            120,
            121,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &other_pk),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(9),
                crate::coprocessor::db9::TestStoredValue::Text("bravo".to_owned()),
            ]),
            130,
            131,
        );

        let index_key = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Text(
                "alpha".to_owned(),
            )],
            None,
        );
        put_db9_committed_row(&mut engine, index_key, target_pk, 140, 141);
        let other_index_key = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            other_index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Text(
                "bravo".to_owned(),
            )],
            None,
        );
        put_db9_committed_row(&mut engine, other_index_key, other_pk, 150, 151);

        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());
        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_table().mut_pk_indices().push(0);
        dag.mut_table()
            .mut_indexes()
            .push(db9_index(index_id, "name_idx", &["name"], true));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindIndex);
        dag.mut_scan().set_index_id(index_id);
        dag.mut_scan().set_index_name("name_idx".to_owned());
        dag.mut_scan().set_require_row_fetch(false);

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected DB9 other_error: {}",
            resp.get_other_error()
        );

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 7);
        assert_eq!(
            db9_resp.get_rows()[0].get_values()[1].get_text_value(),
            "alpha"
        );
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 1);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 1);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 1);
    }

    #[test]
    fn test_db9_local_request_does_not_bypass_all_locks() {
        let db_id = 18;
        let table_id = 47;
        let raw_key = crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]);

        let engine = TestKvEngine::new().unwrap();
        let key = db9_test_scope_raw_key(&engine, raw_key.clone());
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("value", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        let mut req = make_db9_unary_request(
            dag,
            key.clone(),
            db9_test_scope_raw_key(&engine, crate::coprocessor::db9::test_prefix_end(&raw_key)),
        );
        req.mut_context().set_isolation_level(IsolationLevel::Si);
        req.mut_context().mut_resolved_locks().push(42);

        let parsed = copr
<<<<<<< HEAD
            .parse_request_and_check_memory_locks(req, None, false, DagPaging::Enabled, u64::MAX)
=======
            .parse_request_and_check_memory_locks(req, None, CopRequestMode::Unary, u64::MAX, None)
>>>>>>> 424ac4e5c5 (coprocessor: fall back to the coprocessor worker for ANALYZE and CHECKSUM (#7357))
            .unwrap();
        assert_eq!(
            parsed.req_ctx.bypass_locks,
            txn_types::TsSet::from_u64s(vec![42])
        );
        assert_ne!(parsed.req_ctx.bypass_locks, txn_types::TsSet::All);
    }

    #[test]
    fn test_db9_index_scan_rejects_non_plain_local_si_context() {
        let db_id = 19;
        let table_id = 48;
        let index_id = 3;

        let mut engine = TestKvEngine::new().unwrap();
        let pk_bytes = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(7),
        ]);
        let index_key = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Text(
                "alpha".to_owned(),
            )],
            None,
        );
        put_db9_committed_row(&mut engine, index_key.clone(), pk_bytes, 130, 131);

        let copr = build_db9_test_endpoint(engine.clone());
        let range_start = db9_test_scope_raw_key(&engine, index_key.clone());
        let range_end = db9_test_scope_raw_key(
            &engine,
            crate::coprocessor::db9::test_prefix_end(&index_key),
        );

        let build_req = || {
            let mut dag = Db9DagRequest::default();
            dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
            dag.set_db_id(db_id);
            dag.mut_table().set_table_id(table_id);
            dag.mut_table()
                .mut_columns()
                .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
            dag.mut_table()
                .mut_columns()
                .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
            dag.mut_table()
                .mut_indexes()
                .push(db9_index(index_id, "name_idx", &["name"], false));
            dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindIndex);
            dag.mut_scan().set_index_id(index_id);
            dag.mut_scan().set_require_row_fetch(true);
            make_db9_unary_request(dag, range_start.clone(), range_end.clone())
        };

        let mut stale_req = build_req();
        stale_req.mut_context().set_stale_read(true);
        let stale_resp = block_on(copr.parse_and_handle_unary_request(stale_req, None));
        assert!(
            stale_resp
                .get_other_error()
                .contains("DB9 index scan row fetch only supports plain local SI requests"),
            "unexpected stale_read error: {}",
            stale_resp.get_other_error()
        );

        let mut replica_req = build_req();
        replica_req.mut_context().set_replica_read(true);
        let replica_resp = block_on(copr.parse_and_handle_unary_request(replica_req, None));
        assert!(
            replica_resp
                .get_other_error()
                .contains("DB9 index scan row fetch only supports plain local SI requests"),
            "unexpected replica_read error: {}",
            replica_resp.get_other_error()
        );

        let mut rc_req = build_req();
        rc_req.mut_context().set_isolation_level(IsolationLevel::Rc);
        let rc_resp = block_on(copr.parse_and_handle_unary_request(rc_req, None));
        assert!(
            rc_resp
                .get_other_error()
                .contains("DB9 index scan row fetch only supports plain local SI requests"),
            "unexpected non-SI error: {}",
            rc_resp.get_other_error()
        );
    }

    #[test]
    fn test_db9_invalid_req_body() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_DB9_DAG);
        req.set_data(vec![1, 2, 3]);

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(!resp.get_other_error().is_empty());
    }

    #[test]
    fn test_db9_rejects_missing_codec_version() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let mut dag = Db9DagRequest::default();
        dag.set_db_id(1);
        dag.mut_table().set_table_id(1);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("value", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_DB9_DAG);
        req.set_start_ts(u64::MAX);
        let mut range = coppb::KeyRange::default();
        range.set_start(b"a".to_vec());
        range.set_end(b"z".to_vec());
        req.mut_ranges().push(range);
        req.set_data(dag.write_to_bytes().unwrap());

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(
            resp.get_other_error()
                .contains("unsupported DB9 codec_version 0, expected 3"),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
    }

    #[test]
    fn test_db9_streaming_request_returns_rows() {
        let db_id = 31;
        let table_id = 41;
        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(1),
                crate::coprocessor::db9::TestStoredValue::Text("alpha".to_owned()),
            ]),
            10,
            20,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 2]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(2),
                crate::coprocessor::db9::TestStoredValue::Text("bravo".to_owned()),
            ]),
            30,
            40,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine);

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        let req = make_db9_unary_request(dag, range_start, range_end);

        let responses =
            block_on_stream(copr.parse_and_handle_stream_request(req, None)).collect::<Vec<_>>();
        assert_eq!(responses.len(), 1);
        assert!(
            responses[0].get_other_error().is_empty(),
            "unexpected other_error: {}",
            responses[0].get_other_error()
        );
        let mut db9_resp = Db9SelectResponse::default();
        db9_resp
            .merge_from_bytes(responses[0].get_data())
            .expect("decode streamed DB9 response");
        assert_eq!(db9_resp.get_rows().len(), 2);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 1);
        assert_eq!(db9_resp.get_rows()[1].get_values()[0].get_int64_value(), 2);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 2);
    }

    #[test]
    fn test_db9_streaming_api_v2_scoped_table_range_returns_rows() {
        let db_id = 31;
        let table_id = 41;
        let mut engine = TestKvEngine::new().unwrap();
        for (pk, id, name) in [(1_u8, 1_i64, "alpha"), (2_u8, 2_i64, "bravo")] {
            let scoped_row_key = db9_test_scope_raw_key(
                &engine,
                crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, pk]),
            );
            put_db9_committed_row(
                &mut engine,
                scoped_row_key,
                crate::coprocessor::db9::test_encode_row(vec![
                    crate::coprocessor::db9::TestStoredValue::Int64(id),
                    crate::coprocessor::db9::TestStoredValue::Text(name.to_owned()),
                ]),
                (10 + id) as u64,
                (20 + id) as u64,
            );
        }
        let (range_start, range_end) = db9_test_scoped_table_data_range(&engine, db_id, table_id);
        let snap = engine.engine.get_shard(1).unwrap().new_snap_access();
        let keyspace_id = snap.get_keyspace_id();
        let copr = build_db9_test_endpoint(engine);

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        let mut req = make_db9_unary_request(dag, range_start, range_end);
        req.mut_context().set_api_version(ApiVersion::V2);
        req.mut_context().set_keyspace_id(keyspace_id);

        let responses =
            block_on_stream(copr.parse_and_handle_stream_request(req, None)).collect::<Vec<_>>();
        assert_eq!(responses.len(), 1);
        assert!(
            responses[0].get_other_error().is_empty(),
            "unexpected other_error: {}",
            responses[0].get_other_error()
        );
        assert!(!responses[0].has_region_error());
        let mut db9_resp = Db9SelectResponse::default();
        db9_resp
            .merge_from_bytes(responses[0].get_data())
            .expect("decode streamed DB9 response");
        assert_eq!(db9_resp.get_rows().len(), 2);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 1);
        assert_eq!(db9_resp.get_rows()[1].get_values()[0].get_int64_value(), 2);
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 2);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 2);
    }

    #[test]
    fn test_db9_request_uses_remote_cop_when_configured() {
        let db_id = 21;
        let table_id = 51;
        let pk_bytes = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(7),
        ]);

        let mut engine = TestKvEngine::new().unwrap();
        let row_key =
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &pk_bytes);
        put_db9_committed_row(
            &mut engine,
            row_key,
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(7),
            ]),
            120,
            121,
        );

        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let mut copr = build_db9_test_endpoint(engine.clone());
        copr.set_remote_url(Arc::new(VersionTrack::new(KvEngineConfig {
            remote_worker_addr: String::new(),
            remote_coprocessor_addr: "%%%invalid-db9-remote-uri%%%".to_owned(),
            remote_coprocessor_min_blocks_size: 0,
            remote_coprocessor_min_process_duration: tikv_util::config::ReadableDuration::millis(1),
            remote_coprocessor_load_aware: false,
            ..KvEngineConfig::default()
        })));

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error().contains("invalid"),
            "unexpected DB9 remote error: {}",
            resp.get_other_error()
        );
    }

    #[test]
    fn test_db9_remote_worker_rejects_index_scan_requests() {
        let db_id = 22;
        let table_id = 52;
        let index_id = 9;

        let mut engine = TestKvEngine::new().unwrap();
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let snap = block_on(crate::storage::Engine::async_snapshot(
            &mut engine,
            Default::default(),
        ))
        .unwrap();

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_table()
            .mut_indexes()
            .push(db9_index(index_id, "name_idx", &["name"], false));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindIndex);
        dag.mut_scan().set_index_id(index_id);
        dag.mut_scan().set_require_row_fetch(false);

        let err = run_remote_cop_request(make_db9_unary_request(dag, range_start, range_end), snap)
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("remote DB9 cop does not support index scan requests"),
            "unexpected remote DB9 index-scan error: {}",
            err,
        );
    }

    #[test]
    fn test_db9_remote_worker_rejects_limit_requests() {
        let db_id = 23;
        let table_id = 53;

        let mut engine = TestKvEngine::new().unwrap();
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let snap = block_on(crate::storage::Engine::async_snapshot(
            &mut engine,
            Default::default(),
        ))
        .unwrap();

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.mut_limit().set_limit(1);

        let err = run_remote_cop_request(make_db9_unary_request(dag, range_start, range_end), snap)
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("remote DB9 cop does not support pushed LIMIT requests"),
            "unexpected remote DB9 limit error: {}",
            err,
        );
    }

    #[test]
    fn test_db9_request_stays_local_when_remote_load_aware_detects_idle_cpu() {
        let db_id = 22;
        let table_id = 52;
        let pk_bytes = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(8),
        ]);

        let mut engine = TestKvEngine::new().unwrap();
        let row_key =
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &pk_bytes);
        put_db9_committed_row(
            &mut engine,
            row_key,
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(8),
            ]),
            220,
            221,
        );

        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let mut copr = build_db9_test_endpoint(engine.clone());
        let mut resource_control_config = resource_control::Config::default();
        resource_control_config.enabled = true;
        let mut controller = ResourceController::new(resource_control_config.clone());
        controller.set_read_limiter(ReadLimiter::new(resource_control_config));
        let kvengine_config = Arc::new(VersionTrack::new(KvEngineConfig {
            remote_worker_addr: String::new(),
            remote_coprocessor_addr: "%%%invalid-db9-remote-uri%%%".to_owned(),
            remote_coprocessor_min_blocks_size: 0,
            remote_coprocessor_min_process_duration: tikv_util::config::ReadableDuration::millis(1),
            remote_coprocessor_load_aware: true,
            remote_coprocessor_load_aware_idle_threshold: 0.3,
            remote_coprocessor_load_aware_busy_threshold: 0.5,
            ..KvEngineConfig::default()
        }));
        let total_cpu_monitor = controller.total_cpu_monitor();
        copr.configure_remote_coprocessor(kvengine_config, controller);
        total_cpu_monitor.set_ratio(0.20);

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected DB9 local error: {}",
            resp.get_other_error()
        );
        assert!(
            !resp.get_data().is_empty(),
            "expected DB9 request to execute locally"
        );
    }

    #[test]
    fn test_db9_success_metrics_are_recorded() {
        let db_id = 31;
        let table_id = 41;

        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(11),
            ]),
            10,
            11,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 2]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(22),
            ]),
            20,
            21,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("value", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
    }

    #[test]
    fn test_db9_request_cache_is_ignored_even_with_matching_version() {
        let db_id = 32;
        let table_id = 42;

        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(11),
            ]),
            10,
            11,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("value", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        let mut req = make_db9_unary_request(dag, range_start, range_end);
        req.set_is_cache_enabled(true);
        req.set_cache_if_match_version(42);

        let parsed = copr
            .parse_request_and_check_memory_locks(
                req.clone(),
                None,
                false,
                DagPaging::Enabled,
                u64::MAX,
                None,
            )
            .unwrap();
        assert!(
            parsed.req_ctx.cache_match_version.is_none(),
            "DB9 request should ignore generic request-cache metadata"
        );

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
        assert!(
            !resp.get_is_cache_hit(),
            "DB9 request must not hit generic cache path"
        );

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 11);
    }

    #[test]
    fn test_db9_ru_v2_metrics_are_recorded() {
        let db_id = 33;
        let table_id = 43;

        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(11),
            ]),
            10,
            11,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("value", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        dag.set_selection(db9_bool_const_expr(true));

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );

        let ru_v2 = resp.get_exec_details_v2().get_ru_v2();
        assert_eq!(
            ru_v2
                .get_executor_inputs()
                .get_tikv_coprocessor_executor_work_total_batch_table_scan(),
            1
        );
        assert_eq!(
            ru_v2
                .get_executor_inputs()
                .get_tikv_coprocessor_executor_work_total_batch_selection(),
            1
        );
        assert_eq!(ru_v2.get_coprocessor_executor_iterations(), 2);
    }

    #[test]
    fn test_db9_index_only_scan_ru_v2_metrics_include_selection() {
        let db_id = 34;
        let table_id = 44;
        let index_id = 8;

        let mut engine = TestKvEngine::new().unwrap();
        let pk_bytes = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(9),
        ]);
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &pk_bytes),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(9),
                crate::coprocessor::db9::TestStoredValue::Text("alpha".to_owned()),
            ]),
            10,
            11,
        );
        let index_key = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Text(
                "alpha".to_owned(),
            )],
            None,
        );
        put_db9_committed_row(&mut engine, index_key.clone(), pk_bytes, 130, 131);

        let copr = build_db9_test_endpoint(engine.clone());
        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_table().mut_pk_indices().push(0);
        dag.mut_table()
            .mut_indexes()
            .push(db9_index(index_id, "name_idx", &["name"], false));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindIndex);
        dag.mut_scan().set_index_id(index_id);
        dag.mut_scan().set_require_row_fetch(false);
        dag.set_selection(db9_bool_const_expr(true));

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(
                dag,
                db9_test_scope_raw_key(&engine, index_key.clone()),
                db9_test_scope_raw_key(
                    &engine,
                    crate::coprocessor::db9::test_prefix_end(&index_key),
                ),
            ),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected other_error: {}",
            resp.get_other_error()
        );

        let ru_v2 = resp.get_exec_details_v2().get_ru_v2();
        assert_eq!(
            ru_v2
                .get_executor_inputs()
                .get_tikv_coprocessor_executor_work_total_batch_index_scan(),
            0
        );
        assert_eq!(
            ru_v2
                .get_executor_inputs()
                .get_tikv_coprocessor_executor_work_total_batch_table_scan(),
            1
        );
        assert_eq!(
            ru_v2
                .get_executor_inputs()
                .get_tikv_coprocessor_executor_work_total_batch_selection(),
            1
        );
        assert_eq!(ru_v2.get_coprocessor_executor_iterations(), 2);
    }

    #[test]
    fn test_db9_index_scan_missing_row_fails_closed() {
        let db_id = 35;
        let table_id = 45;
        let index_id = 9;

        let mut engine = TestKvEngine::new().unwrap();
        let pk_bytes = crate::coprocessor::db9::test_encode_pk_bytes(vec![
            crate::coprocessor::db9::TestStoredValue::Int64(11),
        ]);
        let index_key = crate::coprocessor::db9::test_encode_index_key(
            db_id,
            table_id,
            index_id,
            vec![crate::coprocessor::db9::TestStoredValue::Text(
                "alpha".to_owned(),
            )],
            None,
        );
        put_db9_committed_row(&mut engine, index_key.clone(), pk_bytes, 130, 131);

        let copr = build_db9_test_endpoint(engine.clone());
        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_table()
            .mut_indexes()
            .push(db9_index(index_id, "name_idx", &["name"], false));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindIndex);
        dag.mut_scan().set_index_id(index_id);
        dag.mut_scan().set_require_row_fetch(true);

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(
                dag,
                db9_test_scope_raw_key(&engine, index_key.clone()),
                db9_test_scope_raw_key(
                    &engine,
                    crate::coprocessor::db9::test_prefix_end(&index_key),
                ),
            ),
            None,
        ));
        assert!(
            resp.get_other_error()
                .contains("DB9 index scan row fetch requires extra region storage accessor"),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
    }

    #[test]
    fn test_db9_projection_eval_errors_are_recorded() {
        let db_id = 32;
        let table_id = 42;

        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Text("alpha".to_owned()),
            ]),
            10,
            11,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("name", Db9TypeKind::Db9TypeKindText));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.mut_projections().push(db9_named_expr(
            "unsupported",
            db9_func_expr(
                "substr",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_column_expr(0, "name", Db9TypeKind::Db9TypeKindText),
                    db9_int32_const_expr(1),
                    db9_int32_const_expr(-1),
                ],
            ),
        ));

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error()
                .contains("negative substring length not allowed"),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
    }

    #[test]
    fn test_db9_unary_response_respects_max_resp_size() {
        let db_id = 33;
        let table_id = 43;

        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Text("x".repeat(256)),
            ]),
            10,
            11,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let mut config = Config::default();
        config.cop_max_resp_size = tikv_util::config::ReadableSize(64);
        let copr = build_db9_test_endpoint_with_config(
            engine.clone(),
            config,
            ConcurrencyManager::new(1.into()),
            None,
        );

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("payload", Db9TypeKind::Db9TypeKindText));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error()
                .contains("exceeds coprocessor max_resp_size"),
            "unexpected DB9 other_error: {}",
            resp.get_other_error()
        );
    }

    #[test]
    fn test_db9_streaming_splits_chunks_under_max_resp_size() {
        let db_id = 35;
        let table_id = 45;
        let payloads = (1..=3)
            .map(|id| format!("payload-{id:02}-{}", "x".repeat(48)))
            .collect::<Vec<_>>();

        let wire_row = |id: i64, payload: &str| {
            let mut row = Db9Row::default();
            let mut id_value = Db9Value::default();
            id_value.set_int64_value(id);
            row.mut_values().push(id_value);
            let mut payload_value = Db9Value::default();
            payload_value.set_text_value(payload.to_owned());
            row.mut_values().push(payload_value);
            row
        };
        let response_len = |rows: Vec<Db9Row>, returned_rows: u64| {
            let mut response = Db9SelectResponse::default();
            for row in rows {
                response.mut_rows().push(row);
            }
            response.mut_stats().set_scanned_keys(3);
            response.mut_stats().set_scanned_rows(3);
            response.mut_stats().set_decoded_rows(3);
            response.mut_stats().set_returned_rows(returned_rows);
            response.write_to_bytes().unwrap().len()
        };
        let one_row_frame_size = response_len(vec![wire_row(1, &payloads[0])], 1);
        let two_row_frame_size = response_len(
            vec![wire_row(1, &payloads[0]), wire_row(2, &payloads[1])],
            2,
        );
        let max_resp_size = one_row_frame_size + 1;
        assert!(
            max_resp_size < two_row_frame_size,
            "test setup should allow one DB9 row per stream frame"
        );

        let mut engine = TestKvEngine::new().unwrap();
        for id in 1_i64..=3 {
            put_db9_committed_row(
                &mut engine,
                crate::coprocessor::db9::test_encode_table_data_key(
                    db_id,
                    table_id,
                    &[0, id as u8],
                ),
                crate::coprocessor::db9::test_encode_row(vec![
                    crate::coprocessor::db9::TestStoredValue::Int64(id),
                    crate::coprocessor::db9::TestStoredValue::Text(
                        payloads[(id - 1) as usize].clone(),
                    ),
                ]),
                (10 + id) as u64,
                (20 + id) as u64,
            );
        }
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let mut config = Config::default();
        config.cop_max_resp_size = tikv_util::config::ReadableSize(max_resp_size as u64);
        let copr = build_db9_test_endpoint_with_config(
            engine,
            config,
            ConcurrencyManager::new(1.into()),
            None,
        );

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("payload", Db9TypeKind::Db9TypeKindText));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        let responses = block_on_stream(copr.parse_and_handle_stream_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ))
        .collect::<Vec<_>>();

        assert!(
            responses.len() > 1,
            "expected multiple DB9 stream chunks, got {}",
            responses.len()
        );
        let mut ids = Vec::new();
        for response in responses {
            assert!(
                response.get_other_error().is_empty(),
                "unexpected DB9 other_error: {}",
                response.get_other_error()
            );
            assert!(
                response.get_data().len() <= max_resp_size,
                "stream frame exceeded configured max_resp_size: {}",
                response.get_data().len()
            );
            let mut db9_resp = Db9SelectResponse::default();
            db9_resp
                .merge_from_bytes(response.get_data())
                .expect("decode streamed DB9 response chunk");
            ids.extend(
                db9_resp
                    .get_rows()
                    .iter()
                    .map(|row| row.get_values()[0].get_int64_value()),
            );
        }
        assert_eq!(ids, vec![1, 2, 3]);
    }

    #[test]
    fn test_db9_streaming_reports_error_after_emitted_chunk() {
        let db_id = 36;
        let table_id = 46;

        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(1),
                crate::coprocessor::db9::TestStoredValue::Text("ok".to_owned()),
            ]),
            10,
            20,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 2]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(2),
                crate::coprocessor::db9::TestStoredValue::Text("x".repeat(60)),
            ]),
            30,
            40,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let mut config = Config::default();
        config.cop_max_resp_size = tikv_util::config::ReadableSize(64);
        let copr = build_db9_test_endpoint_with_config(
            engine,
            config,
            ConcurrencyManager::new(1.into()),
            None,
        );

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("payload", Db9TypeKind::Db9TypeKindText));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);

        let responses = block_on_stream(copr.parse_and_handle_stream_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ))
        .collect::<Vec<_>>();

        assert_eq!(responses.len(), 2);
        assert!(
            responses[0].get_other_error().is_empty(),
            "unexpected first DB9 other_error: {}",
            responses[0].get_other_error()
        );
        let mut db9_resp = Db9SelectResponse::default();
        db9_resp
            .merge_from_bytes(responses[0].get_data())
            .expect("decode first streamed DB9 response chunk");
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 1);
        assert!(
            responses[1]
                .get_other_error()
                .contains("exceeds coprocessor max_resp_size"),
            "unexpected DB9 other_error: {}",
            responses[1].get_other_error()
        );
    }

    #[test]
    fn test_db9_wide_filtered_row_survives_small_max_resp_size() {
        let db_id = 34;
        let table_id = 44;
        let payload = "x".repeat(256);

        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(7),
                crate::coprocessor::db9::TestStoredValue::Text(payload.clone()),
            ]),
            10,
            11,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let mut config = Config::default();
        config.cop_max_resp_size = tikv_util::config::ReadableSize(64);
        let copr = build_db9_test_endpoint_with_config(
            engine.clone(),
            config,
            ConcurrencyManager::new(1.into()),
            None,
        );

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(crate::coprocessor::db9::DB9_CODEC_VERSION);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("payload", Db9TypeKind::Db9TypeKindText));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        let mut selection = Db9Expr::default();
        selection.set_return_type(db9_type(Db9TypeKind::Db9TypeKindBoolean));
        let mut binary = Db9BinaryExpr::default();
        binary.set_left(db9_func_expr(
            "reverse",
            Db9TypeKind::Db9TypeKindText,
            vec![db9_column_expr(1, "payload", Db9TypeKind::Db9TypeKindText)],
        ));
        binary.set_op(Db9BinaryOp::Db9BinaryOpEq);
        binary.set_right(db9_text_const_expr(&payload));
        selection.set_binary(binary);
        dag.set_selection(selection);
        dag.mut_projections().push(db9_named_expr(
            "id",
            db9_column_expr(0, "id", Db9TypeKind::Db9TypeKindInt64),
        ));

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error().is_empty(),
            "unexpected DB9 other_error: {}",
            resp.get_other_error()
        );

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp
            .merge_from_bytes(resp.get_data())
            .expect("decode DB9 response");
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_rows()[0].get_values().len(), 1);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 7);
    }

    #[test]
    fn test_remote_cop_request_type() {
        let mut req = coppb::Request::default();

        for (tp, expected) in [
            (REQ_TYPE_DAG, RemoteCopRequestType::Dag),
            (REQ_TYPE_DB9_DAG, RemoteCopRequestType::Db9),
            (REQ_TYPE_ANALYZE, RemoteCopRequestType::Analyze),
            (REQ_TYPE_CHECKSUM, RemoteCopRequestType::Checksum),
            (0, RemoteCopRequestType::Unknown),
        ] {
            req.set_tp(tp);
            assert_eq!(remote_cop_request_type(&req), expected);
        }
    }

    #[test]
    fn test_db9_scan_kind_uses_dedicated_req_tags() {
        assert_eq!(
            db9_req_tag_from_scan_kind(kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindTable),
            ReqTag::db9_select
        );
        assert_eq!(
            db9_req_tag_from_scan_kind(kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindIndex),
            ReqTag::db9_index
        );
        assert_eq!(
            db9_req_tag_from_scan_kind(
                kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindIndexRange
            ),
            ReqTag::db9_index
        );
        assert_eq!(
            db9_req_tag_from_scan_kind(
                kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindIndexBoundedRange
            ),
            ReqTag::db9_index
        );
        assert_eq!(
            db9_req_tag_from_scan_kind(kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindInList),
            ReqTag::db9_index
        );
    }

    #[test]
    fn test_full() {
        use std::sync::Mutex;

        use tikv_util::yatp_pool::{DefaultTicker, YatpPoolBuilder};

        use crate::storage::kv::{destroy_tls_engine, set_tls_engine};

        let engine = TestEngineBuilder::new().build().unwrap();

        let read_pool = ReadPool::from(
            CoprReadPoolConfig {
                normal_concurrency: 1,
                max_tasks_per_worker_normal: 2,
                ..CoprReadPoolConfig::default_for_test()
            }
            .to_yatp_pool_configs()
            .into_iter()
            .map(|config| {
                let engine = Arc::new(Mutex::new(engine.clone()));
                YatpPoolBuilder::new(DefaultTicker)
                    .config(config)
                    .name_prefix("coprocessor_endpoint_test_full")
                    .after_start(move || set_tls_engine(engine.lock().unwrap().clone()))
                    // Safety: we call `set_` and `destroy_` with the same engine type.
                    .before_stop(|| unsafe { destroy_tls_engine::<BTreeEngine>() })
                    .build_future_pool()
            })
            .collect::<Vec<_>>(),
        );

        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let (tx, rx) = mpsc::channel();

        // first 2 requests are processed as normal and laters are returned as errors
        for i in 0..5 {
            let mut response = coppb::Response::default();
            response.set_data(vec![1, 2, i]);

            let mut context = kvrpcpb::Context::default();
            context.set_priority(kvrpcpb::CommandPri::Normal);

            let handler_builder = Box::new(|_, _: &_| {
                Ok(UnaryFixture::new_with_duration(Ok(response), 1000).into_boxed())
            });
            let future =
                copr.handle_unary_request(ParseCopRequestResult::default_for_test(handler_builder));
            let tx = tx.clone();
            thread::spawn(move || {
                tx.send(block_on(future)).unwrap();
            });
            thread::sleep(Duration::from_millis(100));
        }

        // verify
        for _ in 2..5 {
            rx.recv().unwrap().unwrap_err();
        }
        for i in 0..2 {
            let resp = rx.recv().unwrap().unwrap();
            assert_eq!(resp.get_data(), [1, 2, i]);
            assert!(!resp.has_region_error());
        }
    }

    #[test]
    fn test_empty_index_ranges_yield_to_short_request() {
        use futures::task::noop_waker;
        use tidb_query_datatype::FieldTypeTp;

        struct RecordCompletion {
            inner: Box<dyn RequestHandler>,
            name: &'static str,
            completed: mpsc::Sender<&'static str>,
        }

        #[async_trait]
        impl RequestHandler for RecordCompletion {
            async fn handle_request(&mut self) -> Result<HandlerOutput> {
                let response = self.inner.handle_request().await;
                // Record on the worker, not on the threads waiting for responses.
                self.completed.send(self.name).unwrap();
                response
            }

            fn collect_scan_statistics(&mut self, dest: &mut Statistics) {
                self.inner.collect_scan_statistics(dest);
            }

            fn collect_scan_summary(&mut self, dest: &mut ExecSummary) {
                self.inner.collect_scan_summary(dest);
            }
        }

        fn index_request(range_count: usize, start_ts: u64) -> coppb::Request {
            let mut column = tipb::ColumnInfo::default();
            column.set_column_id(1);
            column.set_tp(FieldTypeTp::LongLong as i32);
            let mut executor = Executor::default();
            executor.set_tp(ExecType::TypeIndexScan);
            executor.mut_idx_scan().set_table_id(1);
            executor.mut_idx_scan().set_index_id(1);
            executor.mut_idx_scan().mut_columns().push(column);
            let mut dag = DagRequest::default();
            dag.mut_executors().push(executor);
            dag.mut_output_offsets().push(0);

            let mut request = coppb::Request::default();
            request.set_tp(REQ_TYPE_DAG);
            request.set_start_ts(start_ts);
            request.set_data(dag.write_to_bytes().unwrap());
            for i in 0..range_count {
                let start = table::encode_index_seek_key(1, 1, &(i as u64).to_be_bytes());
                let mut end = start.clone();
                end.push(0);
                let mut range = coppb::KeyRange::default();
                range.set_start(start);
                range.set_end(end);
                request.mut_ranges().push(range);
            }
            request
        }

        // Both requests use the real DAG/index executor and an empty test engine.
        // One active worker makes a missed cooperative yield observable.
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = build_yatp_read_pool(
            &UnifiedReadPoolConfig {
                min_thread_count: 1,
                max_thread_count: 1,
                keyspace_fairness: FairnessConfig {
                    enabled: false,
                    ..Default::default()
                },
                ..Default::default()
            },
            DummyReadPoolReporter,
            engine,
            None,
        );
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            ConcurrencyManager::new(1.into()),
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );
        let (completed_tx, completed_rx) = mpsc::channel();
        let (started_tx, started_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();

        let mut large_request = copr
            .parse_request_and_check_memory_locks(
                index_request(25_000, 10),
                None,
                false,
                DagPaging::Enabled,
                u64::MAX,
                None,
            )
            .unwrap();
        let large_builder = large_request.handler_builder;
        let completed = completed_tx.clone();
        large_request.handler_builder = Box::new(move |snap, ctx| {
            let inner = large_builder(snap, ctx)?;
            // The actual scanner has been constructed on the worker. Keep it
            // here until the short request has been queued behind this request.
            started_tx.send(()).unwrap();
            resume_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            Ok(RecordCompletion {
                inner,
                name: "large",
                completed,
            }
            .into_boxed())
        });
        let large = copr.handle_unary_request(large_request);
        futures::pin_mut!(large);
        let waker = noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        // Submission is lazy: first poll enqueues the request on the worker.
        assert!(large.as_mut().poll(&mut cx).is_pending());
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        let mut small_request = copr
            .parse_request_and_check_memory_locks(
                index_request(1, 20),
                None,
                false,
                DagPaging::Enabled,
                u64::MAX,
                None,
            )
            .unwrap();
        let small_builder = small_request.handler_builder;
        small_request.handler_builder = Box::new(move |snap, ctx| {
            Ok(RecordCompletion {
                inner: small_builder(snap, ctx)?,
                name: "small",
                completed: completed_tx,
            }
            .into_boxed())
        });
        let small = copr.handle_unary_request(small_request);
        futures::pin_mut!(small);
        assert!(small.as_mut().poll(&mut cx).is_pending());
        // Expire the constructed scanner's 3 ms legacy scheduling budget. Completion
        // order, rather than a wall-clock latency threshold, is the assertion.
        thread::sleep(Duration::from_millis(10));
        resume_tx.send(()).unwrap();

        let (large_response, small_response) = block_on(futures::future::join(large, small));
        for (range_count, response) in [
            (25_000, large_response.unwrap()),
            (1, small_response.unwrap()),
        ] {
            assert!(!response.has_region_error(), "{:?}", response);
            assert!(response.get_other_error().is_empty(), "{:?}", response);
            let mut result = tipb::SelectResponse::default();
            result.merge_from_bytes(response.get_data()).unwrap();
            assert!(!result.has_error(), "{:?}", result);
            assert!(
                result
                    .get_chunks()
                    .iter()
                    .all(|c| c.get_rows_data().is_empty())
            );
            let scan = response.get_exec_details_v2().get_scan_detail_v2();
            assert_eq!(scan.get_processed_versions(), 0);
            assert_eq!(scan.get_total_versions(), range_count);
        }
        let first = completed_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let second = completed_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(
            [first, second],
            ["small", "large"],
            "the empty multi-range scan blocked the short Coprocessor request"
        );
    }

    #[test]
    fn test_error_unary_response() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let handler_builder =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Err(box_err!("foo"))).into_boxed()));
        let resp = block_on(
            copr.handle_unary_request(ParseCopRequestResult::default_for_test(handler_builder)),
        )
        .unwrap();
        assert_eq!(resp.get_data().len(), 0);
        assert!(!resp.get_other_error().is_empty());
    }

    #[test]
    fn test_error_streaming_response() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        // Fail immediately
        let handler_builder =
            Box::new(|_, _: &_| Ok(StreamFixture::new(vec![Err(box_err!("foo"))]).into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0].get_data().len(), 0);
        assert!(!resp_vec[0].get_other_error().is_empty());

        // Fail after some success responses
        let mut responses = Vec::new();
        for i in 0..5 {
            let mut resp = coppb::Response::default();
            resp.set_data(vec![1, 2, i]);
            responses.push(Ok(resp));
        }
        responses.push(Err(box_err!("foo")));

        let handler_builder = Box::new(|_, _: &_| Ok(StreamFixture::new(responses).into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 6);
        for (i, resp) in resp_vec.iter().enumerate().take(5) {
            assert_eq!(resp.get_data(), [1, 2, i as u8]);
        }
        assert_eq!(resp_vec[5].get_data().len(), 0);
        assert!(!resp_vec[5].get_other_error().is_empty());
    }

    #[test]
    fn test_empty_streaming_response() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let handler_builder = Box::new(|_, _: &_| Ok(StreamFixture::new(vec![]).into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 0);
    }

    // TODO: Test panic?

    #[test]
    fn test_special_streaming_handlers() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        // handler returns `finished == true` should not be called again.
        let counter = Arc::new(atomic::AtomicIsize::new(0));
        let counter_clone = Arc::clone(&counter);
        let handler = StreamFromClosure::new(move |nth| match nth {
            0 => {
                let mut resp = coppb::Response::default();
                resp.set_data(vec![1, 2, 7]);
                Ok((Some(resp), true))
            }
            _ => {
                // we cannot use `unreachable!()` here because CpuPool catches panic.
                counter_clone.store(1, atomic::Ordering::SeqCst);
                Err(box_err!("unreachable"))
            }
        });
        let handler_builder = Box::new(move |_, _: &_| Ok(handler.into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0].get_data(), [1, 2, 7]);
        assert_eq!(counter.load(atomic::Ordering::SeqCst), 0);

        // handler returns `None` but `finished == false` should not be called again.
        let counter = Arc::new(atomic::AtomicIsize::new(0));
        let counter_clone = Arc::clone(&counter);
        let handler = StreamFromClosure::new(move |nth| match nth {
            0 => {
                let mut resp = coppb::Response::default();
                resp.set_data(vec![1, 2, 13]);
                Ok((Some(resp), false))
            }
            1 => Ok((None, false)),
            _ => {
                counter_clone.store(1, atomic::Ordering::SeqCst);
                Err(box_err!("unreachable"))
            }
        });
        let handler_builder = Box::new(move |_, _: &_| Ok(handler.into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0].get_data(), [1, 2, 13]);
        assert_eq!(counter.load(atomic::Ordering::SeqCst), 0);

        // handler returns `Err(..)` should not be called again.
        let counter = Arc::new(atomic::AtomicIsize::new(0));
        let counter_clone = Arc::clone(&counter);
        let handler = StreamFromClosure::new(move |nth| match nth {
            0 => {
                let mut resp = coppb::Response::default();
                resp.set_data(vec![1, 2, 23]);
                Ok((Some(resp), false))
            }
            1 => Err(box_err!("foo")),
            _ => {
                counter_clone.store(1, atomic::Ordering::SeqCst);
                Err(box_err!("unreachable"))
            }
        });
        let handler_builder = Box::new(move |_, _: &_| Ok(handler.into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 2);
        assert_eq!(resp_vec[0].get_data(), [1, 2, 23]);
        assert!(!resp_vec[1].get_other_error().is_empty());
        assert_eq!(counter.load(atomic::Ordering::SeqCst), 0);
    }

    #[test]
    fn test_channel_size() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config {
                end_point_stream_channel_size: 3,
                ..Config::default()
            },
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let counter = Arc::new(atomic::AtomicIsize::new(0));
        let counter_clone = Arc::clone(&counter);
        let handler = StreamFromClosure::new(move |nth| {
            // produce an infinite stream
            let mut resp = coppb::Response::default();
            resp.set_data(vec![1, 2, nth as u8]);
            counter_clone.fetch_add(1, atomic::Ordering::SeqCst);
            Ok((Some(resp), false))
        });
        let handler_builder = Box::new(move |_, _: &_| Ok(handler.into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .take(7)
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 7);
        assert!(counter.load(atomic::Ordering::SeqCst) < 14);
    }

    #[test]
    fn test_handle_time() {
        use tikv_util::config::ReadableDuration;

        /// Asserted that the snapshot can be retrieved in 250ms.
        const SNAPSHOT_DURATION_MS: u64 = 250;

        /// Asserted that the delay caused by OS scheduling other tasks is
        /// smaller than 200ms. This is mostly for CI.
        const HANDLE_ERROR_MS: u64 = 200;

        /// The acceptable error range for a coarse timer. Note that we use
        /// CLOCK_MONOTONIC_COARSE which can be slewed by time
        /// adjustment code (e.g., NTP, PTP).
        const COARSE_ERROR_MS: u64 = 50;

        /// The duration that payload executes.
        const PAYLOAD_SMALL: u64 = 700;
        const PAYLOAD_LARGE: u64 = 1200;

        let engine = TestEngineBuilder::new().build().unwrap();

        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig {
                low_concurrency: 1,
                normal_concurrency: 1,
                high_concurrency: 1,
                ..CoprReadPoolConfig::default_for_test()
            },
            engine,
        ));

        let config = Config {
            end_point_request_max_handle_duration: ReadableDuration::millis(
                (PAYLOAD_SMALL + PAYLOAD_LARGE) * 2,
            ),
            ..Default::default()
        };

        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &config,
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let (tx, rx) = std::sync::mpsc::channel();

        // A request that requests execution details.
        let req_with_exec_detail: ReqContext = {
            let mut inner = ReqContextInner::default_for_test();
            inner.context.set_record_time_stat(true);
            inner.into()
        };
        {
            let mut wait_time: u64 = 0;

            // Request 1: Unary, success response.
            let (started_tx, started_rx) = std::sync::mpsc::channel();
            let handler_builder = Box::new(move |_, _: &_| {
                Ok(UnaryFixture::new_with_duration_and_start_signal(
                    Ok(coppb::Response::default()),
                    PAYLOAD_SMALL,
                    started_tx.clone(),
                )
                .into_boxed())
            });
            let resp_future_1 = copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: req_with_exec_detail.clone(),
                remote_dispatch_precharge_bytes: 0,
                handler_builder,
            });
            let sender = tx.clone();
            thread::spawn(move || sender.send(vec![block_on(resp_future_1).unwrap()]).unwrap());
            // Wait until Request 1 holds the single read-pool worker before submitting
            // Request 2.
            started_rx.recv().unwrap();

            // Request 2: Unary, error response.
            let handler_builder = Box::new(|_, _: &_| {
                Ok(
                    UnaryFixture::new_with_duration(Err(box_err!("foo")), PAYLOAD_LARGE)
                        .into_boxed(),
                )
            });
            let resp_future_2 = copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: req_with_exec_detail.clone(),
                remote_dispatch_precharge_bytes: 0,
                handler_builder,
            });
            let sender = tx.clone();
            thread::spawn(move || sender.send(vec![block_on(resp_future_2).unwrap()]).unwrap());

            // Response 1
            let resp = &rx.recv().unwrap()[0];
            assert!(resp.get_other_error().is_empty());
            assert_ge!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_SMALL.saturating_sub(COARSE_ERROR_MS)
            );
            assert_lt!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_SMALL + HANDLE_ERROR_MS + COARSE_ERROR_MS
            );
            assert_ge!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_wait_wall_time_ms(),
                wait_time.saturating_sub(HANDLE_ERROR_MS + COARSE_ERROR_MS)
            );
            assert_lt!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_wait_wall_time_ms(),
                wait_time + HANDLE_ERROR_MS + COARSE_ERROR_MS
            );
            wait_time += PAYLOAD_SMALL;

            // Response 2
            let resp = &rx.recv().unwrap()[0];
            assert!(!resp.get_other_error().is_empty());
            assert_ge!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_LARGE.saturating_sub(COARSE_ERROR_MS)
            );
            assert_lt!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_LARGE + HANDLE_ERROR_MS + COARSE_ERROR_MS
            );
            assert_ge!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_wait_wall_time_ms(),
                wait_time.saturating_sub(HANDLE_ERROR_MS + COARSE_ERROR_MS)
            );
            assert_lt!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_wait_wall_time_ms(),
                wait_time + HANDLE_ERROR_MS + COARSE_ERROR_MS
            );
        }

        {
            // Test multi-stage tasks
            // Request 1: Unary, success response.
            let handler_builder = Box::new(|_, _: &_| {
                Ok(UnaryFixture::new_with_duration_yieldable(
                    Ok(coppb::Response::default()),
                    PAYLOAD_SMALL,
                )
                .into_boxed())
            });
            let resp_future_1 = copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: req_with_exec_detail.clone(),
                remote_dispatch_precharge_bytes: 0,
                handler_builder,
            });
            let sender = tx.clone();
            thread::spawn(move || sender.send(vec![block_on(resp_future_1).unwrap()]).unwrap());
            // Sleep a while to make sure that thread is spawn and snapshot is taken.
            thread::sleep(Duration::from_millis(SNAPSHOT_DURATION_MS));

            // Request 2: Unary, error response.
            let handler_builder = Box::new(|_, _: &_| {
                Ok(
                    UnaryFixture::new_with_duration_yieldable(Err(box_err!("foo")), PAYLOAD_LARGE)
                        .into_boxed(),
                )
            });
            let resp_future_2 = copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: req_with_exec_detail.clone(),
                remote_dispatch_precharge_bytes: 0,
                handler_builder,
            });
            let sender = tx.clone();
            thread::spawn(move || sender.send(vec![block_on(resp_future_2).unwrap()]).unwrap());
            thread::sleep(Duration::from_millis(SNAPSHOT_DURATION_MS));

            // Response 1
            //
            // Note: `process_wall_time_ms` includes `total_process_time` and
            // `total_suspend_time`. Someday it will be separated, but for now,
            // let's just consider the combination.
            //
            // In the worst case, `total_suspend_time` could be totally req2 payload.
            // So here: req1 payload <= process time <= (req1 payload + req2 payload)
            let resp = &rx.recv().unwrap()[0];
            assert!(resp.get_other_error().is_empty());
            assert_ge!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_SMALL.saturating_sub(COARSE_ERROR_MS)
            );
            assert_lt!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_SMALL + PAYLOAD_LARGE + HANDLE_ERROR_MS + COARSE_ERROR_MS
            );

            // Response 2
            //
            // Note: `process_wall_time_ms` includes `total_process_time` and
            // `total_suspend_time`. Someday it will be separated, but for now,
            // let's just consider the combination.
            //
            // In the worst case, `total_suspend_time` could be totally req1 payload.
            // So here: req2 payload <= process time <= (req1 payload + req2 payload)
            let resp = &rx.recv().unwrap()[0];
            assert!(!resp.get_other_error().is_empty());
            assert_ge!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_LARGE.saturating_sub(COARSE_ERROR_MS)
            );
            assert_lt!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_SMALL + PAYLOAD_LARGE + HANDLE_ERROR_MS + COARSE_ERROR_MS
            );
        }

        {
            let mut wait_time: u64 = 0;

            // Request 1: Unary, success response.
            let handler_builder = Box::new(|_, _: &_| {
                Ok(
                    UnaryFixture::new_with_duration(Ok(coppb::Response::default()), PAYLOAD_LARGE)
                        .into_boxed(),
                )
            });
            let resp_future_1 = copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: req_with_exec_detail.clone(),
                remote_dispatch_precharge_bytes: 0,
                handler_builder,
            });
            let sender = tx.clone();
            thread::spawn(move || sender.send(vec![block_on(resp_future_1).unwrap()]).unwrap());
            // Sleep a while to make sure that thread is spawn and snapshot is taken.
            thread::sleep(Duration::from_millis(SNAPSHOT_DURATION_MS));

            // Request 2: Stream.
            let handler_builder = Box::new(|_, _: &_| {
                Ok(StreamFixture::new_with_duration(
                    vec![
                        Ok(coppb::Response::default()),
                        Err(box_err!("foo")),
                        Ok(coppb::Response::default()),
                    ],
                    vec![PAYLOAD_SMALL, PAYLOAD_LARGE, PAYLOAD_SMALL],
                )
                .into_boxed())
            });
            let resp_future_3 = copr
                .handle_stream_request(ParseCopRequestResult {
                    req_tag: ReqTag::test,
                    req_ctx: req_with_exec_detail.clone(),
                    remote_dispatch_precharge_bytes: 0,
                    handler_builder,
                })
                .unwrap()
                .map(|x| x.map(|x| x.into()));
            thread::spawn(move || {
                tx.send(
                    block_on_stream(resp_future_3)
                        .collect::<Result<Vec<_>>>()
                        .unwrap(),
                )
                .unwrap()
            });

            // Response 1
            let resp = &rx.recv().unwrap()[0];
            assert!(resp.get_other_error().is_empty());
            assert_ge!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_LARGE.saturating_sub(COARSE_ERROR_MS)
            );
            assert_lt!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_LARGE + HANDLE_ERROR_MS + COARSE_ERROR_MS
            );
            assert_ge!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_wait_wall_time_ms(),
                wait_time.saturating_sub(HANDLE_ERROR_MS + COARSE_ERROR_MS)
            );
            assert_lt!(
                resp.get_exec_details()
                    .get_time_detail()
                    .get_wait_wall_time_ms(),
                wait_time + HANDLE_ERROR_MS + COARSE_ERROR_MS
            );
            wait_time += PAYLOAD_LARGE - SNAPSHOT_DURATION_MS;

            // Response 2
            let resp = &rx.recv().unwrap();
            assert_eq!(resp.len(), 2);
            assert!(resp[0].get_other_error().is_empty());
            assert_ge!(
                resp[0]
                    .get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_SMALL.saturating_sub(COARSE_ERROR_MS)
            );
            assert_lt!(
                resp[0]
                    .get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_SMALL + HANDLE_ERROR_MS + COARSE_ERROR_MS
            );
            assert_ge!(
                resp[0]
                    .get_exec_details()
                    .get_time_detail()
                    .get_wait_wall_time_ms(),
                wait_time.saturating_sub(HANDLE_ERROR_MS + COARSE_ERROR_MS)
            );
            assert_lt!(
                resp[0]
                    .get_exec_details()
                    .get_time_detail()
                    .get_wait_wall_time_ms(),
                wait_time + HANDLE_ERROR_MS + COARSE_ERROR_MS
            );

            assert!(!resp[1].get_other_error().is_empty());
            assert_ge!(
                resp[1]
                    .get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_LARGE.saturating_sub(COARSE_ERROR_MS)
            );
            assert_lt!(
                resp[1]
                    .get_exec_details()
                    .get_time_detail()
                    .get_process_wall_time_ms(),
                PAYLOAD_LARGE + HANDLE_ERROR_MS + COARSE_ERROR_MS
            );
            assert_ge!(
                resp[1]
                    .get_exec_details()
                    .get_time_detail()
                    .get_wait_wall_time_ms(),
                wait_time.saturating_sub(HANDLE_ERROR_MS + COARSE_ERROR_MS)
            );
            assert_lt!(
                resp[1]
                    .get_exec_details()
                    .get_time_detail()
                    .get_wait_wall_time_ms(),
                wait_time + HANDLE_ERROR_MS + COARSE_ERROR_MS
            );
        }
    }

    #[test]
    fn test_exceed_deadline() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        {
            let handler_builder = Box::new(|_, _: &_| {
                thread::sleep(Duration::from_millis(600));
                Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed())
            });

            let mut inner = ReqContextInner::default_for_test();
            inner.deadline = Deadline::from_now(Duration::from_millis(500));
            let config: ReqContext = inner.into();

            let resp = block_on(copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: config,
                remote_dispatch_precharge_bytes: 0,
                handler_builder,
            }))
            .unwrap();
            assert_eq!(resp.get_data().len(), 0);
            let region_err = resp.get_region_error();
            assert_eq!(
                region_err.get_server_is_busy().reason,
                "deadline is exceeded".to_string()
            );
        }

        {
            let handler_builder = Box::new(|_, _: &_| {
                Ok(
                    UnaryFixture::new_with_duration_yieldable(Ok(coppb::Response::default()), 1500)
                        .into_boxed(),
                )
            });

            let mut inner = ReqContextInner::default_for_test();
            inner.deadline = Deadline::from_now(Duration::from_millis(500));
            let config: ReqContext = inner.into();

            let resp = block_on(copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: config,
                remote_dispatch_precharge_bytes: 0,
                handler_builder,
            }))
            .unwrap();
            assert_eq!(resp.get_data().len(), 0);
            let region_err = resp.get_region_error();
            assert_eq!(
                region_err.get_server_is_busy().reason,
                "deadline is exceeded".to_string()
            );
        }
    }

    #[test]
    fn test_check_memory_locks() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let key = Key::from_raw(b"key");
        let guard = block_on(cm.lock_key(&key));
        guard.with_lock(|lock| {
            *lock = Some(txn_types::Lock::new(
                LockType::Put,
                b"key".to_vec(),
                10.into(),
                100,
                Some(vec![]),
                0.into(),
                1,
                20.into(),
            ));
        });

        let config = Config::default();
        let copr = Endpoint::<BTreeEngine>::new(
            &config,
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );
        let mut req = coppb::Request::default();
        req.mut_context().set_isolation_level(IsolationLevel::Si);
        req.set_start_ts(100);
        req.set_tp(REQ_TYPE_DAG);
        let mut key_range = coppb::KeyRange::default();
        key_range.set_start(b"a".to_vec());
        key_range.set_end(b"z".to_vec());
        req.mut_ranges().push(key_range);
        let mut dag = DagRequest::default();
        dag.mut_executors().push(Executor::default());
        req.set_data(dag.write_to_bytes().unwrap());

        let resp = block_on(copr.parse_and_handle_unary_request(req.clone(), None));
        assert_eq!(resp.get_locked().get_key(), b"key");

        req.mut_context().set_resolved_locks(vec![10]);
        req.mut_context().set_committed_locks(vec![30]);
        let parsed = copr
            .parse_request_and_check_memory_locks(
                req.clone(),
                None,
                false,
                DagPaging::Enabled,
                u64::MAX,
                None,
            )
            .unwrap();
        assert_eq!(parsed.req_ctx.bypass_locks, TsSet::from_u64s(vec![10]));
        assert_eq!(parsed.req_ctx.access_locks, TsSet::Empty);
        assert!(parsed.req_ctx.context.get_committed_locks().is_empty());

        copr.storage_runtime_config
            .lock_hints()
            .update(Some("*"), Some("*,!unknown"))
            .unwrap();
        let resp = block_on(copr.parse_and_handle_unary_request(req.clone(), None));
        assert_eq!(resp.get_locked().get_key(), b"key");
        req.mut_context()
            .set_request_origin(kvproto::kvrpcpb::RequestOrigin::RequestOriginTiDb);
        let parsed = copr
<<<<<<< HEAD
            .parse_request_and_check_memory_locks(req, None, false, DagPaging::Enabled, u64::MAX)
=======
            .parse_request_and_check_memory_locks(req, None, CopRequestMode::Unary, u64::MAX, None)
>>>>>>> 424ac4e5c5 (coprocessor: fall back to the coprocessor worker for ANALYZE and CHECKSUM (#7357))
            .unwrap();
        assert_eq!(parsed.req_ctx.access_locks, TsSet::from_u64s(vec![30]));
        assert_eq!(parsed.req_ctx.bypass_locks, TsSet::from_u64s(vec![10]));
    }

    #[test]
    fn test_make_error_response() {
        let resp = make_error_response(Error::DeadlineExceeded);
        let region_err = resp.get_region_error();
        assert_eq!(
            region_err.get_server_is_busy().reason,
            "deadline is exceeded".to_string()
        );
        assert_eq!(
            region_err.get_message(),
            "Coprocessor task terminated due to exceeding the deadline"
        );
    }

    #[test]
    fn test_make_error_response_cpu_throttled() {
        let msg = "[CPU throttle] Keyspace 1 request timeout during CPU token allocation";
        let resp = make_error_response(Error::CpuThrottled(msg.to_string()));
        let region_err = resp.get_region_error();
        assert!(region_err.has_server_is_busy());
        assert!(
            region_err
                .get_server_is_busy()
                .reason
                .contains("CPU throttled"),
            "reason should contain CPU throttle info, got: {}",
            region_err.get_server_is_busy().reason
        );
        assert!(
            region_err.get_message().contains(msg),
            "message should contain original error, got: {}",
            region_err.get_message()
        );
    }

    #[test]
    fn test_low_priority_dag_keyspace_wait_respects_deadline() {
        let mut cpu_throttle_config = resource_control::CpuThrottleConfig::default();
        cpu_throttle_config.enabled = true;
        cpu_throttle_config.low_priority_dag_global_enabled = true;
        cpu_throttle_config.low_priority_dag_global_ratio = 1.0;
        cpu_throttle_config.estimated_cpu_per_request_us = 1_000;
        cpu_throttle_config.enable_runtime_token_management = false;
        cpu_throttle_config.enable_burst = false;
        cpu_throttle_config.refill_interval_ms = 10_000;

        let (copr, engine) = build_endpoint_with_cpu_throttle(
            cpu_throttle_config,
            10_000,
            std::collections::HashMap::new(),
            CoprReadPoolConfig {
                low_concurrency: 2,
                ..CoprReadPoolConfig::default_for_test()
            },
        );

        let keyspace_read_limiter =
            KeyspaceReadLimiter::new(1, Duration::from_secs(1), Duration::from_secs(5));
        keyspace_read_limiter.set_speed_limit(Some(1.0), None);
        keyspace_read_limiter.consume_request();

        let req_ctx =
            make_req_ctx_with_priority(1, kvrpcpb::CommandPri::Low, Duration::from_millis(50));
        let handler =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed()));

        let start = std::time::Instant::now();
        let err = run_tracked_unary_request_with_limiters(
            copr,
            engine,
            req_ctx,
            handler,
            None,
            Some(keyspace_read_limiter),
        )
        .unwrap_err();

        assert!(matches!(err, Error::DeadlineExceeded));
        assert_lt!(start.elapsed(), Duration::from_millis(300));
    }

    #[test]
    fn test_low_priority_dag_cpu_throttled_by_global_bucket() {
        let mut cpu_throttle_config = resource_control::CpuThrottleConfig::default();
        cpu_throttle_config.enabled = true;
        cpu_throttle_config.low_priority_dag_global_enabled = true;
        cpu_throttle_config.low_priority_dag_global_ratio = 1.0;
        cpu_throttle_config.estimated_cpu_per_request_us = 1_000;
        cpu_throttle_config.enable_runtime_token_management = false;
        cpu_throttle_config.enable_burst = false;
        cpu_throttle_config.refill_interval_ms = 10_000;

        let (copr, engine) = build_endpoint_with_cpu_throttle(
            cpu_throttle_config,
            1_000,
            std::collections::HashMap::new(),
            CoprReadPoolConfig {
                low_concurrency: 2,
                ..CoprReadPoolConfig::default_for_test()
            },
        );

        let blocking_req_ctx =
            make_req_ctx_with_priority(1, kvrpcpb::CommandPri::Low, Duration::from_secs(2));
        let (started_tx, started_rx) = mpsc::channel();
        let blocking_handler = Box::new(move |_, _: &_| {
            Ok(UnaryFixture::new_with_duration_and_start_signal(
                Ok(coppb::Response::default()),
                1_000,
                started_tx,
            )
            .into_boxed())
        });
        let (tx, rx) = mpsc::channel();
        let copr_clone = copr.clone();
        let engine_clone = engine.clone();
        thread::spawn(move || {
            tx.send(run_tracked_unary_request(
                copr_clone,
                engine_clone,
                blocking_req_ctx,
                blocking_handler,
            ))
            .unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        wait_for_low_priority_bucket_available(&copr, 0);

        let throttled_req_ctx =
            make_req_ctx_with_priority(1, kvrpcpb::CommandPri::Low, Duration::from_millis(500));
        let throttled_handler =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed()));
        let err = run_tracked_unary_request(copr, engine, throttled_req_ctx, throttled_handler)
            .unwrap_err();
        match err {
            Error::CpuThrottled(msg) => {
                assert!(
                    msg.contains("Low priority DAG global CPU quota exhausted"),
                    "unexpected message: {}",
                    msg
                );
            }
            other => panic!("unexpected error: {:?}", other),
        }

        let first_resp = rx.recv().unwrap().unwrap();
        assert!(first_resp.get_other_error().is_empty());
    }

    #[test]
    fn test_remote_decode_cpu_is_included_after_parent_finishes() {
        struct Publisher(mpsc::Sender<ResourceEvent>);
        impl ResourcePublisher for Publisher {
            fn publish(&self, event: ResourceEvent) {
                self.0.send(event).unwrap();
            }
        }

        let (tx, rx) = mpsc::channel();
        let parent = Arc::new(CoprReadPoolPollCpuRecorder::new(
            7,
            0,
            false,
            Arc::new(Publisher(tx)),
        ));
        let worker = Arc::clone(&parent);
        parent.observe_poll_cpu_time(Duration::from_millis(250));
        parent.finish();
        drop(parent);
        assert!(rx.try_recv().is_err());
        worker.observe_poll_cpu_time(Duration::from_millis(500));
        drop(worker);
        assert!(matches!(
            rx.try_recv(),
            Ok(ResourceEvent::CollectMetric(Metric {
                resource: Resource::Cpu {
                    cpu_type: resource_control::CpuType::UnifiedReadPool,
                    cpu_time: 0.75
                },
                scope: Scope::Keyspace { keyspace_id: 7 },
                ..
            }))
        ));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn test_fair_global_cpu_gate_skips_dag_cpu_admission() {
        let mut cpu_throttle_config = resource_control::CpuThrottleConfig::default();
        cpu_throttle_config.enabled = true;
        cpu_throttle_config.estimated_cpu_per_request_us = 1_000;
        cpu_throttle_config.enable_runtime_token_management = false;
        cpu_throttle_config.enable_burst = false;
        cpu_throttle_config.refill_interval_ms = 10_000;

        let (copr, engine) = build_endpoint_with_cpu_throttle(
            cpu_throttle_config,
            1_000,
            std::collections::HashMap::new(),
            CoprReadPoolConfig::default_for_test(),
        );
        let manager = copr
            .read_limiter
            .as_ref()
            .and_then(|read_limiter| read_limiter.get_cpu_throttle_manager())
            .expect("cpu throttle manager should exist");
        assert!(!manager.consume_fair_global_cpu(1_000));
        assert_eq!(manager.global_available(), 0);

        let req_ctx =
            make_req_ctx_with_priority(1, kvrpcpb::CommandPri::Normal, Duration::from_secs(2));
        let handler =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed()));
        let resp =
            run_tracked_unary_request_with_fair_gate(copr, engine, req_ctx, handler, true, None)
                .unwrap();

        assert!(resp.get_other_error().is_empty());
        assert_eq!(manager.global_available(), 0);
    }

    #[test]
    fn test_fair_global_cpu_gate_does_not_install_legacy_runtime_budget() {
        let mut cpu_throttle_config = resource_control::CpuThrottleConfig::default();
        cpu_throttle_config.enabled = true;
        cpu_throttle_config.estimated_cpu_per_request_us = 1_000;
        cpu_throttle_config.enable_runtime_token_management = true;
        cpu_throttle_config.enable_burst = false;
        cpu_throttle_config.refill_interval_ms = 10_000;

        let (copr, engine) = build_endpoint_with_cpu_throttle(
            cpu_throttle_config,
            10_000,
            std::collections::HashMap::new(),
            CoprReadPoolConfig::default_for_test(),
        );
        let read_limiter = copr.read_limiter.clone().unwrap();
        let poll_cpu_recorder = Arc::new(CoprReadPoolPollCpuRecorder::new(
            1,
            0,
            false,
            copr.resource_publisher.clone().unwrap(),
        ));

        let runtime_budget_installed = Arc::new(AtomicBool::new(false));
        let runtime_budget_installed_clone = runtime_budget_installed.clone();
        let req_ctx =
            make_req_ctx_with_priority(1, kvrpcpb::CommandPri::Normal, Duration::from_secs(2));
        let handler = Box::new(move |_, _: &_| {
            Ok(UnaryFixture::new_with_runtime_budget_observer(
                Ok(coppb::Response::default()),
                runtime_budget_installed_clone.clone(),
            )
            .into_boxed())
        });
        let resp = run_tracked_unary_request_with_fair_gate_and_recorder(
            copr,
            engine,
            req_ctx,
            handler,
            true,
            Some(read_limiter),
            None,
            Some(poll_cpu_recorder),
        )
        .unwrap();

        assert!(resp.get_other_error().is_empty());
        assert!(!runtime_budget_installed.load(Ordering::SeqCst));
    }

    #[test]
    fn test_fair_global_cpu_gate_skips_remote_fallback_dag_cpu_admission() {
        let mut cpu_throttle_config = resource_control::CpuThrottleConfig::default();
        cpu_throttle_config.enabled = true;
        cpu_throttle_config.estimated_cpu_per_request_us = 1_000;
        cpu_throttle_config.enable_runtime_token_management = false;
        cpu_throttle_config.enable_burst = false;
        cpu_throttle_config.refill_interval_ms = 10_000;

        let (copr, _engine) = build_endpoint_with_cpu_throttle(
            cpu_throttle_config,
            1_000,
            std::collections::HashMap::new(),
            CoprReadPoolConfig::default_for_test(),
        );
        let read_limiter = copr.read_limiter.clone().unwrap();
        let manager = read_limiter
            .get_cpu_throttle_manager()
            .expect("cpu throttle manager should exist");
        assert!(!manager.consume_fair_global_cpu(1_000));
        assert_eq!(manager.global_available(), 0);

        let req_ctx =
            make_req_ctx_with_priority(1, kvrpcpb::CommandPri::Normal, Duration::from_secs(2));
        let fallback_admission = Endpoint::<BTreeEngine>::build_dag_fallback_admission(
            &req_ctx,
            Some(read_limiter),
            copr.resource_publisher.clone(),
            true,
            false,
            false,
            true,
        )
        .expect("resource control should build fallback admission");

        let admission = block_on(fallback_admission()).unwrap();
        assert!(admission.is_none());
        assert_eq!(manager.global_available(), 0);
    }

    #[test]
    fn test_fairness_construction_gate_skips_local_and_fallback_legacy_dag_admission() {
        let mut cpu_throttle_config = resource_control::CpuThrottleConfig::default();
        cpu_throttle_config.enabled = true;
        cpu_throttle_config.estimated_cpu_per_request_us = 1_000;
        cpu_throttle_config.enable_runtime_token_management = true;
        cpu_throttle_config.enable_burst = false;
        cpu_throttle_config.refill_interval_ms = 10_000;

        let (copr, engine) = build_endpoint_with_cpu_throttle(
            cpu_throttle_config.clone(),
            1_000,
            std::collections::HashMap::new(),
            CoprReadPoolConfig::default_for_test(),
        );
        let mut resource_control_config = resource_control::Config::default();
        resource_control_config.enabled = true;
        let read_limiter =
            ReadLimiter::new_with_legacy_read_limiter(resource_control_config, false);
        let manager = Arc::new(CpuThrottleManager::new(
            cpu_throttle_config,
            1_000,
            std::collections::HashMap::new(),
        ));
        read_limiter.set_cpu_throttle_manager(manager.clone());
        assert!(!manager.consume_fair_global_cpu(1_000));
        assert_eq!(manager.global_available(), 0);

        let req_ctx =
            make_req_ctx_with_priority(1, kvrpcpb::CommandPri::Normal, Duration::from_secs(2));
        assert!(
            Endpoint::<BTreeEngine>::build_dag_fallback_admission(
                &req_ctx,
                Some(read_limiter.clone()),
                copr.resource_publisher.clone(),
                true,
                false,
                false,
                false,
            )
            .is_none()
        );

        let handler =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed()));
        let resp = run_tracked_unary_request_with_fair_gate(
            copr,
            engine,
            req_ctx,
            handler,
            false,
            Some(read_limiter),
        )
        .unwrap();

        assert!(resp.get_other_error().is_empty());
        assert_eq!(manager.global_available(), 0);
    }

    #[test]
    fn test_normal_priority_dag_not_blocked_by_low_priority_bucket() {
        let mut cpu_throttle_config = resource_control::CpuThrottleConfig::default();
        cpu_throttle_config.enabled = true;
        cpu_throttle_config.low_priority_dag_global_enabled = true;
        cpu_throttle_config.low_priority_dag_global_ratio = 1.0;
        cpu_throttle_config.estimated_cpu_per_request_us = 1_000;
        cpu_throttle_config.enable_runtime_token_management = false;
        cpu_throttle_config.enable_burst = false;
        cpu_throttle_config.refill_interval_ms = 10_000;

        let (copr, engine) = build_endpoint_with_cpu_throttle(
            cpu_throttle_config,
            1_000,
            std::collections::HashMap::new(),
            CoprReadPoolConfig {
                low_concurrency: 2,
                normal_concurrency: 2,
                ..CoprReadPoolConfig::default_for_test()
            },
        );

        let low_req_ctx =
            make_req_ctx_with_priority(1, kvrpcpb::CommandPri::Low, Duration::from_secs(2));
        let (started_tx, started_rx) = mpsc::channel();
        let low_handler = Box::new(move |_, _: &_| {
            Ok(UnaryFixture::new_with_duration_and_start_signal(
                Ok(coppb::Response::default()),
                1_000,
                started_tx,
            )
            .into_boxed())
        });
        let (tx, rx) = mpsc::channel();
        let copr_clone = copr.clone();
        let engine_clone = engine.clone();
        thread::spawn(move || {
            tx.send(run_tracked_unary_request(
                copr_clone,
                engine_clone,
                low_req_ctx,
                low_handler,
            ))
            .unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        wait_for_low_priority_bucket_available(&copr, 0);

        let normal_req_ctx =
            make_req_ctx_with_priority(1, kvrpcpb::CommandPri::Normal, Duration::from_millis(500));
        let normal_handler =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed()));
        let resp = run_tracked_unary_request(copr, engine, normal_req_ctx, normal_handler).unwrap();

        assert!(
            !resp.has_region_error(),
            "normal priority request should bypass low-priority bucket: {:?}",
            resp.get_region_error()
        );
        assert!(resp.get_other_error().is_empty());

        let low_resp = rx.recv().unwrap().unwrap();
        assert!(low_resp.get_other_error().is_empty());
    }

    #[test]
    fn test_low_priority_batch_dag_throttled_by_global_bucket() {
        let mut cpu_throttle_config = resource_control::CpuThrottleConfig::default();
        cpu_throttle_config.enabled = true;
        cpu_throttle_config.low_priority_dag_global_enabled = true;
        cpu_throttle_config.low_priority_dag_global_ratio = 1.0;
        cpu_throttle_config.estimated_cpu_per_request_us = 1_000;
        cpu_throttle_config.enable_runtime_token_management = false;
        cpu_throttle_config.enable_burst = false;
        cpu_throttle_config.refill_interval_ms = 10_000;

        let mut keyspace_cpu_us = std::collections::HashMap::new();
        keyspace_cpu_us.insert(1, 2_000);
        let (copr, engine) = build_endpoint_with_cpu_throttle(
            cpu_throttle_config,
            1_000,
            keyspace_cpu_us,
            CoprReadPoolConfig {
                low_concurrency: 2,
                normal_concurrency: 2,
                ..CoprReadPoolConfig::default_for_test()
            },
        );

        let blocking_req_ctx =
            make_req_ctx_with_priority(1, kvrpcpb::CommandPri::Low, Duration::from_secs(2));
        let (started_tx, started_rx) = mpsc::channel();
        let blocking_handler = Box::new(move |_, _: &_| {
            Ok(UnaryFixture::new_with_duration_and_start_signal(
                Ok(coppb::Response::default()),
                1_000,
                started_tx,
            )
            .into_boxed())
        });
        let (tx, rx) = mpsc::channel();
        let copr_clone = copr.clone();
        let engine_clone = engine.clone();
        thread::spawn(move || {
            tx.send(run_tracked_unary_request(
                copr_clone,
                engine_clone,
                blocking_req_ctx,
                blocking_handler,
            ))
            .unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        wait_for_low_priority_bucket_available(&copr, 0);

        let req = make_batch_dag_request(1, kvrpcpb::CommandPri::Low, 200);
        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(
            resp.get_region_error()
                .get_server_is_busy()
                .reason
                .contains("Low priority DAG global CPU quota exhausted"),
            "main request should be throttled by low-priority bucket: {:?}",
            resp.get_region_error()
        );
        assert_eq!(resp.get_batch_responses().len(), 1);
        let batch_resp = &resp.get_batch_responses()[0];
        assert!(
            batch_resp
                .get_region_error()
                .get_server_is_busy()
                .reason
                .contains("Low priority DAG global CPU quota exhausted"),
            "batch request should be throttled by low-priority bucket: {:?}",
            batch_resp.get_region_error()
        );

        let blocking_resp = rx.recv().unwrap().unwrap();
        assert!(blocking_resp.get_other_error().is_empty());
    }

    #[test]
    fn test_make_error_delegate_response_cpu_throttled() {
        let msg = "[CPU throttle] Request timeout waiting for CPU tokens";
        let resp = make_error_delegate_response(Error::CpuThrottled(msg.to_string()));
        let region_err = resp.get_region_error();
        assert!(region_err.has_server_is_busy());
        assert!(
            region_err
                .get_server_is_busy()
                .reason
                .contains("CPU throttled"),
            "reason should contain CPU throttle info, got: {}",
            region_err.get_server_is_busy().reason
        );
        assert!(
            region_err.get_message().contains(msg),
            "message should contain original error, got: {}",
            region_err.get_message()
        );
    }

    // A default ReqContext that support to access another snapshot in a
    // request. It can be used to create an not None value of
    // Option<EngineSnapshotStoreAccessor>
    fn default_req_ctx_support_snap_accessor() -> ReqContextInner {
        let mut pb_ctx = kvrpcpb::Context::default();
        pb_ctx.set_isolation_level(IsolationLevel::Si);
        pb_ctx.set_stale_read(false);
        pb_ctx.set_replica_read(false);
        pb_ctx.set_peer(metapb::Peer {
            id: 12,
            store_id: 100,
            ..Default::default()
        });
        pb_ctx.set_region_id(23);
        let mut req_ctx = ReqContextInner::default_for_test();
        req_ctx.context = pb_ctx;
        req_ctx.txn_start_ts = TimeStamp::new(1234567);
        req_ctx.is_desc_scan = Some(true);
        req_ctx.ranges = vec![
            coppb::KeyRange {
                start: b"a1".to_vec(),
                end: b"b1".to_vec(),
                ..Default::default()
            },
            coppb::KeyRange {
                start: b"b3".to_vec(),
                end: b"b4".to_vec(),
                ..Default::default()
            },
        ];
        req_ctx
    }

    #[test]
    fn test_secondary_snap_store_accessor_new() {
        type StoreAccessor = ExtraSnapStoreAccessor<BTreeEngine>;
        // construct a ReqContext that support to access another snapshot in a request
        let req_ctx = default_req_ctx_support_snap_accessor();

        // accessor support case
        let ri_accessor = RegionInfoAccessor::new_with_regions_for_test(vec![]);
        let mut ctx = req_ctx.clone();
        assert!(
            StoreAccessor::new(
                ctx.into(),
                Some(ri_accessor.clone()),
                ConcurrencyManager::new(1.into()),
                StorageRuntimeConfig::default(),
            )
            .is_some()
        );

        // does not support Rc / RcCheckTs
        ctx = req_ctx.clone();
        ctx.context.set_isolation_level(IsolationLevel::Rc);
        assert!(
            StoreAccessor::new(
                ctx.into(),
                Some(ri_accessor.clone()),
                ConcurrencyManager::new(1.into()),
                StorageRuntimeConfig::default(),
            )
            .is_none()
        );
        ctx = req_ctx.clone();
        ctx.context.set_isolation_level(IsolationLevel::RcCheckTs);
        assert!(
            StoreAccessor::new(
                ctx.into(),
                Some(ri_accessor.clone()),
                ConcurrencyManager::new(1.into()),
                StorageRuntimeConfig::default(),
            )
            .is_none()
        );

        // does not support stale read
        ctx = req_ctx.clone();
        ctx.context.set_stale_read(true);
        assert!(
            StoreAccessor::new(
                ctx.into(),
                Some(ri_accessor.clone()),
                ConcurrencyManager::new(1.into()),
                StorageRuntimeConfig::default(),
            )
            .is_none()
        );

        // does not support replica read
        ctx = req_ctx.clone();
        ctx.context.set_replica_read(true);
        assert!(
            StoreAccessor::new(
                ctx.into(),
                Some(ri_accessor.clone()),
                ConcurrencyManager::new(1.into()),
                StorageRuntimeConfig::default(),
            )
            .is_none()
        );
    }

    #[test]
    fn test_extra_snap_store_accessor_locate_region_by_key() {
        set_tls_engine(TestEngineBuilder::new().build().unwrap());
        defer! {
            unsafe {destroy_tls_engine::<BTreeEngine>()}
        }

        let (r1, r2, r3) = (
            metapb::Region {
                id: 1,
                start_key: b"b".to_vec(),
                end_key: b"d".to_vec(),
                ..Default::default()
            },
            metapb::Region {
                id: 2,
                start_key: b"e".to_vec(),
                end_key: b"g".to_vec(),
                ..Default::default()
            },
            metapb::Region {
                id: 3,
                start_key: b"g".to_vec(),
                end_key: b"h".to_vec(),
                ..Default::default()
            },
        );

        let ri_accessor = RegionInfoAccessor::new_with_regions_for_test(vec![
            RegionInfo::new(r1.clone(), StateRole::Leader, 0),
            RegionInfo::new(r2.clone(), StateRole::Follower, 0),
            RegionInfo::new(r3.clone(), StateRole::Leader, 0),
        ]);

        type StoreAccessor = ExtraSnapStoreAccessor<BTreeEngine>;
        let accessor = StoreAccessor::new(
            default_req_ctx_support_snap_accessor().into(),
            Some(ri_accessor),
            ConcurrencyManager::new(1.into()),
            StorageRuntimeConfig::default(),
        )
        .unwrap();

        // key is before any region, not found
        assert_eq!(
            block_on(accessor.find_region_by_key(b"a")),
            FindRegionResult::with_not_found(Some(b"b".to_vec())),
        );
        // key is region start, found
        assert_eq!(
            block_on(accessor.find_region_by_key(b"b")),
            FindRegionResult::with_found(r1.clone(), StateRole::Leader),
        );
        // key is in a region range, found
        assert_eq!(
            block_on(accessor.find_region_by_key(b"b1")),
            FindRegionResult::with_found(r1.clone(), StateRole::Leader),
        );
        assert_eq!(
            block_on(accessor.find_region_by_key(b"c")),
            FindRegionResult::with_found(r1.clone(), StateRole::Leader),
        );
        assert_eq!(
            block_on(accessor.find_region_by_key(b"c1")),
            FindRegionResult::with_found(r1.clone(), StateRole::Leader),
        );
        // key is a region's end, but not any region's end, not found
        assert_eq!(
            block_on(accessor.find_region_by_key(b"d")),
            FindRegionResult::with_not_found(Some(b"e".to_vec())),
        );
        // key is between a region's end and another region's start, not found
        assert_eq!(
            block_on(accessor.find_region_by_key(b"d1")),
            FindRegionResult::with_not_found(Some(b"e".to_vec())),
        );
        // key is in a region, but the region is not a leader
        assert_eq!(
            block_on(accessor.find_region_by_key(b"e")),
            FindRegionResult::with_found(r2.clone(), StateRole::Follower),
        );
        assert_eq!(
            block_on(accessor.find_region_by_key(b"f")),
            FindRegionResult::with_found(r2.clone(), StateRole::Follower),
        );
        // key is a region's end, and another region's start found
        assert_eq!(
            block_on(accessor.find_region_by_key(b"g")),
            FindRegionResult::with_found(r3.clone(), StateRole::Leader),
        );
        // key is after all regions, not found without next_region_start
        assert_eq!(
            block_on(accessor.find_region_by_key(b"h")),
            FindRegionResult::with_not_found(None),
        );
        assert_eq!(
            block_on(accessor.find_region_by_key(b"i")),
            FindRegionResult::with_not_found(None),
        );
    }

    #[test]
    fn test_secondary_snap_store_accessor_get_local_region_storage() {
        type StoreAccessor = ExtraSnapStoreAccessor<MockEngine>;
        #[derive(Clone)]
        struct TestCtx {
            store_id: u64,
            req_ctx: Arc<Mutex<ReqContextInner>>,
            req_region: Arc<Mutex<metapb::Region>>,
            req_ranges: Arc<Mutex<Vec<coppb::KeyRange>>>,
            called: Arc<atomic::AtomicBool>,
        }

        impl TestCtx {
            fn new_accessor(&self) -> StoreAccessor {
                let region = self.req_region.lock().unwrap().clone();
                let region = RegionInfo::new(region, StateRole::Leader, 0);
                let ri_accessor = RegionInfoAccessor::new_with_regions_for_test(vec![region]);
                StoreAccessor::new(
                    self.get_req_ctx(),
                    Some(ri_accessor),
                    ConcurrencyManager::new(1.into()),
                    StorageRuntimeConfig::default(),
                )
                .unwrap()
            }

            fn get_req_ctx(&self) -> ReqContext {
                ReqContext(Arc::new(self.req_ctx.lock().unwrap().clone()))
            }

            fn get_req_region(&self) -> metapb::Region {
                self.req_region.lock().unwrap().clone()
            }

            fn get_req_ranges(&self) -> Vec<coppb::KeyRange> {
                self.req_ranges.lock().unwrap().clone()
            }

            fn get_local_region_storage_with_check(
                &self,
            ) -> StorageResult<CloudStore<<MockEngine as Engine>::Snap>> {
                let accessor = &self.new_accessor();
                assert!(!self.called.load(atomic::Ordering::SeqCst));
                let result = block_on(
                    accessor
                        .get_local_region_storage(&self.get_req_region(), &self.get_req_ranges()),
                );
                let called = self.called.swap(false, atomic::Ordering::SeqCst);

                if let Ok(ref store) = result {
                    assert!(called);
                    let req_ctx = self.get_req_ctx();
                    let pb_ctx = &req_ctx.context;
                    assert_eq!(store.get_start_ts(), req_ctx.txn_start_ts.into_inner());
                    assert_eq!(store.is_fill_cache(), !pb_ctx.get_not_fill_cache());
                    assert_eq!(store.get_by_pass_locks(), req_ctx.bypass_locks);
                    // check_has_newer_ts_data should always be false to avoid caching the cop
                    // response
                    assert!(!store.is_check_has_newer_ts_data());
                }

                result
            }
        }

        let test_ctx = {
            let req_ctx = Arc::new(Mutex::new(default_req_ctx_support_snap_accessor()));
            let store_id = req_ctx.lock().unwrap().context.get_peer().get_store_id();
            assert!(store_id > 0);
            TestCtx {
                store_id,
                req_ctx,
                req_region: Arc::new(Mutex::new(metapb::Region {
                    id: 123,
                    start_key: b"a".to_vec(),
                    end_key: b"z".to_vec(),
                    peers: vec![
                        metapb::Peer {
                            id: 1,
                            store_id: store_id - 1,
                            ..Default::default()
                        },
                        metapb::Peer {
                            id: 2,
                            store_id,
                            ..Default::default()
                        },
                        metapb::Peer {
                            id: 3,
                            store_id: store_id + 1,
                            ..Default::default()
                        },
                    ]
                    .into(),
                    ..Default::default()
                })),
                req_ranges: Arc::new(Mutex::new(vec![coppb::KeyRange {
                    start: b"a".to_vec(),
                    end: b"b".to_vec(),
                    ..Default::default()
                }])),
                called: Arc::new(atomic::AtomicBool::new(false)),
            }
        };

        let test_ctx_for_engine = test_ctx.clone();
        set_tls_engine(
            MockEngineBuilder::from_engine(TestEngineBuilder::new().build().unwrap())
                // set the hook to check the snap_ctx as the argument of Engine::async_snapshot
                .set_pre_async_snapshot(move |snap_ctx| {
                    let test_ctx = test_ctx_for_engine.clone();
                    assert!(!test_ctx.called.swap(
                        true,
                        atomic::Ordering::SeqCst,
                    ));

                    let check_ctx = test_ctx.get_req_ctx();
                    let check_region = test_ctx.get_req_region();
                    // Currently, only leader read is supported in this test.
                    assert!(!check_ctx.context.get_replica_read() && !check_ctx.context.get_stale_read());
                    assert!(!check_ctx.ranges.is_empty());
                    // snap_ctx.pb_ctx should be the same as ReqContext.context
                    assert_eq!(snap_ctx.pb_ctx.clone(), check_ctx.context.clone());
                    // snap_ctx.extra_snap_override should be present with the correct region info
                    assert_eq!(
                        snap_ctx.extra_region_override,
                        Some(ExtraRegionOverride {
                            region_id: check_region.id,
                            region_epoch: check_region.get_region_epoch().clone(),
                            peer: check_region.get_peers()[1].clone(),
                            check_term: None,
                        })
                    );
                    // should select a peer with the right store_id.
                    assert_eq!(
                        snap_ctx.extra_region_override.as_ref().unwrap().peer.store_id,
                        test_ctx.store_id
                    );
                    // snapshot cache is not supported currently, so snap_ctx.read_id is always None.
                    assert!(snap_ctx.read_id.is_none());
                    // snap_ctx.start_ts should be the same as req_ctx.txn_start_ts
                    assert!(check_ctx.txn_start_ts > TimeStamp::zero());
                    assert_eq!(snap_ctx.start_ts, Some(check_ctx.txn_start_ts));
                    // Even if req_ctx.ranges is not empty, snap_ctx.key_ranges should be empty in
                    // leader read because leader read does not need to check keys locks.
                    assert!(!test_ctx.get_req_ranges().is_empty());
                    assert_eq!(snap_ctx.key_ranges.len(), 0);
                })
                .build(),
        );
        defer! {
            unsafe {destroy_tls_engine::<MockEngine>()}
        }

        // normal case
        test_ctx
            .get_local_region_storage_with_check()
            .expect("should succeed");

        // if set_not_fill_cache, it should work
        {
            let mut req_ctx = test_ctx.req_ctx.lock().unwrap();
            // in previous test, get_not_fill_cache should return false.
            assert!(!req_ctx.context.get_not_fill_cache());
            req_ctx.context.set_not_fill_cache(true);
        }
        test_ctx
            .get_local_region_storage_with_check()
            .expect("should succeed");

        // cannot find peer
        {
            test_ctx.req_region.lock().unwrap().peers[1].store_id = 99999999;
        }
        let err = test_ctx
            .get_local_region_storage_with_check()
            .err()
            .unwrap();
        assert!(err.to_string().contains("cannot find peer in region"));
        {
            test_ctx.req_region.lock().unwrap().peers[1].store_id = test_ctx.store_id;
        }

        // should return error when engine returns error
        unsafe {
            with_tls_engine(|e: &mut MockEngine| e.base_engine().trigger_not_leader());
        }
        let err = test_ctx
            .get_local_region_storage_with_check()
            .err()
            .unwrap();
        assert!(err.to_string().contains("not_leader"));
    }

    #[test]
    #[ignore = "CSE incompatibility; see #6158"]
    fn test_secondary_tikv_storage_accessor() {
        set_tls_engine(TestEngineBuilder::new().build().unwrap());
        defer! {
            unsafe {destroy_tls_engine::<BTreeEngine>()}
        }
        let def_req = default_req_ctx_support_snap_accessor();
        let store_id = def_req.context.get_peer().get_store_id();
        let ri_accessor = RegionInfoAccessor::new_with_regions_for_test(vec![]);
        let store_accessor = ExtraSnapStoreAccessor::<BTreeEngine>::new(
            def_req.into(),
            Some(ri_accessor),
            ConcurrencyManager::new(1.into()),
            StorageRuntimeConfig::default(),
        )
        .unwrap();
        let storage_accessor =
            dag::ExtraStorageAccessor::<ExtraSnapStoreAccessor<BTreeEngine>>::from_store_accessor(
                store_accessor,
            );

        let result = block_on(
            storage_accessor.get_local_region_storage(
                &metapb::Region {
                    id: 123,
                    start_key: b"a".to_vec(),
                    end_key: b"z".to_vec(),
                    peers: vec![metapb::Peer {
                        id: 1,
                        store_id,
                        ..Default::default()
                    }]
                    .into(),
                    ..Default::default()
                },
                &[coppb::KeyRange {
                    start: b"a".to_vec(),
                    end: b"b".to_vec(),
                    ..Default::default()
                }],
            ),
        );
        assert!(result.is_err());
        let err = result.err().unwrap();
        assert!(err.to_string().contains("unexpected snapshot"));
    }

    #[test]
    fn test_extra_snap_accessor_check_memory_locks() {
        let engine = TestEngineBuilder::new().build().unwrap();
        set_tls_engine(engine);
        defer! {
            unsafe {destroy_tls_engine::<BTreeEngine>()}
        }

        let region = metapb::Region {
            id: 1,
            start_key: b"".to_vec(),
            end_key: b"".to_vec(),
            peers: vec![metapb::Peer {
                id: 1,
                store_id: 100,
                ..Default::default()
            }]
            .into(),
            ..Default::default()
        };
        let cm = ConcurrencyManager::new(1.into());
        let mut req = default_req_ctx_support_snap_accessor();
        req.txn_start_ts = 100.into();
        let ri_accessor = RegionInfoAccessor::new_with_regions_for_test(vec![RegionInfo::new(
            region.clone(),
            StateRole::Leader,
            0,
        )]);
        let accessor = ExtraSnapStoreAccessor::<BTreeEngine>::new(
            req.into(),
            Some(ri_accessor),
            cm.clone(),
            StorageRuntimeConfig::default(),
        )
        .unwrap();

        let key = Key::from_raw(b"key");
        let guard = block_on(cm.lock_key(&key));
        guard.with_lock(|lock| {
            *lock = Some(txn_types::Lock::new(
                LockType::Put,
                b"key".to_vec(),
                10.into(),
                100,
                Some(vec![]),
                0.into(),
                1,
                20.into(),
            ));
        });

        let err = block_on(accessor.get_local_region_storage(
            &region,
            &[coppb::KeyRange {
                start: b"key".to_vec(),
                end: b"key0".to_vec(),
                ..Default::default()
            }],
        ))
        .map_err(Error::from)
        .err()
        .unwrap();
        assert_matches!(err, Error::Locked(LockInfo { key, .. }) if {
            assert_eq!(key, b"key".to_vec());
            true
        });
    }

    #[test]
    fn test_memory_quota() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        // By default, coprocessor does not return memory quota exceeded error.
        {
            let handler_builder = Box::new(|_, _: &_| {
                Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed())
            });
            let r = ParseCopRequestResult::default_for_test(handler_builder);
            let resp = block_on(copr.handle_unary_request(r)).unwrap();
            assert!(!resp.has_region_error(), "{:?}", resp);
        }

        // Trigger memory quota exceeded error.
        copr.memory_quota.set_capacity(1);
        {
            let handler_builder = Box::new(|_, _: &_| {
                Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed())
            });
            let r = ParseCopRequestResult::default_for_test(handler_builder);
            let res = block_on(copr.handle_unary_request(r));
            assert!(res.is_err(), "{:?}", res);
            let resp = make_error_response(res.unwrap_err());
            assert_eq!(resp.get_data().len(), 0);
            let region_err = resp.get_region_error();
            assert!(
                region_err
                    .get_server_is_busy()
                    .reason
                    .contains("exceeding memory quota"),
                "{:?}",
                region_err.get_server_is_busy().reason
            );
        }
    }

    // End-to-end: drive `end-point-memory-quota` through the real
    // CopConfigManager (the one Endpoint hands out), then exercise both the
    // admit-and-release and the reject paths. Guards the full online-config
    // wiring plus the OwnedAllocated drop contract (in_use must return to 0
    // after every request, on either path).
    #[test]
    fn test_memory_quota_via_online_config() {
        use std::collections::HashMap;

        use online_config::{ConfigChange, ConfigValue};

        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let make_req = || {
            let handler_builder = Box::new(|_, _: &_| {
                Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed())
            });
            ParseCopRequestResult::default_for_test(handler_builder)
        };

        // Default quota admits the request and releases it on completion.
        let resp = block_on(copr.handle_unary_request(make_req())).unwrap();
        assert!(!resp.has_region_error(), "{:?}", resp);
        assert_eq!(
            copr.memory_quota.in_use(),
            0,
            "OwnedAllocated must release bytes on success"
        );

        // Drive a 1-byte quota through the online-config dispatch path.
        let mut change: ConfigChange = HashMap::new();
        change.insert("end_point_memory_quota".to_owned(), ConfigValue::Size(1));
        let mut cfg_mgr = copr.config_manager();
        cfg_mgr.dispatch(change).unwrap();
        assert_eq!(copr.memory_quota.capacity(), 1);

        // Rejection path: `ServerIsBusy` with "exceeding memory quota".
        let res = block_on(copr.handle_unary_request(make_req()));
        let resp = make_error_response(res.unwrap_err());
        assert_eq!(resp.get_data().len(), 0);
        let region_err = resp.get_region_error();
        assert!(
            region_err
                .get_server_is_busy()
                .reason
                .contains("exceeding memory quota"),
            "{:?}",
            region_err.get_server_is_busy().reason
        );
        assert_eq!(
            copr.memory_quota.in_use(),
            0,
            "rejected admission must not leave bytes accounted"
        );

        // Raising the cap via the same online-config path resumes traffic.
        let mut change: ConfigChange = HashMap::new();
        change.insert(
            "end_point_memory_quota".to_owned(),
            ConfigValue::Size(tikv_util::config::ReadableSize::mb(64).0),
        );
        cfg_mgr.dispatch(change).unwrap();
        assert_eq!(
            copr.memory_quota.capacity(),
            tikv_util::config::ReadableSize::mb(64).0 as usize
        );
        let resp = block_on(copr.handle_unary_request(make_req())).unwrap();
        assert!(!resp.has_region_error(), "{:?}", resp);
        assert_eq!(copr.memory_quota.in_use(), 0);
    }

    #[test]
    fn test_memory_quota_counts_remote_dispatch_precharge() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );

        let req_ctx = ReqContext::default_for_test();
        copr.memory_quota
            .set_capacity(ReadableSize::mb(1).0 as usize);

        let handler_builder =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed()));
        let resp = block_on(copr.handle_unary_request(ParseCopRequestResult {
            req_tag: ReqTag::test,
            req_ctx: req_ctx.clone(),
            remote_dispatch_precharge_bytes: 0,
            handler_builder,
        }))
        .unwrap();
        assert!(resp.get_other_error().is_empty(), "{:?}", resp);
        assert!(!resp.has_region_error(), "{:?}", resp);

        let executed = Arc::new(AtomicBool::new(false));
        let executed_for_builder = Arc::clone(&executed);
        let handler_builder = Box::new(move |_, _: &_| {
            executed_for_builder.store(true, Ordering::SeqCst);
            Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed())
        });
        let res = block_on(copr.handle_unary_request(ParseCopRequestResult {
            req_tag: ReqTag::test,
            req_ctx,
            remote_dispatch_precharge_bytes: ReadableSize::mb(8).0 as usize,
            handler_builder,
        }));
        assert!(res.is_err(), "{:?}", res);
        assert!(
            matches!(res, Err(Error::MemoryQuotaExceeded)),
            "expected MemoryQuotaExceeded, got {:?}",
            res
        );
        assert!(
            !executed.load(Ordering::SeqCst),
            "handler must not execute after precharge quota rejection"
        );
        assert_eq!(copr.memory_quota.in_use(), 0);
    }

    // Admission rejection on the stream path. `test_memory_quota` only covers
    // the unary path, so a regression in `handle_stream_request`'s
    // `read_pool_spawn_with_memory_quota_check` call would otherwise slip
    // through.
    #[test]
    fn test_memory_quota_stream_path() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<BTreeEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(SecurityManager::default()),
        );
        copr.memory_quota.set_capacity(1);

        let handler_builder = Box::new(|_, _: &_| {
            Ok(StreamFixture::new(vec![Ok(coppb::Response::default())]).into_boxed())
        });
        let r = ParseCopRequestResult::default_for_test(handler_builder);
        let res = copr.handle_stream_request(r);
        assert!(
            matches!(res, Err(Error::MemoryQuotaExceeded)),
            "stream admission should reject with MemoryQuotaExceeded, got {:?}",
            res.err()
        );
        assert_eq!(copr.memory_quota.in_use(), 0);
    }

    #[test]
    fn test_make_error_batch_response_cpu_throttled() {
        let msg = "[CPU throttle] Low priority DAG global CPU quota exhausted";
        let mut resp = coppb::StoreBatchTaskResponse::new();
        make_error_batch_response(&mut resp, Error::CpuThrottled(msg.to_string()));

        let region_err = resp.get_region_error();
        assert!(region_err.has_server_is_busy());
        assert!(
            region_err.get_server_is_busy().reason.contains(msg),
            "reason should contain original CPU throttle info, got: {}",
            region_err.get_server_is_busy().reason
        );
        assert!(
            region_err.get_message().contains(msg),
            "message should contain original CPU throttle info, got: {}",
            region_err.get_message()
        );
    }

    #[test]
    fn test_store_batch_request_uses_child_buckets_version() {
        let mut req = coppb::Request::default();
        req.mut_context().set_buckets_version(7);

        let mut task = coppb::StoreBatchTask::new();
        task.set_task_id(42);
        task.set_buckets_version(99);

        let (child_req, task_id) =
            Endpoint::<BTreeEngine>::make_store_batch_request(&req, &mut task);
        assert_eq!(task_id, 42);
        assert_eq!(child_req.get_context().get_buckets_version(), 99);
    }

    #[test]
    fn test_store_batch_request_keeps_parent_buckets_version_when_child_zero() {
        let mut req = coppb::Request::default();
        req.mut_context().set_buckets_version(7);

        let mut task = coppb::StoreBatchTask::new();
        task.set_task_id(42);

        let (child_req, task_id) =
            Endpoint::<BTreeEngine>::make_store_batch_request(&req, &mut task);
        assert_eq!(task_id, 42);
        assert_eq!(child_req.get_context().get_buckets_version(), 7);
    }
<<<<<<< HEAD
=======

    #[derive(Clone, Default)]
    struct TestResourceCollector {
        records: Arc<Mutex<HashMap<resource_metering::TagInfos, RawRecord>>>,
    }

    impl Collector for TestResourceCollector {
        fn collect(&self, records: Arc<RawRecords>) {
            let mut collected = self.records.lock().unwrap();
            for (tag, record) in &records.records {
                collected
                    .entry(tag.as_ref().clone())
                    .or_default()
                    .merge(record);
            }
        }
    }

    impl TestResourceCollector {
        fn records(&self, attachment: &[u8]) -> Vec<(resource_metering::TagInfos, RawRecord)> {
            self.records
                .lock()
                .unwrap()
                .iter()
                .filter(|(tag, _)| tag.extra_attachment().as_slice() == attachment)
                .map(|(tag, record)| (tag.clone(), *record))
                .collect()
        }

        fn record(&self, attachment: &[u8]) -> RawRecord {
            let mut total = RawRecord::default();
            for (_, record) in self.records(attachment) {
                total.merge(&record);
            }
            total
        }
    }

    fn remote_analyze_batch_test_endpoint(worker_addr: String) -> Endpoint<TestKvEngine> {
        let engine = TestKvEngine::new().unwrap();
        let mut endpoint = build_db9_test_endpoint(engine);
        endpoint.set_remote_url(Arc::new(VersionTrack::new(KvEngineConfig {
            remote_worker_addr: worker_addr,
            ..KvEngineConfig::default()
        })));
        endpoint
    }

    fn remote_analyze_batch_test_request() -> coppb::Request {
        let mut analyze = AnalyzeReq::default();
        analyze.set_tp(AnalyzeType::TypeFullSampling);
        let mut request = coppb::Request::default();
        request.set_tp(REQ_TYPE_ANALYZE);
        request.set_data(analyze.write_to_bytes().unwrap());
        request.set_allow_batch_task_data_merge(true);
        request.set_execute_batch_tasks_serially(true);
        let mut task = coppb::StoreBatchTask::default();
        task.set_task_id(7);
        request.mut_tasks().push(task);
        request
    }

    #[test]
    fn test_remote_analyze_batch_endpoint_sends_v2_and_forwards_response() {
        let (_, registration, resource_tag_factory, meter_worker) = init_recorder(10, true, true);
        let _meter_cleanup = tikv_util::DeferContext::new(move || {
            meter_worker.stop_worker();
        });
        let records = TestResourceCollector::default();
        let _collector = registration.register(Box::new(records.clone()), false);
        const RESOURCE_TAG: &[u8] = b"remote-analyze-v2";
        const FALLBACK_RESOURCE_TAG: &[u8] = b"remote-analyze-v1-fallback";
        const WARMUP_TAG: &[u8] = b"remote-analyze-v2-warmup";
        // Observe one harvested warm-up record instead of sleeping, so the
        // recorder is known to be live before the request under test. The
        // guard stays attached until then: a thread's summary switch is only
        // turned on by the recorder's first harvest, a guard dropped before
        // that discards its record, and an attached record is harvested
        // regardless of the switch.
        let mut warmup = kvrpcpb::Context::default();
        warmup.set_resource_group_tag(WARMUP_TAG.to_vec());
        let warmup_guard = resource_tag_factory.new_tag(&warmup).attach();
        record_network_out_bytes(1);
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while records.record(WARMUP_TAG).network_out_bytes != 1 {
            assert!(std::time::Instant::now() < deadline, "recorder warm-up");
            thread::sleep(Duration::from_millis(10));
        }
        drop(warmup_guard);

        let mut expected = coppb::Response::default();
        expected.set_data(vec![1, 2, 3]);
        let mut child = coppb::StoreBatchTaskResponse::default();
        child.set_task_id(7);
        child.set_data_merged_into_response(true);
        expected.mut_batch_responses().push(child);
        let mut unary_response = coppb::Response::default();
        unary_response.set_data(vec![9]);
        let worker = ScriptedWorker::start(
            vec![
                (http::StatusCode::OK, expected.write_to_bytes().unwrap()),
                (http::StatusCode::NOT_FOUND, b"unsupported".to_vec()),
            ],
            vec![(
                http::StatusCode::OK,
                unary_response.write_to_bytes().unwrap(),
            )],
        );
        let mut endpoint = remote_analyze_batch_test_endpoint(worker.url.clone());
        endpoint.resource_tag_factory = resource_tag_factory;
        // The batch records its network bytes on the remote runtime, so run
        // that runtime on this thread, which the warm-up switched on.
        let remote_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let remote_ctx = endpoint.remote_ctx.take().unwrap();
        endpoint.remote_ctx = Some(RemoteContext::new(
            remote_ctx.kvengine_config.clone(),
            Arc::clone(&endpoint.security_mgr),
            remote_runtime.handle().clone(),
            None,
            endpoint.status_addr.clone(),
        ));
        let mut request = remote_analyze_batch_test_request();
        request
            .mut_context()
            .set_resource_group_tag(RESOURCE_TAG.to_vec());
        let expected_network_in_bytes = {
            let mut top_request = request.clone();
            top_request.take_tasks();
            top_request.compute_size() as u64
        };

        let v2_batches = COPR_REMOTE_ANALYZE_BATCH_TOTAL.with_label_values(&["v2", ""]);
        let v2_batches_before = v2_batches.get();
        let response =
            remote_runtime.block_on(endpoint.parse_and_handle_unary_request(request.clone(), None));
        assert_eq!(response.get_data(), expected.get_data());
        assert!(response.get_batch_responses()[0].get_data_merged_into_response());
        // Another test also sends V2 and may run concurrently.
        assert!(v2_batches.get() > v2_batches_before);
        let bodies = worker.bodies("/coprocessor/batch");
        let decoded = decode_remote_analyze_batch(&bodies[0]).unwrap();
        assert!(decoded.execute_serially);
        assert_eq!(
            decoded
                .children
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>(),
            vec![7]
        );
        for body in
            std::iter::once(decoded.top).chain(decoded.children.iter().map(|(_, body)| *body))
        {
            let (request, ..) = decode_remote_cop_request(body).unwrap();
            let mut request_pb = coppb::Request::default();
            request_pb.merge_from_bytes(request).unwrap();
            assert!(request_pb.get_tasks().is_empty());
        }

        // The decoded outbound bytes are recorded in the outer V2 scope under
        // the top request's tag; the recorder harvests on its own schedule.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let record = records.record(RESOURCE_TAG);
            if record.network_out_bytes == 3 {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "{:?}", record);
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            records.record(RESOURCE_TAG).network_in_bytes,
            expected_network_in_bytes
        );

        // With no budget left, every task fails before the batch is sent, and
        // the request returns the error.
        let mut exhausted = remote_analyze_batch_test_endpoint(worker.url.clone());
        exhausted.max_handle_duration = Duration::ZERO;
        let unprepared =
            COPR_REMOTE_ANALYZE_BATCH_TOTAL.with_label_values(&["v1", "task_not_prepared"]);
        let unprepared_before = unprepared.get();
        let response = block_on(exhausted.parse_and_handle_unary_request(request, None));
        assert!(!response.get_other_error().is_empty() || response.has_region_error());
        assert_eq!(unprepared.get(), unprepared_before + 1);

        // V1 fallback must not account again for ingress owned by V2 routing.
        let mut fallback_request = remote_analyze_batch_test_request();
        fallback_request
            .mut_context()
            .set_resource_group_tag(FALLBACK_RESOURCE_TAG.to_vec());
        let expected_fallback_network_in_bytes = {
            let mut top_request = fallback_request.clone();
            top_request.take_tasks();
            top_request.compute_size() as u64
        };
        drop(
            remote_runtime
                .block_on(endpoint.parse_and_handle_unary_request(fallback_request, None)),
        );

        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let record = records.record(FALLBACK_RESOURCE_TAG);
            if record.network_out_bytes == 2 {
                assert_eq!(record.network_in_bytes, expected_fallback_network_in_bytes);
                break;
            }
            assert!(std::time::Instant::now() < deadline, "{:?}", record);
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn test_remote_analyze_batch_completes_when_polled_by_its_waker() {
        let mut merged = coppb::Response::default();
        merged.set_data(vec![1]);
        let mut child = coppb::StoreBatchTaskResponse::default();
        child.set_task_id(7);
        child.set_data_merged_into_response(true);
        merged.mut_batch_responses().push(child);
        let worker = ScriptedWorker::start(
            vec![(http::StatusCode::OK, merged.write_to_bytes().unwrap())],
            vec![],
        );
        let endpoint = remote_analyze_batch_test_endpoint(worker.url.clone());
        let response =
            endpoint.parse_and_handle_unary_request(remote_analyze_batch_test_request(), None);

        // Like gRPC batch commands, poll on the waking thread, which can be a
        // read-pool thread with a task's tag attached.
        let (tx, rx) = std::sync::mpsc::channel();
        tikv_util::future::poll_future_notify(async move {
            tx.send(response.await).unwrap();
        });
        let response = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(response.get_data(), &[1]);
    }

    #[test]
    fn test_remote_analyze_batch_downgrade_falls_back_to_v1() {
        let fallbacks = COPR_REMOTE_ANALYZE_BATCH_TOTAL.with_label_values(&["v1", "unsupported"]);
        for status in [
            http::StatusCode::NOT_FOUND,
            http::StatusCode::UNPROCESSABLE_ENTITY,
        ] {
            let fallbacks_before = fallbacks.get();
            let mut unary_response = coppb::Response::default();
            unary_response.set_data(vec![9]);
            let worker = ScriptedWorker::start(
                vec![(status, b"unsupported".to_vec())],
                vec![(
                    http::StatusCode::OK,
                    unary_response.write_to_bytes().unwrap(),
                )],
            );
            let endpoint = remote_analyze_batch_test_endpoint(worker.url.clone());
            let request = remote_analyze_batch_test_request();

            let response = block_on(endpoint.parse_and_handle_unary_request(request, None));
            assert_eq!(response.get_data(), &[9], "{status}");
            assert_eq!(
                response.get_batch_responses()[0].get_data(),
                &[9],
                "{status}"
            );
            assert_eq!(worker.bodies("/coprocessor/batch").len(), 1, "{status}");
            assert_eq!(worker.bodies("/coprocessor").len(), 2, "{status}");
            // Another test also falls back on 404 and may run concurrently.
            assert!(fallbacks.get() > fallbacks_before, "{}", status);
        }
    }

    #[test]
    fn test_remote_analyze_batch_keeps_selected_worker_through_fallback() {
        let mut response = coppb::Response::default();
        response.set_data(vec![9]);
        let worker = ScriptedWorker::start(
            vec![(http::StatusCode::NOT_FOUND, b"unsupported".to_vec())],
            vec![(http::StatusCode::OK, response.write_to_bytes().unwrap())],
        );
        response.set_data(vec![10]);
        let mut batch_response = response.clone();
        let mut child = coppb::StoreBatchTaskResponse::default();
        child.set_task_id(7);
        child.set_data_merged_into_response(true);
        batch_response.mut_batch_responses().push(child);
        let replacement = ScriptedWorker::start(
            vec![(
                http::StatusCode::OK,
                batch_response.write_to_bytes().unwrap(),
            )],
            vec![(http::StatusCode::OK, response.write_to_bytes().unwrap())],
        );
        let engine = TestKvEngine::new().unwrap();
        let mut endpoint = build_db9_test_endpoint(engine);
        let config = Arc::new(VersionTrack::new(KvEngineConfig {
            remote_worker_addr: worker.url.clone(),
            remote_coprocessor_addr: replacement.url.clone(),
            remote_coprocessor_min_blocks_size: usize::MAX,
            ..KvEngineConfig::default()
        }));
        endpoint.set_remote_url(config.clone());

        let batch =
            endpoint.parse_and_handle_unary_request(remote_analyze_batch_test_request(), None);
        config
            .update(|cfg| {
                cfg.remote_worker_addr.clone_from(&replacement.url);
                Ok::<_, ()>(())
            })
            .unwrap();
        let response = block_on(batch);
        assert_eq!(response.get_data(), &[9]);
        assert_eq!(response.get_batch_responses()[0].get_task_id(), 7);
        assert_eq!(response.get_batch_responses()[0].get_data(), &[9]);
        assert_eq!(worker.bodies("/coprocessor/batch").len(), 1);
        assert_eq!(worker.bodies("/coprocessor").len(), 2);
        assert!(replacement.bodies("/coprocessor/batch").is_empty());
        assert!(replacement.bodies("/coprocessor").is_empty());

        let mut next = remote_analyze_batch_test_request();
        next.take_tasks();
        assert_eq!(
            block_on(endpoint.parse_and_handle_unary_request(next, None)).get_data(),
            &[10],
        );

        config
            .update(|cfg| {
                cfg.remote_worker_addr.clear();
                Ok::<_, ()>(())
            })
            .unwrap();
        let response = block_on(
            endpoint.parse_and_handle_unary_request(remote_analyze_batch_test_request(), None),
        );
        assert_eq!(response.get_data(), &[10]);
        assert_eq!(response.get_batch_responses()[0].get_task_id(), 7);
        assert!(response.get_batch_responses()[0].get_data_merged_into_response());
        assert_eq!(replacement.bodies("/coprocessor/batch").len(), 1);
        assert_eq!(replacement.bodies("/coprocessor").len(), 1);
    }

    #[test]
    fn test_remote_checksum_keeps_selected_worker_for_retry() {
        let mut response = coppb::Response::default();
        response.set_data(vec![9]);
        let dedicated = ScriptedWorker::start(
            vec![],
            vec![
                (http::StatusCode::SERVICE_UNAVAILABLE, b"busy".to_vec()),
                (http::StatusCode::OK, response.write_to_bytes().unwrap()),
            ],
        );
        response.set_data(vec![10]);
        let ordinary = ScriptedWorker::start(
            vec![],
            vec![(http::StatusCode::OK, response.write_to_bytes().unwrap())],
        );
        let mut endpoint = build_db9_test_endpoint(TestKvEngine::new().unwrap());
        let config = Arc::new(VersionTrack::new(KvEngineConfig {
            remote_worker_addr: dedicated.url.clone(),
            remote_coprocessor_addr: ordinary.url.clone(),
            remote_coprocessor_min_blocks_size: usize::MAX,
            ..KvEngineConfig::default()
        }));
        endpoint.set_remote_url(config.clone());
        let mut request = coppb::Request::default();
        request.set_tp(REQ_TYPE_CHECKSUM);
        request.set_data(ChecksumRequest::default().write_to_bytes().unwrap());
        let in_flight = endpoint.parse_and_handle_unary_request(request.clone(), None);
        config
            .update(|cfg| {
                cfg.remote_worker_addr.clear();
                Ok::<_, ()>(())
            })
            .unwrap();

        assert_eq!(block_on(in_flight).get_data(), &[9]);
        assert_eq!(dedicated.bodies("/coprocessor").len(), 2);
        assert!(ordinary.bodies("/coprocessor").is_empty());
        let next = block_on(endpoint.parse_and_handle_unary_request(request, None));
        assert_eq!(next.get_data(), &[10]);
        assert_eq!(ordinary.bodies("/coprocessor").len(), 1);
    }

    #[test]
    fn test_remote_analyze_batch_service_failure_does_not_fallback() {
        let worker = ScriptedWorker::start(
            vec![(
                http::StatusCode::SERVICE_UNAVAILABLE,
                b"worker failed".to_vec(),
            )],
            vec![],
        );
        let endpoint = remote_analyze_batch_test_endpoint(worker.url.clone());
        let mut request = remote_analyze_batch_test_request();
        request.mut_context().set_max_execution_duration_ms(50);

        let response = block_on(endpoint.parse_and_handle_unary_request(request, None));
        assert!(!response.get_other_error().is_empty() || response.has_region_error());
        assert_eq!(worker.bodies("/coprocessor").len(), 0);
    }

    #[test]
    fn test_remote_analyze_without_batch_tasks_sends_v1() {
        let mut unary_response = coppb::Response::default();
        unary_response.set_data(vec![9]);
        let worker = ScriptedWorker::start(
            vec![],
            vec![(
                http::StatusCode::OK,
                unary_response.write_to_bytes().unwrap(),
            )],
        );
        let endpoint = remote_analyze_batch_test_endpoint(worker.url.clone());
        let mut request = remote_analyze_batch_test_request();
        request.take_tasks();

        let response = block_on(endpoint.parse_and_handle_unary_request(request, None));
        assert_eq!(response.get_data(), &[9]);
    }

    #[test]
    fn test_remote_analyze_v1_not_found_is_an_error() {
        // A decodable body shows that the status, not the body, makes this an
        // error.
        let mut decodable = coppb::Response::default();
        decodable.set_data(vec![9]);
        let worker = ScriptedWorker::start(
            vec![],
            vec![(
                http::StatusCode::NOT_FOUND,
                decodable.write_to_bytes().unwrap(),
            )],
        );
        let endpoint = remote_analyze_batch_test_endpoint(worker.url.clone());
        let mut request = remote_analyze_batch_test_request();
        request.take_tasks();

        let response = block_on(endpoint.parse_and_handle_unary_request(request, None));
        assert!(!response.get_other_error().is_empty());
        assert_eq!(worker.bodies("/coprocessor").len(), 1);
    }

    #[test]
    fn test_cop_read_cpu_tag_classifies_user_read_spans() {
        let mut context = kvrpcpb::Context::default();
        context.set_region_id(11);
        context.set_resource_group_tag(b"rg-cop".to_vec());
        let req_ctx = crate::coprocessor::tests::req_ctx(context, &[(b"a", b"z")], false);
        let baseline = TagInfos::from_rpc_context(&req_ctx.context);
        for (req_tag, enabled) in [(ReqTag::select, false), (ReqTag::analyze_table, true)] {
            assert_eq!(new_cop_resource_tag(&req_ctx, req_tag, enabled), baseline);
        }
        let enabled = new_cop_resource_tag(&req_ctx, ReqTag::select, true);
        assert_eq!(
            enabled.read_cpu_tag(),
            &ReadCpuTag::Span(b"a".as_slice().into(), b"z".as_slice().into())
        );
        for (bounds, expected) in [
            (
                &[(b"k".as_slice(), b"k\0".as_slice())][..],
                ReadCpuTag::Point,
            ),
            (
                &[(b"k".as_slice(), b"k\0".as_slice()); 2][..],
                ReadCpuTag::Span(b"k".as_slice().into(), b"k\0".as_slice().into()),
            ),
            (
                &[(b"".as_slice(), b"".as_slice())][..],
                ReadCpuTag::Span(Box::new([]), Box::new([])),
            ),
            (
                &[(b"m", b"n"), (b"a", b"b"), (b"x", b"")],
                ReadCpuTag::Span(b"a".as_slice().into(), Box::new([])),
            ),
            (&[][..], ReadCpuTag::Excluded),
        ] {
            let req_ctx =
                crate::coprocessor::tests::req_ctx(req_ctx.context.clone(), bounds, false);
            assert_eq!(
                new_cop_resource_tag(&req_ctx, ReqTag::select, true).read_cpu_tag(),
                &expected
            );
        }
    }

    #[test]
    fn test_cop_read_cpu_tag_gates_prefix_next_on_integer_handle_table_scan() {
        let endpoint = build_db9_test_endpoint_with_config(
            TestEngineBuilder::new().build().unwrap(),
            Config::default(),
            ConcurrencyManager::new(1.into()),
            None,
        );
        let row_42 = table::encode_row_key(1, 42);
        let row_43 = table::encode_row_key(1, 43);
        let row_44 = table::encode_row_key(1, 44);
        let keyspace_prefix = ApiV2::get_txn_keyspace_prefix(7);
        let scoped_row_42 = [keyspace_prefix.as_slice(), &row_42].concat();
        let scoped_row_43 = [keyspace_prefix.as_slice(), &row_43].concat();

        let mut decimal = vec![DECIMAL_FLAG];
        decimal
            .write_decimal(&Decimal::from(1_234_567_890_i64), 10, 0)
            .unwrap()
            .unwrap();
        let common_handle_prefix = table::encode_common_handle_row_key(1, &decimal);
        assert_eq!(common_handle_prefix.len(), RECORD_ROW_KEY_LEN);
        let mut common_handle_end = common_handle_prefix.clone();
        convert_to_prefix_next(&mut common_handle_end);

        let mut table_scan = Executor::default();
        table_scan.set_tp(ExecType::TypeTableScan);
        table_scan.mut_tbl_scan().set_table_id(1);
        let mut common_handle_scan = table_scan.clone();
        common_handle_scan
            .mut_tbl_scan()
            .set_primary_column_ids(vec![1, 2]);
        let mut index_scan = Executor::default();
        index_scan.set_tp(ExecType::TypeIndexScan);
        index_scan.mut_idx_scan().set_table_id(1);

        for (scan, api_version, start, end, expected_point) in [
            (&table_scan, ApiVersion::V1, &row_42, &row_43, true),
            (
                &table_scan,
                ApiVersion::V2,
                &scoped_row_42,
                &scoped_row_43,
                true,
            ),
            (
                &common_handle_scan,
                ApiVersion::V1,
                &common_handle_prefix,
                &common_handle_end,
                false,
            ),
            (&index_scan, ApiVersion::V1, &row_42, &row_43, false),
            (&table_scan, ApiVersion::V1, &row_42, &row_44, false),
        ] {
            let mut dag = DagRequest::default();
            dag.mut_executors().push(scan.clone());
            let mut request = coppb::Request::default();
            request.set_tp(REQ_TYPE_DAG);
            request.set_start_ts(10);
            request.set_data(dag.write_to_bytes().unwrap());
            request.mut_context().set_api_version(api_version);
            let mut range = coppb::KeyRange::default();
            range.set_start(start.clone());
            range.set_end(end.clone());
            request.mut_ranges().push(range);

            let parsed = endpoint
                .parse_request_and_check_memory_locks(
                    request,
                    None,
                    CopRequestMode::Unary,
                    u64::MAX,
                    None,
                )
                .unwrap();
            let expected = if expected_point {
                ReadCpuTag::Point
            } else {
                ReadCpuTag::Span(start.as_slice().into(), end.as_slice().into())
            };
            assert_eq!(
                new_cop_resource_tag(&parsed.req_ctx, parsed.req_tag, true).read_cpu_tag(),
                &expected
            );
        }
    }
>>>>>>> 424ac4e5c5 (coprocessor: fall back to the coprocessor worker for ANALYZE and CHECKSUM (#7357))
}
