// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    fmt::Display,
    future::Future,
    iter::FromIterator,
    marker::PhantomData,
    ops::Deref,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use ::tracker::{
    GLOBAL_TRACKERS, RequestInfo, RequestType, TrackedFuture, TrackerToken,
    clear_tls_tracker_token, get_tls_tracker_token, set_tls_tracker_token, with_tls_tracker,
};
use anyhow::anyhow;
use api_version::{KvFormat, dispatch_api_version};
use async_stream::try_stream;
use concurrency_manager::ConcurrencyManager;
use futures::{channel::mpsc, prelude::*};
use futures_util::future::try_join_all;
use kvengine::{
    SnapAccess,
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
    Metric, ReadLimiter, Resource, ResourceController, ResourceEvent, ResourcePublisher, Scope,
    Severity,
};
use resource_metering::{FutureExt, ResourceTagFactory, StreamExt};
use security::SecurityManager;
use tidb_query_common::{
    error::StorageError,
    execute_stats::ExecSummary,
    storage::{FindRegionResult, RegionStorageAccessor, Result as StorageResult},
};
use tikv_alloc::trace::MemoryTraceGuard;
use tikv_kv::{ExtraRegionOverride, SnapshotExt};
use tikv_util::{
    codec::bytes::encode_bytes, deadline::set_deadline_exceeded_busy_error,
    quota_limiter::QuotaLimiter, store::find_peer, sys::SysQuota, time::Instant,
};
use tipb::{AnalyzeReq, AnalyzeType, ChecksumRequest, ChecksumScanOn, DagRequest, ExecType};
use tokio::sync::Semaphore;
use txn_types::Lock;

use crate::{
    coprocessor::{
        Error,
        cache::CachedRequestHandler,
        config_manager::CopConfigManager,
        interceptors::*,
        metrics::*,
        remote_dispatcher::{
            RemoteContext, RemoteRequest, try_remote_dag_handler, try_remote_db9_handler,
        },
        scan_limiter::{ScanLimiterRef, ScanRateLimiter},
        tracker::Tracker,
        *,
    },
    read_pool::ReadPoolHandle,
    server::Config,
    storage::{
        self, Engine, Snapshot,
        kv::{self, SnapContext, with_tls_engine},
        mvcc::Error as MvccError,
        need_check_locks, need_check_locks_in_replica_read,
        txn::CloudStore,
    },
};

/// Requests that need time of less than `LIGHT_TASK_THRESHOLD` is considered as
/// light ones, which means they don't need a permit from the semaphore before
/// execution.
const LIGHT_TASK_THRESHOLD: Duration = Duration::from_millis(5);

/// Coprocessor runs on the cop-worker is much cheaper than on the tikv-server.
/// Modify the size to reduce RU consumption.
const SIZE_DISCOUNT_PERCENT: usize = 50;

fn db9_req_tag_from_scan_kind(scan_kind: kvproto::db9_coprocessor::Db9ScanKind) -> ReqTag {
    if matches!(
        scan_kind,
        kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindIndex
            | kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindIndexRange
            | kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindIndexBoundedRange
            | kvproto::db9_coprocessor::Db9ScanKind::Db9ScanKindInList
    ) {
        ReqTag::db9_index
    } else {
        ReqTag::db9_select
    }
}

/// A pool to build and run Coprocessor request handlers.
#[derive(Clone)]
pub struct Endpoint<E: Engine> {
    /// The thread pool to run Coprocessor requests.
    read_pool: ReadPoolHandle,

    /// The concurrency limiter of the coprocessor.
    semaphore: Option<Arc<Semaphore>>,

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

    quota_limiter: Arc<QuotaLimiter>,

    remote_ctx: Option<RemoteContext>,

    remote_pool: Option<Arc<tokio::runtime::Runtime>>,

    pub overload_protector: Option<OverloadProtector>,

    security_mgr: Arc<SecurityManager>,

    pub resource_publisher: Option<Arc<dyn ResourcePublisher>>,
    pub resource_controller: Option<ResourceController>,
    pub read_limiter: Option<ReadLimiter>,

    status_addr: String,
}

/// The result of parsing a Coprocessor request.
pub struct ParseCopRequestResult<Snap> {
    req_tag: ReqTag,
    req_ctx: ReqContext,
    handler_builder: RequestHandlerBuilder<Snap>,
}

impl<Snap> ParseCopRequestResult<Snap> {
    #[cfg(test)]
    pub fn default_for_test(handler_builder: RequestHandlerBuilder<Snap>) -> Self {
        Self {
            req_tag: ReqTag::test,
            req_ctx: ReqContext::default_for_test(),
            handler_builder,
        }
    }
}

impl<E: Engine> tikv_util::AssertSend for Endpoint<E> {}

impl<E: Engine> Endpoint<E> {
    pub fn new(
        cfg: &Config,
        read_pool: ReadPoolHandle,
        concurrency_manager: ConcurrencyManager,
        region_info_accessor: Option<RegionInfoAccessor>,
        resource_tag_factory: ResourceTagFactory,
        quota_limiter: Arc<QuotaLimiter>,
        overload_protector: Option<OverloadProtector>,
        security_mgr: Arc<SecurityManager>,
    ) -> Self {
        // FIXME: When yatp is used, we need to limit coprocessor requests in progress
        // to avoid using too much memory. However, if there are a number of large
        // requests, small requests will still be blocked. This needs to be improved.
        let semaphore = match &read_pool {
            ReadPoolHandle::Yatp { .. } => {
                Some(Arc::new(Semaphore::new(cfg.end_point_max_concurrency)))
            }
            _ => None,
        };
        let status_addr = if cfg.advertise_status_addr.is_empty() {
            cfg.status_addr.clone()
        } else {
            cfg.advertise_status_addr.clone()
        };
        Self {
            read_pool,
            semaphore,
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
            quota_limiter,
            remote_ctx: None,
            remote_pool: None,
            overload_protector,
            security_mgr,
            resource_publisher: None,
            resource_controller: None,
            read_limiter: None,
            status_addr,
            max_resp_size: Arc::new(AtomicU64::new(cfg.cop_max_resp_size.0)),
        }
    }

    pub fn config_manager(&self) -> Box<dyn ConfigManager> {
        Box::new(CopConfigManager::new(self.max_resp_size.clone()))
    }

    pub fn set_remote_url(
        &mut self,
        remote_worker_url: String,
        remote_cop_url: String,
        remote_cop_min_blocks_size: usize,
        remote_cop_num_ranges: usize,
        remote_cop_min_process_duration: Duration,
    ) {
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
        self.remote_ctx = RemoteContext::new(
            remote_worker_url,
            remote_cop_url,
            remote_cop_min_blocks_size,
            remote_cop_num_ranges,
            remote_cop_min_process_duration,
            self.security_mgr.clone(),
            pool.handle().clone(),
            self.status_addr.clone(),
        );
        self.remote_pool = Some(pool);
    }

    pub fn set_resource_controller(&mut self, mut controller: ResourceController) {
        self.resource_publisher = Some(controller.publisher());
        self.read_limiter = controller.get_read_limiter();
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
        max_resp_size: u64,
    ) -> Result<ParseCopRequestResult<E::Snap>> {
        let api_version = req.get_context().get_api_version();
        dispatch_api_version!(api_version, {
            self.parse_request_and_check_memory_locks_impl::<API>(
                req,
                peer,
                is_streaming,
                max_resp_size,
            )
        })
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
        max_resp_size: u64,
    ) -> Result<ParseCopRequestResult<E::Snap>> {
        fail_point!("coprocessor_parse_request", |_| Err(box_err!(
            "unsupported tp (failpoint)"
        )));
        let cop_req = if self.remote_ctx.is_some()
            && (req.get_tp() == REQ_TYPE_ANALYZE || req.get_tp() == REQ_TYPE_CHECKSUM)
        {
            req.write_to_bytes().unwrap()
        } else {
            Vec::default()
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
                let lazy_remote_pattern = self
                    .remote_ctx
                    .as_ref()
                    .and_then(|ctx| ctx.extract(context.keyspace_id, &ranges, &dag));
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
                let quota_limiter = self.quota_limiter.clone();
                let remote_ctx = self.remote_ctx.clone();
                let region_info_accessor = self.region_info_accessor.clone();
                let concurrency_manager = self.concurrency_manager.clone();
                builder = Box::new(move |snap, req_ctx| {
                    let paging_size = match req.get_paging_size() {
                        0 => None,
                        i => Some(i),
                    };
                    if let Some(handler) = try_remote_dag_handler(
                        snap.get_kvengine_snap(),
                        &dag,
                        req_ctx,
                        remote_ctx,
                        paging_size,
                    ) {
                        with_tls_tracker(|tracker| {
                            tracker.req_info.is_remote = true;
                        });
                        return Ok(handler);
                    }
                    let data_version = snap.ext().get_data_version();
                    let store = CloudStore::new(
                        snap,
                        start_ts,
                        req_ctx.bypass_locks.clone(),
                        !req_ctx.context.get_not_fill_cache(),
                    );
                    dag::DagHandlerBuilder::new(
                        dag,
                        req_ctx.ranges.clone(),
                        store,
                        ExtraSnapStoreAccessor::<E>::new(
                            req_ctx.clone(),
                            region_info_accessor,
                            concurrency_manager,
                        ),
                        req_ctx.deadline,
                        batch_row_limit,
                        req.get_is_cache_enabled(),
                        paging_size,
                        max_resp_size,
                        quota_limiter,
                    )
                    .scan_limiter(scan_limiter.clone())
                    .data_version(data_version)
                    .build::<F>()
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

                let scan_limiter = self.build_scan_limiter(&req_ctx);
                let quota_limiter = self.quota_limiter.clone();
                let remote_ctx = self.remote_ctx.clone();
                let region_info_accessor = self.region_info_accessor.clone();
                let concurrency_manager = self.concurrency_manager.clone();
                builder = Box::new(move |snap, req_ctx| {
                    if let Some(handler) =
                        try_remote_db9_handler(snap.get_kvengine_snap(), &db9, req_ctx, remote_ctx)
                    {
                        with_tls_tracker(|tracker| {
                            tracker.req_info.is_remote = true;
                        });
                        return Ok(handler);
                    }
                    let extra_storage_accessor = ExtraSnapStoreAccessor::<E>::new(
                        req_ctx.clone(),
                        region_info_accessor.clone(),
                        concurrency_manager.clone(),
                    );
                    db9::Db9DagHandler::new(
                        db9,
                        snap,
                        req_ctx,
                        max_resp_size,
                        extra_storage_accessor,
                        scan_limiter.clone(),
                        quota_limiter.clone(),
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

                let quota_limiter = self.quota_limiter.clone();
                let remote_req = RemoteRequest {
                    cop_req,
                    ..Default::default()
                };
                let remote_ctx = self.remote_ctx.clone();
                builder = Box::new(move |snap, req_ctx| {
                    statistics::analyze::AnalyzeContext::<_, F>::new(
                        analyze,
                        req_ctx.ranges.clone(),
                        start_ts,
                        snap,
                        req_ctx,
                        quota_limiter,
                        remote_ctx,
                        remote_req,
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

                let remote_req = RemoteRequest {
                    cop_req,
                    ..Default::default()
                };
                let remote_ctx = self.remote_ctx.clone();
                builder = Box::new(move |snap, req_ctx| {
                    checksum::ChecksumContext::new(
                        checksum,
                        req_ctx.ranges.clone(),
                        start_ts,
                        snap,
                        req_ctx,
                        remote_ctx,
                        remote_req,
                    )
                    .map(|h| h.into_boxed())
                });
            }
            tp => return Err(box_err!("unsupported tp {}", tp)),
        };

        Ok(ParseCopRequestResult {
            req_tag,
            req_ctx,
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
            let keyspace_id = req_ctx.context.keyspace_id;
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
        semaphore: Option<Arc<Semaphore>>,
        mut tracker: Box<Tracker<E>>,
        handler_builder: RequestHandlerBuilder<E::Snap>,
        remote_ctx: Option<RemoteContext>,
        tracker_token: TrackerToken,
        resource_publisher: Option<Arc<dyn ResourcePublisher>>,
    ) -> Result<MemoryTraceGuard<coppb::Response>> {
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
        if let Some(ref buckets) = latest_buckets
            && buckets.version > tracker.req_ctx.context.buckets_version
        {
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
        // When snapshot is retrieved, deadline may exceed.
        tracker.on_snapshot_finished();
        tracker.req_ctx.deadline.check()?;
        tracker.buckets = latest_buckets;
        let buckets_version = tracker.buckets.as_ref().map_or(0, |b| b.version);

        let mut handler = if tracker.req_ctx.cache_match_version.is_some()
            && tracker.req_ctx.cache_match_version == snapshot.ext().get_data_version()
        {
            // Build a cached request handler instead if cache version is matching.
            CachedRequestHandler::builder()(snapshot, &tracker.req_ctx)?
        } else {
            handler_builder(snapshot, &tracker.req_ctx)?
        };

        tracker.on_slow_down();

        let (mut request_type, mut is_remote) = (RequestType::Unknown, false);
        GLOBAL_TRACKERS.with_tracker(tracker_token, |tracker| {
            request_type = tracker.req_info.request_type;
            is_remote = tracker.req_info.is_remote;
        });

        tracker.on_begin_all_items();

        let deadline = tracker.req_ctx.deadline;
        let handle_request_future = check_deadline(handler.handle_request(), deadline);
        let handle_request_future = track(handle_request_future, &mut tracker);

        let deadline_res = if let Some(semaphore) = &semaphore {
            limit_concurrency(handle_request_future, semaphore, LIGHT_TASK_THRESHOLD).await
        } else {
            handle_request_future.await
        };
        let result = deadline_res.map_err(Error::from).and_then(|res| res);

        // There might be errors when handling requests. In this case, we still need its
        // execution metrics.
        let mut exec_summary = ExecSummary::default();
        handler.collect_scan_summary(&mut exec_summary);
        tracker.collect_scan_process_time(exec_summary);
        let mut storage_stats = Statistics::default();
        handler.collect_scan_statistics(&mut storage_stats);
        let total_size = storage_stats.total_size;
        let processed_time = Duration::from_nanos(exec_summary.time_processed_ns as u64);
        tracker.collect_storage_statistics(storage_stats);
        if let Some(lazy_remote_pattern) = tracker.req_ctx.lazy_remote_pattern.clone() {
            if let Some(remote_ctx) = remote_ctx {
                remote_ctx.report_lazy_remote_pattern(
                    lazy_remote_pattern,
                    total_size,
                    processed_time,
                );
            }
        }
        let (exec_details, exec_details_v2) = tracker.get_exec_details();
        tracker.on_finish_all_items();

        let mut resp = match result {
            Ok(resp) => {
                COPR_RESP_SIZE.inc_by(resp.data.len() as u64);
                resp
            }
            Err(e) => make_error_response(e).into(),
        };
        resp.set_exec_details(exec_details);
        if !resp.has_exec_details_v2() {
            resp.set_exec_details_v2(exec_details_v2);
        }
        // Fill RUV2 coprocessor-specific fields.
        let resp_bytes = resp.get_data().len() as u64;
        handler.set_ru_v2_metrics(resp.mut_exec_details_v2().mut_ru_v2(), resp_bytes);
        resp.set_latest_buckets_version(buckets_version);
        if let Some(resource_publisher) = &resource_publisher
            && !is_remote
            && matches!(request_type, RequestType::CoprocessorDag)
            && total_size > 0
        {
            resource_publisher.publish(ResourceEvent::CollectMetric(Metric {
                resource: Resource::Read {
                    bytes: total_size as u64,
                },
                scope: Scope::Region {
                    keyspace_id: tracker.req_ctx.context.keyspace_id,
                    region_id: tracker.req_ctx.context.region_id,
                },
                severity: Severity::Normal,
            }));
        }
        Ok(resp)
    }

    /// Handle a unary request and run on the read pool.
    ///
    /// Returns `Err(err)` if the read pool is full. Returns `Ok(future)` in
    /// other cases. The future inside may be an error however.
    fn handle_unary_request(
        &self,
        r: ParseCopRequestResult<E::Snap>,
    ) -> impl Future<Output = Result<MemoryTraceGuard<coppb::Response>>> {
        let req_ctx = r.req_ctx;
        let priority = req_ctx.context.get_priority();
        let task_id = req_ctx.build_task_id();
        let key_ranges = req_ctx
            .ranges
            .iter()
            .map(|key_range| (key_range.get_start().to_vec(), key_range.get_end().to_vec()))
            .collect();
        let resource_tag = self
            .resource_tag_factory
            .new_tag_with_key_ranges(&req_ctx.context, key_ranges);
        // box the tracker so that moving it is cheap.
        let tracker = Box::new(Tracker::new(req_ctx, r.req_tag, self.slow_log_threshold));

        let remote_ctx = self.remote_ctx.clone();
        let resource_enabled = self
            .resource_controller
            .as_ref()
            .map(|controller| controller.get_enabled())
            .unwrap_or_default();
        let resource_publisher = if resource_enabled {
            self.resource_publisher.clone()
        } else {
            None
        };
        let tracker_token = get_tls_tracker_token();
        let res = self
            .read_pool
            .spawn_handle(
                Self::handle_unary_request_impl(
                    self.semaphore.clone(),
                    tracker,
                    r.handler_builder,
                    remote_ctx,
                    tracker_token,
                    resource_publisher,
                )
                .in_resource_metering_tag(resource_tag),
                priority,
                task_id,
            )
            .map_err(|_| Error::MaxPendingTasksExceeded);
        TrackedFuture::new(async move { res.await? })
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
            if let Some(stats) = protector.is_overloaded(req.start_ts) {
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
        let tracker = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(RequestInfo::new(
            req.get_context(),
            RequestType::Unknown,
            req.start_ts,
        )));
        let result_of_batch = self.process_batch_tasks(&mut req, &peer);
        set_tls_tracker_token(tracker);
        let result_of_future = self
            .parse_request_and_check_memory_locks(
                req,
                peer,
                false,
                self.max_resp_size.load(Ordering::Relaxed),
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
                    res.set_batch_responses(batch_res.into());
                    GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
                        tracker.write_scan_detail(res.mut_exec_details_v2().mut_scan_detail_v2());
                    });
                    if let Some(protector) = overload_protector {
                        let stats = make_cop_task_stats(start_ts, &res);
                        protector.report_cop_task_stats(stats);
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
    ) -> impl Future<Output = Vec<coppb::StoreBatchTaskResponse>> {
        let mut batch_futs = Vec::with_capacity(req.tasks.len());
        let batch_reqs: Vec<(coppb::Request, u64)> = req
            .take_tasks()
            .iter_mut()
            .map(|task| {
                let mut new_req = req.clone();
                // Disable the coprocessor cache path for the batched tasks, the
                // coprocessor cache related fields are not passed in the "task" by now.
                new_req.is_cache_enabled = false;
                new_req.ranges = task.take_ranges();
                let new_context = new_req.mut_context();
                new_context.set_region_id(task.get_region_id());
                new_context.set_region_epoch(task.take_region_epoch());
                new_context.set_peer(task.take_peer());
                (new_req, task.get_task_id())
            })
            .collect();
        for (cur_req, task_id) in batch_reqs.into_iter() {
            let request_info = RequestInfo::new(
                cur_req.get_context(),
                RequestType::Unknown,
                cur_req.start_ts,
            );
            let mut response = coppb::StoreBatchTaskResponse::new();
            response.set_task_id(task_id);
            match self.parse_request_and_check_memory_locks(
                cur_req,
                peer.clone(),
                false,
                self.max_resp_size.load(Ordering::Relaxed),
            ) {
                Ok(r) => {
                    let cur_tracker = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(request_info));
                    set_tls_tracker_token(cur_tracker);
                    let fut = self.handle_unary_request(r);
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
                        GLOBAL_TRACKERS.remove(cur_tracker);
                        response
                    };

                    batch_futs.push(future::Either::Left(fut));
                }
                Err(e) => batch_futs.push(future::Either::Right(async move {
                    make_error_batch_response(&mut response, e);
                    response
                })),
            }
        }
        stream::FuturesOrdered::from_iter(batch_futs).collect()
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
                        COPR_RESP_SIZE.inc_by(resp.data.len() as u64);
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
        let req_ctx = r.req_ctx;
        let (tx, rx) = mpsc::channel::<Result<coppb::Response>>(self.stream_channel_size);
        let priority = req_ctx.context.get_priority();
        let key_ranges = req_ctx
            .ranges
            .iter()
            .map(|key_range| (key_range.get_start().to_vec(), key_range.get_end().to_vec()))
            .collect();
        let resource_tag = self
            .resource_tag_factory
            .new_tag_with_key_ranges(&req_ctx.context, key_ranges);
        let task_id = req_ctx.build_task_id();
        let tracker = Box::new(Tracker::new(req_ctx, r.req_tag, self.slow_log_threshold));

        self.read_pool
            .spawn(
                Self::handle_stream_request_impl(
                    self.semaphore.clone(),
                    tracker,
                    r.handler_builder,
                )
                .in_resource_metering_tag(resource_tag)
                .then(futures::future::ok::<_, mpsc::SendError>)
                .forward(tx)
                .unwrap_or_else(|e| {
                    warn!("coprocessor stream send error"; "error" => %e);
                }),
                priority,
                task_id,
            )
            .map_err(|_| Error::MaxPendingTasksExceeded)?;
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
        let result_of_stream = self
            .parse_request_and_check_memory_locks(req, peer, true, u64::MAX)
            .and_then(|r| self.handle_stream_request(r)); // Result<Stream<Resp, Error>, Error>

        futures::stream::once(futures::future::ready(result_of_stream)) // Stream<Stream<Resp, Error>, Error>
            .try_flatten() // Stream<Resp, Error>
            .or_else(|e| futures::future::ok(make_error_response(e))) // Stream<Resp, ()>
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
        let task_id = req_ctx.build_task_id();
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
                        !req_ctx.context.get_not_fill_cache(),
                    );
                    cloud_store.check_locks_in_range(&req_ctx.lower_bound, &req_ctx.upper_bound)?;
                    let mut resp = coppb::DelegateResponse::default();
                    let mem_data = snap_access.build_mem_data(&ranges, req.start_ts);
                    resp.set_mem_table_data(mem_data);
                    let (_, snapshot) = snap_access.marshal(ranges.as_slice(), true, false);
                    resp.set_snapshot(snapshot);
                    Ok(resp)
                },
                priority,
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
                        req_ctx.context.get_isolation_level(),
                    )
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

pub async fn parse_request_and_handle_remote_cop<S: 'static + Snapshot>(
    req: coppb::Request,
    peer: Option<String>,
    max_handle_duration: Duration,
    max_resp_size: u64,
    quota_limiter: Arc<QuotaLimiter>,
    snap: S,
) -> Result<MemoryTraceGuard<coppb::Response>> {
    let api_version = req.get_context().get_api_version();
    dispatch_api_version!(api_version, {
        parse_request_and_handle_remote_cop_impl::<S, API>(
            req,
            peer,
            max_handle_duration,
            max_resp_size,
            quota_limiter,
            snap,
        )
        .await
    })
}

pub async fn parse_request_and_handle_remote_cop_impl<S: 'static + Snapshot, F: KvFormat>(
    mut req: coppb::Request,
    peer: Option<String>,
    max_handle_duration: Duration,
    max_resp_size: u64,
    quota_limiter: Arc<QuotaLimiter>,
    snap: S,
) -> Result<MemoryTraceGuard<coppb::Response>> {
    struct RemoteCopTrackerGuard {
        token: TrackerToken,
    }

    impl Drop for RemoteCopTrackerGuard {
        fn drop(&mut self) {
            clear_tls_tracker_token();
            GLOBAL_TRACKERS.remove(self.token);
        }
    }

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
    let req_ctx: ReqContext;
    let mut handler = match req.get_tp() {
        REQ_TYPE_DAG => {
            let mut dag = DagRequest::default();
            box_try!(dag.merge_from_bytes(&data));
            let table_scan;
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
            req_ctx = {
                let mut inner = ReqContextInner::new(
                    context,
                    ranges,
                    max_handle_duration,
                    peer,
                    Some(is_desc_scan),
                    start_ts.into(),
                    cache_match_version,
                    None,
                );
                // FIXME: Fix the `Locked` error of async commit.
                inner.bypass_locks = TsSet::All;
                inner.into()
            };

            let data_version = snap.ext().get_data_version();
            let store = CloudStore::new(
                snap,
                start_ts,
                req_ctx.bypass_locks.clone(),
                !req_ctx.context.get_not_fill_cache(),
            );
            let paging_size = match req.get_paging_size() {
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
                req.get_is_cache_enabled(),
                paging_size,
                max_resp_size,
                quota_limiter,
            )
            .data_version(data_version)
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
                None,
                quota_limiter.clone(),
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
                cache_match_version,
                None,
            );
            Box::new(
                statistics::analyze::AnalyzeContext::<_, F>::new(
                    analyze,
                    req_ctx.ranges.clone(),
                    start_ts,
                    snap,
                    &req_ctx,
                    quota_limiter,
                    None,
                    RemoteRequest::default(),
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
                cache_match_version,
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
                )
                .unwrap(),
            )
        }
        tp => return Err(Error::Other(format!("unsupported tp {}", tp))),
    };
    let deadline = Deadline::from_now(max_handle_duration);
    // Set up a TLS tracker for the remote coprocessor request so that
    // kv_engine_cache_miss can be accumulated during execution.
    let tracker_token = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(RequestInfo::new(
        &req_ctx.context,
        RequestType::CoprocessorDag,
        start_ts,
    )));
    let _tracker_guard = RemoteCopTrackerGuard {
        token: tracker_token,
    };
    let handle_request_future = {
        set_tls_tracker_token(tracker_token);
        let future = TrackedFuture::new(check_deadline(handler.handle_request(), deadline));
        clear_tls_tracker_token();
        future
    };
    let mut resp = handle_request_future.await??;

    let mut exec_summary = ExecSummary::default();
    handler.collect_scan_summary(&mut exec_summary);
    let mut time_detail = TimeDetail::default();
    time_detail.set_process_wall_time_ms((exec_summary.time_processed_ns / 1000000) as u64);

    let mut time_detail_v2 = TimeDetailV2::default();
    time_detail_v2.set_process_wall_time_ns(exec_summary.time_processed_ns as u64);

    let mut storage_stats = Statistics::default();
    handler.collect_scan_statistics(&mut storage_stats);

    let mut detail_v2 = ScanDetailV2::default();
    // To be compatible with TiDB, we need to discount both processed_size and
    // total_size.
    // See https://github.com/tidbcloud/client-go-cse/blob/a6c924350/internal/resourcecontrol/resource_control.go#L154
    let discounted_processed_size = storage_stats.processed_size * SIZE_DISCOUNT_PERCENT / 100;
    let discounted_total_size = storage_stats.total_size * SIZE_DISCOUNT_PERCENT / 100;
    detail_v2.set_processed_versions(storage_stats.write.processed_keys as u64);
    detail_v2.set_processed_versions_size(discounted_processed_size as u64);
    detail_v2.set_total_versions(storage_stats.write.total_op_count() as u64);
    detail_v2.set_total_versions_size(discounted_total_size as u64);

    let mut exec_details_v2 = kvrpcpb::ExecDetailsV2::default();
    exec_details_v2.set_scan_detail_v2(detail_v2);
    exec_details_v2.set_time_detail(time_detail);
    exec_details_v2.set_time_detail_v2(time_detail_v2);
    // Fill RUV2 for remote coprocessor.
    handler.set_ru_v2_metrics(exec_details_v2.mut_ru_v2(), resp.get_data().len() as u64);
    write_tracker_ru_v2(tracker_token, exec_details_v2.mut_ru_v2());
    resp.set_exec_details_v2(exec_details_v2);
    Ok(resp)
}

fn write_tracker_ru_v2(tracker_token: TrackerToken, ru_v2: &mut kvrpcpb::Ruv2) {
    GLOBAL_TRACKERS.with_tracker(tracker_token, |tracker| tracker.write_ru_v2(ru_v2));
}

pub async fn prefetch_ia_remote_segments(
    tag: &str,
    snap_ctx: &SnapCtx,
    snap_access: &SnapAccess,
    ranges: &[coppb::KeyRange],
    deadline: Deadline,
) -> Result<Option<f64> /* cache_hit */> {
    if snap_access.is_sync() {
        return Ok(None);
    }
    let IaCtx::Enabled(ia_mgr, _) = &snap_ctx.ia_ctx else {
        debug_assert!(false, "IA must be enabled when snap is async");
        return Ok(None);
    };

    let mut segments = vec![];
    let mut total_segments = 0;
    for ran in ranges {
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
        return Ok(Some(1.0));
    }
    segments.sort();
    segments.dedup();
    info!("{} prefetch remote segments", tag; "segments" => ?segments);

    let prefetch_segments = segments.len();
    let _enter = ia_mgr.enter_runtime(); // To spawn tasks on runtime of `ia_mgr`.
    let keyspace_id = snap_access.get_keyspace_id();
    let mut tasks = vec![];
    for (ident, ftype) in segments {
        let tag = tag.to_string();
        let mgr = ia_mgr.clone();
        let dfs = snap_ctx.dfs.clone();
        let task = async move {
            mgr.prefetch_segment(ident, ftype, keyspace_id, deadline, Some(dfs.deref())).map_err(|err| -> Error {
                error!("{} prefetch segment failed", tag; "ident" => %ident, "ftype" => ?ftype, "err" => ?err);
                if let kvengine::table::Error::DeadlineExceeded(_) = err {
                    Error::DeadlineExceeded
                } else {
                    box_err!("prefetch segment failed: {}: {:?}", ident, err)
                }
            }).await
        };
        tasks.push(tokio::spawn(task));
    }

    match tokio::time::timeout_at(deadline.to_tokio_instant(), try_join_all(tasks)).await {
        Ok(res) => {
            let res = res.map_err(|err| -> Error {
                box_err!("{} prefetch: join tasks failed: {:?}", tag, err)
            })?;
            res.into_iter().collect::<Result<()>>()?;
            let cache_hit = (total_segments - prefetch_segments) as f64 / total_segments as f64;
            info!("{} prefetch ia remote segments", tag;
                "prefetch_segments" => prefetch_segments, "cache_hit" => cache_hit);
            Ok(Some(cache_hit))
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
                let mut server_is_busy_err = errorpb::ServerIsBusy::default();
                server_is_busy_err.set_reason($e.to_string());
                let mut errorpb = errorpb::Error::default();
                errorpb.set_message($e.to_string());
                errorpb.set_server_is_busy(server_is_busy_err);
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
            let mut server_is_busy_err = errorpb::ServerIsBusy::default();
            server_is_busy_err.set_reason(e.to_string());
            let mut errorpb = errorpb::Error::default();
            errorpb.set_message(e.to_string());
            errorpb.set_server_is_busy(server_is_busy_err);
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
        Error::Other(_) => {
            tag = "other";
            resp.set_other_error(e.to_string());
        }
        Error::InvalidMaxTsUpdate(_) => {
            tag = "invalid_max_ts_update";
            resp.set_other_error(e.to_string());
        }
    };
    COPR_REQ_ERROR.with_label_values(&[tag]).inc();
    resp
}

fn make_cop_task_stats(start_ts: u64, resp: &coppb::Response) -> CopTaskStats {
    let mut stats = CopTaskStats::default();
    stats.task_id = start_ts;
    stats.num_reqs = 1;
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
    _phantom: PhantomData<fn() -> E>,
}

impl<E: Engine> ExtraSnapStoreAccessor<E> {
    /// new creates an Optional EngineSnapshotStoreAccessor.
    /// Please note that not all scenes are supported.
    /// If the current request is not supported, a `None` value will be
    /// returned to force the request to access the source region only.
    pub fn new(
        req_ctx: ReqContext,
        region_info_accessor: Option<RegionInfoAccessor>,
        concurrency_manager: ConcurrencyManager,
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
            !self.req_ctx.context.get_not_fill_cache(),
        ))
    }

    fn get_original_region_id(&self) -> Option<u64> {
        Some(self.req_ctx.context.get_region_id())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        assert_matches::assert_matches,
        sync::{Mutex, atomic, mpsc},
        thread, vec,
    };

    use chrono::TimeZone;
    use cloud_server::mock_kv_engine::TestKvEngine;
    use futures::executor::{block_on, block_on_stream};
    use kvproto::{
        db9_coprocessor::{
            Db9AggregateMode, Db9AggregatePlan, Db9AggregateSpec, Db9BinaryExpr, Db9BinaryOp,
            Db9ColumnInfo, Db9ColumnRefExpr, Db9ConstantExpr, Db9DagRequest, Db9Expr,
            Db9FuncCallExpr, Db9IndexInfo, Db9NamedExpr, Db9ScanKind, Db9SelectResponse, Db9Type,
            Db9TypeKind, Db9Value,
        },
        kvrpcpb::{IsolationLevel, LockInfo},
    };
    use more_asserts::{assert_ge, assert_lt};
    use protobuf::Message;
    use raft::StateRole;
    use raftstore::RegionInfo;
    use tikv_kv::{MockEngine, MockEngineBuilder, destroy_tls_engine, set_tls_engine};
    use tipb::{Executor, Expr};
    use txn_types::{Key, LockType};

    use super::*;
    use crate::{
        config::CoprReadPoolConfig,
        coprocessor::readpool_impl::build_read_pool_for_test,
        read_pool::ReadPool,
        storage::{
            Store, TestEngineBuilder,
            kv::RocksEngine,
            txn::tests::{must_commit, must_prewrite_put},
        },
    };

    /// A unary `RequestHandler` that always produces a fixture.
    struct UnaryFixture {
        handle_duration_millis: u64,
        yieldable: bool,
        result: Option<Result<coppb::Response>>,
    }

    impl UnaryFixture {
        pub fn new(result: Result<coppb::Response>) -> UnaryFixture {
            UnaryFixture {
                handle_duration_millis: 0,
                yieldable: false,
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
                result: Some(result),
            }
        }
    }

    #[async_trait]
    impl RequestHandler for UnaryFixture {
        async fn handle_request(&mut self) -> Result<MemoryTraceGuard<coppb::Response>> {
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

            self.result.take().unwrap().map(|x| x.into())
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
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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
            "unexpected DB9 other_error: {}",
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
        let mut copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
            Arc::new(SecurityManager::default()),
        );

        let mut req = coppb::Request::default();
        req.set_tp(9999);

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(!resp.get_other_error().is_empty());
    }

    #[test]
    fn test_invalid_req_body() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
            Arc::new(SecurityManager::default()),
        );

        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_DAG);
        req.set_data(vec![1, 2, 3]);

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(!resp.get_other_error().is_empty());
    }

    fn build_db9_test_endpoint<E: crate::storage::Engine>(engine: E) -> Endpoint<E> {
        build_db9_test_endpoint_with_config(
            engine,
            Config::default(),
            ConcurrencyManager::new(1.into()),
        )
    }

    fn build_db9_test_endpoint_with_config<E: crate::storage::Engine>(
        engine: E,
        config: Config,
        concurrency_manager: ConcurrencyManager,
    ) -> Endpoint<E> {
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        Endpoint::<E>::new(
            &config,
            read_pool.handle(),
            concurrency_manager,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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

    fn db9_int64_const_expr(value: i64) -> Db9Expr {
        let mut expr = Db9Expr::default();
        expr.set_return_type(db9_type(Db9TypeKind::Db9TypeKindInt64));
        let mut constant = Db9ConstantExpr::default();
        let mut wire = Db9Value::default();
        wire.set_int64_value(value);
        constant.set_value(wire);
        expr.set_constant(constant);
        expr
    }

    fn db9_float64_const_expr(value: f64) -> Db9Expr {
        let mut expr = Db9Expr::default();
        expr.set_return_type(db9_type(Db9TypeKind::Db9TypeKindFloat64));
        let mut constant = Db9ConstantExpr::default();
        let mut wire = Db9Value::default();
        wire.set_float64_value(value);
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

    fn db9_aggregate_spec(
        function_name: &str,
        arg: Option<Db9Expr>,
        partial_state_kinds: &[Db9TypeKind],
    ) -> Db9AggregateSpec {
        let mut out = Db9AggregateSpec::default();
        out.set_function_name(function_name.to_owned());
        if let Some(arg) = arg {
            out.set_arg(arg);
        }
        for kind in partial_state_kinds {
            out.mut_partial_state_types().push(db9_type(*kind));
        }
        out
    }

    fn db9_partial_aggregate_plan(
        group_keys: Vec<Db9Expr>,
        aggregates: Vec<Db9AggregateSpec>,
    ) -> Db9AggregatePlan {
        let mut out = Db9AggregatePlan::default();
        out.set_mode(Db9AggregateMode::Db9AggregateModePartialOnly);
        out.set_group_keys(group_keys.into());
        out.set_aggregates(aggregates.into());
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
                crate::coprocessor::db9::TestStoredValue::Int32(7),
                crate::coprocessor::db9::TestStoredValue::Float64(3.5),
                crate::coprocessor::db9::TestStoredValue::Bytes(vec![0xAA, 0xBB]),
            ]),
            30,
            40,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);

        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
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
            "unexpected DB9 other_error: {}",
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
        assert_eq!(second_row.get_values()[0].get_int32_value(), 7);
        assert_eq!(second_row.get_values()[1].get_float64_value(), 3.5);
        assert_eq!(second_row.get_values()[2].get_bytes_value(), &[0xAA, 0xBB]);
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
        dag.set_codec_version(1);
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
        dag.set_codec_version(1);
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
            "unexpected DB9 other_error: {}",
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
        dag.set_codec_version(1);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("value", Db9TypeKind::Db9TypeKindInt64));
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
            "unexpected DB9 other_error: {}",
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
    fn test_db9_date_function_projection_is_applied() {
        let db_id = 18;
        let table_id = 60;
        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(1),
                crate::coprocessor::db9::TestStoredValue::Timestamp(1_704_198_896_000),
            ]),
            180,
            181,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("created_at", Db9TypeKind::Db9TypeKindTimestamp));
        dag.mut_projections().push(db9_named_expr(
            "created_date",
            db9_func_expr(
                "date",
                Db9TypeKind::Db9TypeKindDate,
                vec![db9_column_expr(
                    1,
                    "created_at",
                    Db9TypeKind::Db9TypeKindTimestamp,
                )],
            ),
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
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);

        let row = &db9_resp.get_rows()[0];
        assert_eq!(row.get_values().len(), 1);
        assert!(row.get_values()[0].has_int32_value());
        assert_eq!(row.get_values()[0].get_int32_value(), 19_724);
    }

    #[test]
    fn test_db9_make_date_projection_is_applied() {
        let db_id = 18;
        let table_id = 61;
        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int32(2024),
                crate::coprocessor::db9::TestStoredValue::Int32(1),
                crate::coprocessor::db9::TestStoredValue::Int32(2),
            ]),
            180,
            181,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("year", Db9TypeKind::Db9TypeKindInt32));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("month", Db9TypeKind::Db9TypeKindInt32));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("day", Db9TypeKind::Db9TypeKindInt32));
        dag.mut_projections().push(db9_named_expr(
            "created_date",
            db9_func_expr(
                "make_date",
                Db9TypeKind::Db9TypeKindDate,
                vec![
                    db9_column_expr(0, "year", Db9TypeKind::Db9TypeKindInt32),
                    db9_column_expr(1, "month", Db9TypeKind::Db9TypeKindInt32),
                    db9_column_expr(2, "day", Db9TypeKind::Db9TypeKindInt32),
                ],
            ),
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
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);

        let row = &db9_resp.get_rows()[0];
        assert_eq!(row.get_values().len(), 1);
        assert!(row.get_values()[0].has_int32_value());
        assert_eq!(row.get_values()[0].get_int32_value(), 19_724);
    }

    #[test]
    fn test_db9_make_time_and_timestamp_projection_are_applied() {
        let db_id = 18;
        let table_id = 62;
        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int32(2024),
                crate::coprocessor::db9::TestStoredValue::Int32(1),
                crate::coprocessor::db9::TestStoredValue::Int32(2),
                crate::coprocessor::db9::TestStoredValue::Int32(8),
                crate::coprocessor::db9::TestStoredValue::Int32(15),
                crate::coprocessor::db9::TestStoredValue::Float64(23.5),
            ]),
            180,
            181,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("year", Db9TypeKind::Db9TypeKindInt32));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("month", Db9TypeKind::Db9TypeKindInt32));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("day", Db9TypeKind::Db9TypeKindInt32));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("hour", Db9TypeKind::Db9TypeKindInt32));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("minute", Db9TypeKind::Db9TypeKindInt32));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("second", Db9TypeKind::Db9TypeKindFloat64));
        dag.mut_projections().push(db9_named_expr(
            "created_time",
            db9_func_expr(
                "make_time",
                Db9TypeKind::Db9TypeKindTime,
                vec![
                    db9_column_expr(3, "hour", Db9TypeKind::Db9TypeKindInt32),
                    db9_column_expr(4, "minute", Db9TypeKind::Db9TypeKindInt32),
                    db9_column_expr(5, "second", Db9TypeKind::Db9TypeKindFloat64),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "created_ts",
            db9_func_expr(
                "make_timestamp",
                Db9TypeKind::Db9TypeKindTimestamp,
                vec![
                    db9_column_expr(0, "year", Db9TypeKind::Db9TypeKindInt32),
                    db9_column_expr(1, "month", Db9TypeKind::Db9TypeKindInt32),
                    db9_column_expr(2, "day", Db9TypeKind::Db9TypeKindInt32),
                    db9_column_expr(3, "hour", Db9TypeKind::Db9TypeKindInt32),
                    db9_column_expr(4, "minute", Db9TypeKind::Db9TypeKindInt32),
                    db9_column_expr(5, "second", Db9TypeKind::Db9TypeKindFloat64),
                ],
            ),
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
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);

        let row = &db9_resp.get_rows()[0];
        assert_eq!(row.get_values().len(), 2);
        assert!(row.get_values()[0].has_int64_value());
        assert_eq!(row.get_values()[0].get_int64_value(), 29_723_500_000);
        let expected_ts = chrono::NaiveDate::from_ymd_opt(2024, 1, 2)
            .unwrap()
            .and_hms_micro_opt(8, 15, 23, 500_000)
            .unwrap()
            .and_utc()
            .timestamp_millis();
        assert!(row.get_values()[1].has_timestamp_value());
        assert_eq!(row.get_values()[1].get_timestamp_value(), expected_ts);
    }

    #[test]
    fn test_db9_to_timestamp_projection_is_applied() {
        let db_id = 18;
        let table_id = 63;
        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Float64(1_704_187_323.5),
            ]),
            180,
            181,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("epoch", Db9TypeKind::Db9TypeKindFloat64));
        dag.mut_projections().push(db9_named_expr(
            "created_tz",
            db9_func_expr(
                "to_timestamp",
                Db9TypeKind::Db9TypeKindTimestamptz,
                vec![db9_column_expr(0, "epoch", Db9TypeKind::Db9TypeKindFloat64)],
            ),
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
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);

        let row = &db9_resp.get_rows()[0];
        assert_eq!(row.get_values().len(), 1);
        let expected = chrono::Utc
            .timestamp_opt(1_704_187_323, 500_000_000)
            .single()
            .unwrap()
            .timestamp_millis();
        assert!(row.get_values()[0].has_timestamptz_value());
        assert_eq!(row.get_values()[0].get_timestamptz_value(), expected);
    }

    #[test]
    fn test_db9_width_bucket_projection_is_applied() {
        let db_id = 18;
        let table_id = 64;
        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Float64(5.0),
            ]),
            182,
            183,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("measure", Db9TypeKind::Db9TypeKindFloat64));
        dag.mut_projections().push(db9_named_expr(
            "bucket",
            db9_func_expr(
                "width_bucket",
                Db9TypeKind::Db9TypeKindInt32,
                vec![
                    db9_column_expr(0, "measure", Db9TypeKind::Db9TypeKindFloat64),
                    db9_float64_const_expr(0.0),
                    db9_float64_const_expr(10.0),
                    db9_int32_const_expr(5),
                ],
            ),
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
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int32_value(), 3);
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
                crate::coprocessor::db9::TestStoredValue::Text("  Alpha  ".to_owned()),
                crate::coprocessor::db9::TestStoredValue::Int64(-3),
                crate::coprocessor::db9::TestStoredValue::Float64(10.2),
                crate::coprocessor::db9::TestStoredValue::Timestamp(1_704_099_300_000),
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
                crate::coprocessor::db9::TestStoredValue::Text("  Bravo  ".to_owned()),
                crate::coprocessor::db9::TestStoredValue::Int64(-7),
                crate::coprocessor::db9::TestStoredValue::Float64(-20.6),
                crate::coprocessor::db9::TestStoredValue::Timestamp(1_704_198_896_000),
                crate::coprocessor::db9::TestStoredValue::Null,
            ]),
            190,
            191,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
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
            .push(db9_column("score", Db9TypeKind::Db9TypeKindFloat64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("created_at", Db9TypeKind::Db9TypeKindTimestamp));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("note", Db9TypeKind::Db9TypeKindText));

        let mut selection = Db9Expr::default();
        selection.set_return_type(db9_type(Db9TypeKind::Db9TypeKindBoolean));
        let mut binary = Db9BinaryExpr::default();
        binary.set_left(db9_func_expr(
            "lower",
            Db9TypeKind::Db9TypeKindText,
            vec![db9_func_expr(
                "btrim",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
            )],
        ));
        binary.set_op(Db9BinaryOp::Db9BinaryOpEq);
        binary.set_right(db9_text_const_expr("bravo"));
        selection.set_binary(binary);
        dag.set_selection(selection);

        dag.mut_projections().push(db9_named_expr(
            "lower_name",
            db9_func_expr(
                "lower",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_func_expr(
                    "btrim",
                    Db9TypeKind::Db9TypeKindText,
                    vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                )],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "upper_name",
            db9_func_expr(
                "upper",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_func_expr(
                    "btrim",
                    Db9TypeKind::Db9TypeKindText,
                    vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                )],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_len",
            db9_func_expr(
                "length",
                Db9TypeKind::Db9TypeKindInt32,
                vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_mid",
            db9_func_expr(
                "substring",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText),
                    db9_int32_const_expr(3),
                    db9_int32_const_expr(5),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_mid_substr",
            db9_func_expr(
                "substr",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText),
                    db9_int32_const_expr(3),
                    db9_int32_const_expr(5),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "trimmed_name",
            db9_func_expr(
                "btrim",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "trim_alias_name",
            db9_func_expr(
                "trim",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "left_trimmed_name",
            db9_func_expr(
                "ltrim",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "right_trimmed_name",
            db9_func_expr(
                "rtrim",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_pos",
            db9_func_expr(
                "strpos",
                Db9TypeKind::Db9TypeKindInt32,
                vec![
                    db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText),
                    db9_text_const_expr("Bravo"),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_pos_alias",
            db9_func_expr(
                "position",
                Db9TypeKind::Db9TypeKindInt32,
                vec![
                    db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText),
                    db9_text_const_expr("Bravo"),
                ],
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
            "ceil_score",
            db9_func_expr(
                "ceil",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_column_expr(3, "score", Db9TypeKind::Db9TypeKindFloat64)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "ceil_score_alias",
            db9_func_expr(
                "ceiling",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_column_expr(3, "score", Db9TypeKind::Db9TypeKindFloat64)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "floor_score",
            db9_func_expr(
                "floor",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_column_expr(3, "score", Db9TypeKind::Db9TypeKindFloat64)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "round_score",
            db9_func_expr(
                "round",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_column_expr(3, "score", Db9TypeKind::Db9TypeKindFloat64)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "created_day",
            db9_func_expr(
                "date_part",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![
                    db9_text_const_expr("day"),
                    db9_column_expr(4, "created_at", Db9TypeKind::Db9TypeKindTimestamp),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "created_day_extract",
            db9_func_expr(
                "extract",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![
                    db9_text_const_expr("day"),
                    db9_column_expr(4, "created_at", Db9TypeKind::Db9TypeKindTimestamp),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "created_hour_bucket",
            db9_func_expr(
                "date_trunc",
                Db9TypeKind::Db9TypeKindTimestamp,
                vec![
                    db9_text_const_expr("hour"),
                    db9_column_expr(4, "created_at", Db9TypeKind::Db9TypeKindTimestamp),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "note_or_default",
            db9_func_expr(
                "coalesce",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_column_expr(5, "note", Db9TypeKind::Db9TypeKindText),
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
                    db9_func_expr(
                        "btrim",
                        Db9TypeKind::Db9TypeKindText,
                        vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                    ),
                    db9_text_const_expr("Bravo"),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_concat",
            db9_func_expr(
                "concat",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_func_expr(
                        "btrim",
                        Db9TypeKind::Db9TypeKindText,
                        vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                    ),
                    db9_text_const_expr("-"),
                    db9_func_expr(
                        "abs",
                        Db9TypeKind::Db9TypeKindInt64,
                        vec![db9_column_expr(2, "delta", Db9TypeKind::Db9TypeKindInt64)],
                    ),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_concat_ws",
            db9_func_expr(
                "concat_ws",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_text_const_expr("|"),
                    db9_func_expr(
                        "btrim",
                        Db9TypeKind::Db9TypeKindText,
                        vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                    ),
                    db9_column_expr(5, "note", Db9TypeKind::Db9TypeKindText),
                    db9_func_expr(
                        "abs",
                        Db9TypeKind::Db9TypeKindInt64,
                        vec![db9_column_expr(2, "delta", Db9TypeKind::Db9TypeKindInt64)],
                    ),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_left",
            db9_func_expr(
                "left",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText),
                    db9_int32_const_expr(4),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_right",
            db9_func_expr(
                "right",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText),
                    db9_int32_const_expr(4),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_lpad",
            db9_func_expr(
                "lpad",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_func_expr(
                        "btrim",
                        Db9TypeKind::Db9TypeKindText,
                        vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                    ),
                    db9_int32_const_expr(8),
                    db9_text_const_expr("xy"),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_rpad",
            db9_func_expr(
                "rpad",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_func_expr(
                        "btrim",
                        Db9TypeKind::Db9TypeKindText,
                        vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                    ),
                    db9_int32_const_expr(8),
                    db9_text_const_expr("xy"),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_repeat",
            db9_func_expr(
                "repeat",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_func_expr(
                        "btrim",
                        Db9TypeKind::Db9TypeKindText,
                        vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                    ),
                    db9_int32_const_expr(2),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_replace",
            db9_func_expr(
                "replace",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_func_expr(
                        "btrim",
                        Db9TypeKind::Db9TypeKindText,
                        vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                    ),
                    db9_text_const_expr("av"),
                    db9_text_const_expr("_"),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_reverse",
            db9_func_expr(
                "reverse",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_func_expr(
                    "btrim",
                    Db9TypeKind::Db9TypeKindText,
                    vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                )],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "hello_initcap",
            db9_func_expr(
                "initcap",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_text_const_expr("hello-world")],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_ascii",
            db9_func_expr(
                "ascii",
                Db9TypeKind::Db9TypeKindInt32,
                vec![db9_func_expr(
                    "btrim",
                    Db9TypeKind::Db9TypeKindText,
                    vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                )],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "ascii_chr",
            db9_func_expr(
                "chr",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_int32_const_expr(65)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_split_part",
            db9_func_expr(
                "split_part",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_func_expr(
                        "concat_ws",
                        Db9TypeKind::Db9TypeKindText,
                        vec![
                            db9_text_const_expr("-"),
                            db9_text_const_expr("a"),
                            db9_func_expr(
                                "btrim",
                                Db9TypeKind::Db9TypeKindText,
                                vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                            ),
                            db9_text_const_expr("c"),
                        ],
                    ),
                    db9_text_const_expr("-"),
                    db9_int32_const_expr(2),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_translate",
            db9_func_expr(
                "translate",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_func_expr(
                        "lower",
                        Db9TypeKind::Db9TypeKindText,
                        vec![db9_func_expr(
                            "btrim",
                            Db9TypeKind::Db9TypeKindText,
                            vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                        )],
                    ),
                    db9_text_const_expr("ab"),
                    db9_text_const_expr("12"),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "quoted_ident",
            db9_func_expr(
                "quote_ident",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_text_const_expr("Mixed Name")],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "quoted_literal",
            db9_func_expr(
                "quote_literal",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_text_const_expr("it's")],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "quoted_nullable_note",
            db9_func_expr(
                "quote_nullable",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_column_expr(5, "note", Db9TypeKind::Db9TypeKindText)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_overlay",
            db9_func_expr(
                "overlay",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_func_expr(
                        "btrim",
                        Db9TypeKind::Db9TypeKindText,
                        vec![db9_column_expr(1, "name", Db9TypeKind::Db9TypeKindText)],
                    ),
                    db9_text_const_expr("ZZ"),
                    db9_int32_const_expr(2),
                    db9_int32_const_expr(2),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "name_format",
            db9_func_expr(
                "format",
                Db9TypeKind::Db9TypeKindText,
                vec![
                    db9_text_const_expr("%s:%L:%I"),
                    db9_func_expr(
                        "abs",
                        Db9TypeKind::Db9TypeKindInt64,
                        vec![db9_column_expr(2, "delta", Db9TypeKind::Db9TypeKindInt64)],
                    ),
                    db9_text_const_expr("it's"),
                    db9_text_const_expr("odd name"),
                ],
            ),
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
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 2);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 1);

        let row = &db9_resp.get_rows()[0];
        assert_eq!(row.get_values().len(), 40);
        assert_eq!(row.get_values()[0].get_text_value(), "bravo");
        assert_eq!(row.get_values()[1].get_text_value(), "BRAVO");
        assert_eq!(row.get_values()[2].get_int32_value(), 9);
        assert_eq!(row.get_values()[3].get_text_value(), "Bravo");
        assert_eq!(row.get_values()[4].get_text_value(), "Bravo");
        assert_eq!(row.get_values()[5].get_text_value(), "Bravo");
        assert_eq!(row.get_values()[6].get_text_value(), "Bravo");
        assert_eq!(row.get_values()[7].get_text_value(), "Bravo  ");
        assert_eq!(row.get_values()[8].get_text_value(), "  Bravo");
        assert_eq!(row.get_values()[9].get_int32_value(), 3);
        assert_eq!(row.get_values()[10].get_int32_value(), 3);
        assert_eq!(row.get_values()[11].get_int64_value(), 7);
        assert_eq!(row.get_values()[12].get_float64_value(), -20.0);
        assert_eq!(row.get_values()[13].get_float64_value(), -20.0);
        assert_eq!(row.get_values()[14].get_float64_value(), -21.0);
        assert_eq!(row.get_values()[15].get_float64_value(), -21.0);
        assert_eq!(row.get_values()[16].get_float64_value(), 2.0);
        assert_eq!(row.get_values()[17].get_float64_value(), 2.0);
        assert_eq!(
            row.get_values()[18].get_timestamp_value(),
            1_704_196_800_000
        );
        assert_eq!(row.get_values()[19].get_text_value(), "fallback");
        assert!(row.get_values()[20].has_null_value());
        assert_eq!(row.get_values()[21].get_text_value(), "Bravo-7");
        assert_eq!(row.get_values()[22].get_text_value(), "Bravo|7");
        assert_eq!(row.get_values()[23].get_text_value(), "  Br");
        assert_eq!(row.get_values()[24].get_text_value(), "vo  ");
        assert_eq!(row.get_values()[25].get_text_value(), "xyxBravo");
        assert_eq!(row.get_values()[26].get_text_value(), "Bravoxyx");
        assert_eq!(row.get_values()[27].get_text_value(), "BravoBravo");
        assert_eq!(row.get_values()[28].get_text_value(), "Br_o");
        assert_eq!(row.get_values()[29].get_text_value(), "ovarB");
        assert_eq!(row.get_values()[30].get_text_value(), "Hello-World");
        assert_eq!(row.get_values()[31].get_int32_value(), 66);
        assert_eq!(row.get_values()[32].get_text_value(), "A");
        assert_eq!(row.get_values()[33].get_text_value(), "Bravo");
        assert_eq!(row.get_values()[34].get_text_value(), "2r1vo");
        assert_eq!(row.get_values()[35].get_text_value(), "\"Mixed Name\"");
        assert_eq!(row.get_values()[36].get_text_value(), "'it''s'");
        assert_eq!(row.get_values()[37].get_text_value(), "NULL");
        assert_eq!(row.get_values()[38].get_text_value(), "BZZvo");
        assert_eq!(
            row.get_values()[39].get_text_value(),
            "7:'it''s':\"odd name\""
        );
    }

    #[test]
    fn test_db9_math_function_filter_and_projection_are_applied() {
        let db_id = 19;
        let table_id = 53;
        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(1),
                crate::coprocessor::db9::TestStoredValue::Int64(27),
                crate::coprocessor::db9::TestStoredValue::Float64(8.75),
            ]),
            200,
            201,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 2]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(2),
                crate::coprocessor::db9::TestStoredValue::Int64(26),
                crate::coprocessor::db9::TestStoredValue::Float64(1.25),
            ]),
            210,
            211,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("id", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("n", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("measure", Db9TypeKind::Db9TypeKindFloat64));

        let mut selection = Db9Expr::default();
        selection.set_return_type(db9_type(Db9TypeKind::Db9TypeKindBoolean));
        let mut binary = Db9BinaryExpr::default();
        binary.set_left(db9_func_expr(
            "mod",
            Db9TypeKind::Db9TypeKindInt64,
            vec![
                db9_column_expr(1, "n", Db9TypeKind::Db9TypeKindInt64),
                db9_int64_const_expr(4),
            ],
        ));
        binary.set_op(Db9BinaryOp::Db9BinaryOpEq);
        binary.set_right(db9_int32_const_expr(3));
        selection.set_binary(binary);
        dag.set_selection(selection);

        dag.mut_projections().push(db9_named_expr(
            "trunc_measure",
            db9_func_expr(
                "trunc",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_column_expr(
                    2,
                    "measure",
                    Db9TypeKind::Db9TypeKindFloat64,
                )],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "trunc_measure_tenths",
            db9_func_expr(
                "trunc",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![
                    db9_column_expr(2, "measure", Db9TypeKind::Db9TypeKindFloat64),
                    db9_int32_const_expr(1),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "sqrt_square",
            db9_func_expr(
                "sqrt",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_func_expr(
                    "power",
                    Db9TypeKind::Db9TypeKindFloat64,
                    vec![db9_int32_const_expr(4), db9_int32_const_expr(2)],
                )],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "cbrt_eight",
            db9_func_expr(
                "cbrt",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(8)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "exp_zero",
            db9_func_expr(
                "exp",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(0)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "ln_one",
            db9_func_expr(
                "ln",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(1)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "log_hundred",
            db9_func_expr(
                "log",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(100)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "mod_n",
            db9_func_expr(
                "mod",
                Db9TypeKind::Db9TypeKindInt64,
                vec![
                    db9_column_expr(1, "n", Db9TypeKind::Db9TypeKindInt64),
                    db9_int64_const_expr(4),
                ],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "degrees_pi",
            db9_func_expr(
                "degrees",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_func_expr("pi", Db9TypeKind::Db9TypeKindFloat64, vec![])],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "radians_180",
            db9_func_expr(
                "radians",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(180)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "sin_zero",
            db9_func_expr(
                "sin",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(0)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "cos_zero",
            db9_func_expr(
                "cos",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(0)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "tan_zero",
            db9_func_expr(
                "tan",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(0)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "pow_two_three",
            db9_func_expr(
                "pow",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(2), db9_int32_const_expr(3)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "pi_value",
            db9_func_expr("pi", Db9TypeKind::Db9TypeKindFloat64, vec![]),
        ));
        dag.mut_projections().push(db9_named_expr(
            "asin_zero",
            db9_func_expr(
                "asin",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(0)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "acos_one",
            db9_func_expr(
                "acos",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(1)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "atan_zero",
            db9_func_expr(
                "atan",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(0)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "atan2_one_one",
            db9_func_expr(
                "atan2",
                Db9TypeKind::Db9TypeKindFloat64,
                vec![db9_int32_const_expr(1), db9_int32_const_expr(1)],
            ),
        ));
        dag.mut_projections().push(db9_named_expr(
            "hash_hello",
            db9_func_expr(
                "hashtext",
                Db9TypeKind::Db9TypeKindInt32,
                vec![db9_text_const_expr("hello")],
            ),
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
        assert!(!resp.has_region_error());

        let mut db9_resp = Db9SelectResponse::default();
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 2);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 2);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 1);

        let row = &db9_resp.get_rows()[0];
        assert_eq!(row.get_values().len(), 20);
        assert_eq!(row.get_values()[0].get_float64_value(), 8.0);
        assert_eq!(row.get_values()[1].get_float64_value(), 8.7);
        assert_eq!(row.get_values()[2].get_float64_value(), 4.0);
        assert_eq!(row.get_values()[3].get_float64_value(), 2.0);
        assert_eq!(row.get_values()[4].get_float64_value(), 1.0);
        assert_eq!(row.get_values()[5].get_float64_value(), 0.0);
        assert_eq!(row.get_values()[6].get_float64_value(), 2.0);
        assert_eq!(row.get_values()[7].get_int64_value(), 3);
        assert_eq!(row.get_values()[8].get_float64_value(), 180.0);
        assert!((row.get_values()[9].get_float64_value() - std::f64::consts::PI).abs() < 1e-12);
        assert_eq!(row.get_values()[10].get_float64_value(), 0.0);
        assert_eq!(row.get_values()[11].get_float64_value(), 1.0);
        assert_eq!(row.get_values()[12].get_float64_value(), 0.0);
        assert_eq!(row.get_values()[13].get_float64_value(), 8.0);
        assert!((row.get_values()[14].get_float64_value() - std::f64::consts::PI).abs() < 1e-12);
        assert_eq!(row.get_values()[15].get_float64_value(), 0.0);
        assert_eq!(row.get_values()[16].get_float64_value(), 0.0);
        assert_eq!(row.get_values()[17].get_float64_value(), 0.0);
        assert!(
            (row.get_values()[18].get_float64_value() - std::f64::consts::FRAC_PI_4).abs() < 1e-12
        );
        assert_eq!(row.get_values()[19].get_int32_value(), -1_870_292_951);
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
        dag.set_codec_version(1);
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
            "unexpected DB9 other_error: {}",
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
        dag.set_codec_version(1);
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
        dag.mut_scan().set_require_row_fetch(true);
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
            "unexpected DB9 other_error: {}",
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
        dag.set_codec_version(1);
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
        dag.set_codec_version(1);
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
            .parse_request_and_check_memory_locks(req, None, false, u64::MAX)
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
            dag.set_codec_version(1);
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
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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
                .contains("unsupported DB9 codec_version 0, expected 1"),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
    }

    #[test]
    fn test_db9_streaming_request_is_rejected() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
            Arc::new(SecurityManager::default()),
        );

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
        dag.set_db_id(1);
        dag.mut_table().set_table_id(1);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("value", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_DB9_DAG);
        req.set_data(dag.write_to_bytes().unwrap());

        let responses =
            block_on_stream(copr.parse_and_handle_stream_request(req, None)).collect::<Vec<_>>();
        assert_eq!(responses.len(), 1);
        assert_eq!(responses[0].get_data().len(), 0);
        assert!(
            responses[0]
                .get_other_error()
                .contains(crate::coprocessor::db9::STREAMING_DB9_DAG_UNSUPPORTED)
        );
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
        copr.set_remote_url(
            String::new(),
            "%%%invalid-db9-remote-uri%%%".to_owned(),
            0,
            1,
            Duration::from_millis(1),
        );

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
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
        dag.set_codec_version(1);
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
        dag.set_codec_version(1);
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
            .parse_request_and_check_memory_locks(req.clone(), None, false, u64::MAX)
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
        dag.set_codec_version(1);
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
    fn test_db9_index_scan_ru_v2_metrics_include_row_fetch() {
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
        dag.set_codec_version(1);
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
            1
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
        assert_eq!(ru_v2.get_coprocessor_executor_iterations(), 3);
    }

    #[test]
    fn test_db9_index_scan_missing_source_region_row_fails_closed() {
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
        dag.set_codec_version(1);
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
                .contains("DB9 index scan source-region row fetch returned no row"),
            "unexpected other_error: {}",
            resp.get_other_error()
        );
        assert!(
            resp.get_other_error()
                .contains("cross-region row fetch is unsupported"),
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
        dag.set_codec_version(1);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.mut_projections().push(db9_named_expr(
            "unsupported",
            db9_func_expr(
                "db9_not_real_builtin",
                Db9TypeKind::Db9TypeKindText,
                vec![db9_column_expr(0, "name", Db9TypeKind::Db9TypeKindText)],
            ),
        ));

        let resp = block_on(copr.parse_and_handle_unary_request(
            make_db9_unary_request(dag, range_start, range_end),
            None,
        ));
        assert!(
            resp.get_other_error()
                .contains("DB9 function 'db9_not_real_builtin' is not supported yet"),
            "unexpected DB9 other_error: {}",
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
        );

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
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
    fn test_db9_partial_aggregate_ignores_out_of_scope_keys_in_wide_snapshot_range() {
        let db_id = 36;
        let table_id = 46;
        let other_table_id = 47;

        let mut engine = TestKvEngine::new().unwrap();
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(11),
            ]),
            10,
            20,
        );
        put_db9_committed_row(
            &mut engine,
            crate::coprocessor::db9::test_encode_table_data_key(db_id, other_table_id, &[0, 1]),
            crate::coprocessor::db9::test_encode_row(vec![
                crate::coprocessor::db9::TestStoredValue::Int64(99),
            ]),
            30,
            40,
        );
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let copr = build_db9_test_endpoint(engine.clone());

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("value", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.set_aggregate(db9_partial_aggregate_plan(
            vec![],
            vec![db9_aggregate_spec(
                "count",
                Some(db9_column_expr(0, "value", Db9TypeKind::Db9TypeKindInt64)),
                &[Db9TypeKind::Db9TypeKindInt64],
            )],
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
        db9_resp.merge_from_bytes(resp.get_data()).unwrap();
        assert_eq!(db9_resp.get_rows().len(), 1);
        assert_eq!(db9_resp.get_rows()[0].get_values().len(), 1);
        assert_eq!(db9_resp.get_rows()[0].get_values()[0].get_int64_value(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_keys(), 1);
        assert_eq!(db9_resp.get_stats().get_scanned_rows(), 1);
        assert_eq!(db9_resp.get_stats().get_decoded_rows(), 1);
        assert_eq!(db9_resp.get_stats().get_returned_rows(), 1);
    }

    #[test]
    fn test_db9_partial_aggregate_ru_v2_metrics_are_recorded() {
        let db_id = 37;
        let table_id = 48;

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
        dag.set_codec_version(1);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("value", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.set_selection(db9_bool_const_expr(true));
        dag.set_aggregate(db9_partial_aggregate_plan(
            vec![],
            vec![db9_aggregate_spec(
                "count",
                Some(db9_column_expr(0, "value", Db9TypeKind::Db9TypeKindInt64)),
                &[Db9TypeKind::Db9TypeKindInt64],
            )],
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
    fn test_db9_partial_aggregate_response_respects_max_resp_size() {
        let db_id = 38;
        let table_id = 49;

        let mut engine = TestKvEngine::new().unwrap();
        for value in 0_i64..20 {
            put_db9_committed_row(
                &mut engine,
                crate::coprocessor::db9::test_encode_table_data_key(
                    db_id,
                    table_id,
                    &[0, value as u8],
                ),
                crate::coprocessor::db9::test_encode_row(vec![
                    crate::coprocessor::db9::TestStoredValue::Int64(value),
                    crate::coprocessor::db9::TestStoredValue::Int64(value),
                ]),
                10 + value as u64,
                110 + value as u64,
            );
        }
        let (range_start, range_end) = db9_test_snapshot_range(&engine);
        let mut config = Config::default();
        config.cop_max_resp_size = tikv_util::config::ReadableSize(64);
        let copr = build_db9_test_endpoint_with_config(
            engine.clone(),
            config,
            ConcurrencyManager::new(1.into()),
        );

        let mut dag = Db9DagRequest::default();
        dag.set_codec_version(1);
        dag.set_db_id(db_id);
        dag.mut_table().set_table_id(table_id);
        dag.mut_table()
            .mut_columns()
            .push(db9_column("group_key", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_table()
            .mut_columns()
            .push(db9_column("value", Db9TypeKind::Db9TypeKindInt64));
        dag.mut_scan().set_kind(Db9ScanKind::Db9ScanKindTable);
        dag.set_aggregate(db9_partial_aggregate_plan(
            vec![db9_column_expr(
                0,
                "group_key",
                Db9TypeKind::Db9TypeKindInt64,
            )],
            vec![db9_aggregate_spec(
                "count",
                Some(db9_column_expr(1, "value", Db9TypeKind::Db9TypeKindInt64)),
                &[Db9TypeKind::Db9TypeKindInt64],
            )],
        ));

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
                    .before_stop(|| unsafe { destroy_tls_engine::<RocksEngine>() })
                    .build_future_pool()
            })
            .collect::<Vec<_>>(),
        );

        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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
    fn test_error_unary_response() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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
        let copr = Endpoint::<RocksEngine>::new(
            &Config {
                end_point_stream_channel_size: 3,
                ..Config::default()
            },
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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

        /// Asserted that the snapshot can be retrieved in 500ms.
        const SNAPSHOT_DURATION_MS: u64 = 500;

        /// Asserted that the delay caused by OS scheduling other tasks is
        /// smaller than 200ms. This is mostly for CI.
        const HANDLE_ERROR_MS: u64 = 200;

        /// The acceptable error range for a coarse timer. Note that we use
        /// CLOCK_MONOTONIC_COARSE which can be slewed by time
        /// adjustment code (e.g., NTP, PTP).
        const COARSE_ERROR_MS: u64 = 50;

        /// The duration that payload executes.
        const PAYLOAD_SMALL: u64 = 3000;
        const PAYLOAD_LARGE: u64 = 6000;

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
        let copr = Endpoint::<RocksEngine>::new(
            &config,
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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
            let handler_builder = Box::new(|_, _: &_| {
                Ok(
                    UnaryFixture::new_with_duration(Ok(coppb::Response::default()), PAYLOAD_SMALL)
                        .into_boxed(),
                )
            });
            let resp_future_1 = copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: req_with_exec_detail.clone(),
                handler_builder,
            });
            let sender = tx.clone();
            thread::spawn(move || sender.send(vec![block_on(resp_future_1).unwrap()]).unwrap());
            // Sleep a while to make sure that thread is spawn and snapshot is taken.
            thread::sleep(Duration::from_millis(SNAPSHOT_DURATION_MS));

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
                handler_builder,
            });
            let sender = tx.clone();
            thread::spawn(move || sender.send(vec![block_on(resp_future_2).unwrap()]).unwrap());
            thread::sleep(Duration::from_millis(SNAPSHOT_DURATION_MS));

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
            wait_time += PAYLOAD_SMALL - SNAPSHOT_DURATION_MS;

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
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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
        let copr = Endpoint::<RocksEngine>::new(
            &config,
            read_pool.handle(),
            cm,
            None,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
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

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert_eq!(resp.get_locked().get_key(), b"key");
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
    fn test_write_tracker_ru_v2_without_tls_binding() {
        clear_tls_tracker_token();

        let tracker = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(RequestInfo::new(
            &kvrpcpb::Context::default(),
            RequestType::CoprocessorDag,
            42,
        )));
        defer! {
            {
                clear_tls_tracker_token();
                GLOBAL_TRACKERS.remove(tracker);
            }
        }

        GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
            tracker.metrics.kv_engine_cache_miss = 7;
        });

        let mut ru_v2 = kvrpcpb::Ruv2::default();
        write_tracker_ru_v2(tracker, &mut ru_v2);

        assert_eq!(get_tls_tracker_token(), ::tracker::INVALID_TRACKER_TOKEN);
        assert_eq!(ru_v2.get_kv_engine_cache_miss(), 7);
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
        type StoreAccessor = ExtraSnapStoreAccessor<RocksEngine>;
        // construct a ReqContext that support to access another snapshot in a request
        let req_ctx = default_req_ctx_support_snap_accessor();

        // accessor support case
        let ri_accessor = RegionInfoAccessor::new_with_regions_for_test(vec![]);
        let mut ctx = req_ctx.clone();
        assert!(
            StoreAccessor::new(
                ctx.into(),
                Some(ri_accessor.clone()),
                ConcurrencyManager::new(1.into())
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
                ConcurrencyManager::new(1.into())
            )
            .is_none()
        );
        ctx = req_ctx.clone();
        ctx.context.set_isolation_level(IsolationLevel::RcCheckTs);
        assert!(
            StoreAccessor::new(
                ctx.into(),
                Some(ri_accessor.clone()),
                ConcurrencyManager::new(1.into())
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
                ConcurrencyManager::new(1.into())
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
                ConcurrencyManager::new(1.into())
            )
            .is_none()
        );
    }

    #[test]
    fn test_extra_snap_store_accessor_locate_region_by_key() {
        set_tls_engine(TestEngineBuilder::new().build().unwrap());
        defer! {
            unsafe {destroy_tls_engine::<RocksEngine>()}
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

        type StoreAccessor = ExtraSnapStoreAccessor<RocksEngine>;
        let accessor = StoreAccessor::new(
            default_req_ctx_support_snap_accessor().into(),
            Some(ri_accessor),
            ConcurrencyManager::new(1.into()),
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
            MockEngineBuilder::from_rocks_engine(TestEngineBuilder::new().build().unwrap())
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
        let result = test_ctx.get_local_region_storage_with_check();
        assert!(result.is_err());
        let err = result.err().unwrap();
        assert!(err.to_string().contains("unexpected snapshot"));

        // if set_not_fill_cache, it should work
        {
            let mut req_ctx = test_ctx.req_ctx.lock().unwrap();
            // in previous test, get_not_fill_cache should return false.
            assert!(!req_ctx.context.get_not_fill_cache());
            req_ctx.context.set_not_fill_cache(true);
        }
        let result = test_ctx.get_local_region_storage_with_check();
        assert!(result.is_err());
        let err = result.err().unwrap();
        assert!(err.to_string().contains("unexpected snapshot"));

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
            with_tls_engine(|e: &mut MockEngine| e.rocks_engine().trigger_not_leader());
        }
        let err = test_ctx
            .get_local_region_storage_with_check()
            .err()
            .unwrap();
        assert!(err.to_string().contains("not_leader"));
    }

    #[test]
    fn test_secondary_tikv_storage_accessor() {
        set_tls_engine(TestEngineBuilder::new().build().unwrap());
        defer! {
            unsafe {destroy_tls_engine::<RocksEngine>()}
        }
        let def_req = default_req_ctx_support_snap_accessor();
        let store_id = def_req.context.get_peer().get_store_id();
        let ri_accessor = RegionInfoAccessor::new_with_regions_for_test(vec![]);
        let store_accessor = ExtraSnapStoreAccessor::<RocksEngine>::new(
            def_req.into(),
            Some(ri_accessor),
            ConcurrencyManager::new(1.into()),
        )
        .unwrap();
        let storage_accessor =
            dag::ExtraStorageAccessor::<ExtraSnapStoreAccessor<RocksEngine>>::from_store_accessor(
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
            unsafe {destroy_tls_engine::<RocksEngine>()}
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
        let accessor =
            ExtraSnapStoreAccessor::<RocksEngine>::new(req.into(), Some(ri_accessor), cm.clone())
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
}
