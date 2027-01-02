// Copyright 2023 PingCAP, Inc.

use std::{
    convert::{Infallible, TryFrom},
    error::Error as StdError,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bytes::{Buf, Bytes};
use cloud_encryption::MasterKey;
use cloud_server::StatusServer as CloudStatusServer;
use dashmap::DashMap;
use http::{
    HeaderValue, Method, Request, Response, StatusCode,
    header::{ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE},
    request::Parts,
};
use hyper::{
    Body,
    body::HttpBody,
    server::accept::Accept,
    service::{make_service_fn, service_fn},
};
use kvengine::{
    CURRENT_COMPACTOR_VERSION, CompactionCtx, CompactionRequest, CompactionType,
    INCOMPATIBLE_COMPACTOR_ERROR_CODE, IdAllocator, SCHEMA_OUT_OF_DATE_ERROR_CODE, SnapAccess,
    compaction::prefetch::{SegmentFetcher, StreamedInputs, open_inputs},
    context::{IaCtx, MetaFileCacheWeighter, PrepareType, SnapCtx},
    dfs,
    dfs::{DFS_REMOTE_CACHE_ADDR_HEADER, Dfs},
    ia::ia_file::IaFileInner,
    local_compact,
    metrics::{
        ENGINE_COMPACTION_STREAMING_DECISION_TOTAL,
        ENGINE_REMOTE_COMPACT_EXCEED_MEMORY_LIMIT_COUNTER_VEC, RemoteCompactMemoryLimitStage,
        StreamingDecision,
    },
    table::{
        ChecksumType,
        columnar::ColumnarMetaCache,
        fts::{FtsCache, FtsDeltaCache, FtsPreparedDocCache},
        schema_file::SchemaFile,
        sstable::BlockCache,
    },
    txn_chunk_manager::TxnChunkManager,
};
use pd_client::PdClient;
use prometheus::TEXT_FORMAT;
use protobuf::Message;
use replication_worker::ReplicationScheduler;
use resource_metering::{FutureExt, ResourceTagFactory};
use rfstore::store::{PdIdAllocator, RegionSnapshot};
use security::{
    HttpClient, HttpServerConnection, SecurityConfig, TlsPeerIdentity, is_http_client_authorized,
};
use tikv::{
    coprocessor::{
        REQ_TYPE_ANALYZE, REQ_TYPE_CHECKSUM, REQ_TYPE_DAG, RemoteCopRequestType,
        decode_query_digest, remote_cop_request_type,
        remote_dispatcher::{
            COP_BUSY_HEADER, COP_BUSY_PERMITS, COP_DEADLINE_HEADER, COP_READ_BYTES_HEADER,
            COP_READ_KEYS_HEADER, decode_remote_cop_request, large_topn_paging_size,
        },
    },
    server::status_server::StatusServer,
};
use tikv_util::{
    deadline::Deadline,
    defer, error,
    http::{CONTENT_TYPE_PROTOBUF, HeaderExt},
    http_response, info,
    memory::{MemoryLimiter, MemoryLimiterGuard},
    metrics::{dump, dump_gzip},
    time::Instant,
    warn,
};
use tipb::DagRequest;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::sync::CancellationToken;
use tracker::{
    GLOBAL_TRACKERS, RequestInfo, RequestType, TrackedFuture, TrackerToken, get_tls_tracker_token,
    set_tls_tracker_token, with_tls_tracker,
};

use crate::{
    CompactionStreamingConfig, Config,
    coprocessor_pool::{CoprocessorPoolHandle, ExecutionControl, ExecutionError},
    encryption::KeyspaceEncryptionInfoCache,
    load_data::{self, LoadDataManager},
    metrics::*,
    native_br::{self, NativeBrManager},
    remote_cop::{record_remote_cop_outcome, record_remote_cop_scan_stats},
    remote_cop_batch::handle_remote_coprocessor_batch,
    txn_chunk,
    txn_chunk::TxnChunkHandler,
    worker_limiter::{AcceptedWork, Permit, PermitError, WorkerLifecycle, WorkerLimiter},
    write_sst,
    write_sst::WriteSstManager,
};

pub(crate) struct Context {
    pub lifecycle: WorkerLifecycle,
    /// Close HTTP only after execution drains; until then it must still reject
    /// requests on direct URLs and reused connections.
    pub http_shutdown: CancellationToken,
    pub config: Config,
    pub cluster_id: u64,
    pub block_size: usize,
    pub compression_lvl: i32,
    pub checksum_type: ChecksumType,
    pub thread_pool: tokio::runtime::Handle,
    pub coprocessor_pool: Option<CoprocessorPoolHandle>,
    pub dfs: Arc<dyn Dfs>,
    pub load_manager: Arc<LoadDataManager>,
    pub br_manager: Arc<NativeBrManager>,
    pub rep_scheduler: Option<ReplicationScheduler>,
    pub txn_chunk_handler: Arc<TxnChunkHandler>,
    pub pd: Arc<dyn PdClient>,
    pub master_key: MasterKey,
    pub encryption_key_manager: Arc<cloud_encryption::EncryptionKeyManager>,
    pub keyspace_encryption_info_cache: KeyspaceEncryptionInfoCache,
    pub block_cache: BlockCache,
    pub columnar_meta_cache: ColumnarMetaCache,
    pub schema_files: Option<Arc<DashMap<u64, SchemaFile>>>,
    pub coprocessor_limiter: WorkerLimiter,
    pub compaction_limiter: WorkerLimiter,
    pub txn_chunk_limiter: WorkerLimiter,
    pub memory_limiter: MemoryLimiter,
    pub txn_chunk_manager: TxnChunkManager,
    pub ia_ctx: IaCtx,
    /// Where compaction reads input segments. Not an `Option`: the gate is per
    /// request, in `pick_segment_fetcher`. Independent of `ia_ctx`, which is
    /// the snapshot read path's cache — checksum and analyze stay on
    /// whole-file reads under `strict_file_memory_quota` either way.
    pub segment_fetcher: SegmentFetcher,
    pub read_columnar: bool,
    pub meta_file_cache:
        Arc<quick_cache::sync::Cache<u64, Arc<IaFileInner>, MetaFileCacheWeighter>>,
    pub http_client: Arc<HttpClient>,
    pub remote_cache_ttl: Duration,
    pub write_sst_manager: WriteSstManager,
    pub resource_tag_factory: ResourceTagFactory,
    pub rsmeter_pubsub_service: resource_metering::PubSubService,
    pub strict_file_memory_quota: Arc<tikv_util::memory::MemoryQuota>,
    pub strict_file_memory_quota_wait_timeout: Duration,
}

impl Context {
    pub(crate) fn memory_pressure(&self) -> bool {
        fail::fail_point!("worker_cop_memory_pressure", |_| true);
        matches!(&self.ia_ctx, IaCtx::Enabled(manager, _) if manager.memory_pressure())
    }

    pub(crate) fn get_snap_ctx(&self, dfs_remote_cache_addr: Option<&str>) -> SnapCtx {
        let dfs: Arc<dyn dfs::Dfs> = if let Some(dfs_cache_addr) = dfs_remote_cache_addr {
            Arc::new(dfs::RemoteCachedDfs::new(
                self.dfs.clone(),
                dfs_cache_addr.to_string(),
                self.http_client.clone(),
                self.remote_cache_ttl,
            ))
        } else {
            self.dfs.clone()
        };
        let prepare_type = if self.read_columnar {
            PrepareType::All
        } else {
            PrepareType::SstOnly
        };
        SnapCtx {
            dfs,
            master_key: self.master_key.clone(),
            block_cache: self.block_cache.clone(),
            columnar_meta_cache: self.columnar_meta_cache.clone(),
            vector_index_cache: None,
            columnar_file_cache: None,
            fts_cache: FtsCache::disabled(),
            fts_delta_cache: FtsDeltaCache::disabled(),
            fts_prepared_doc_cache: FtsPreparedDocCache::disabled(),
            schema_files: self.schema_files.clone(),
            txn_chunk_manager: self.txn_chunk_manager.clone(),
            ia_ctx: self.ia_ctx.clone(),
            prepare_type,
            prepare_on_caller: false,
            read_columnar: self.read_columnar,
            encryption_key_manager: self.encryption_key_manager.clone(),
            meta_file_cache: self.meta_file_cache.clone(),
            strict_file_memory_quota: self.strict_file_memory_quota.clone(),
            strict_file_memory_quota_wait_timeout: self.strict_file_memory_quota_wait_timeout,
        }
    }
}

#[macro_export]
macro_rules! start_serve {
    ($ctx:expr, $acceptor:expr) => {{
        match $acceptor {
            tikv_util::Either::Left(acceptor) => $crate::server::start(
                $ctx,
                hyper::server::Server::builder(acceptor)
                    .http1_header_read_timeout(SERVER_READ_TIMEOUT),
            ),
            tikv_util::Either::Right(acceptor) => $crate::server::start(
                $ctx,
                hyper::server::Server::builder(acceptor)
                    .http1_header_read_timeout(SERVER_READ_TIMEOUT),
            ),
        }
    }};
}

pub(crate) fn start<I, C>(
    ctx: Arc<Context>,
    builder: hyper::server::Builder<I>,
) -> Box<dyn Future<Output = hyper::Result<()>> + Send + Unpin>
where
    I: Accept<Conn = C, Error = std::io::Error> + Send + Unpin + 'static,
    I::Error: Into<Box<dyn StdError + Send + Sync>>,
    I::Conn: HttpServerConnection + AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let shutdown = ctx.http_shutdown.clone();
    let builder = builder.http1_only(true);
    let server = builder.serve(make_service_fn(move |conn: &C| {
        let peer_identity = conn.peer_identity();
        let ctx = ctx.clone();
        async move {
            Ok::<_, hyper::Error>(service_fn(move |req: hyper::Request<hyper::Body>| {
                let peer_identity = peer_identity.clone();
                let ctx = ctx.clone();
                tikv_util::init_task_local(async move {
                    let path = req.uri().path().to_owned();
                    if !is_authorized(
                        &ctx.config.security,
                        peer_identity.as_ref(),
                        req.method(),
                        &path,
                    ) {
                        return http_response!(StatusCode::FORBIDDEN, "certificate role error");
                    }
                    if should_reject_while_draining(&ctx.lifecycle, &path) {
                        if matches!(path.as_str(), "/coprocessor" | "/coprocessor/batch") {
                            return Ok(coprocessor_draining_response());
                        }
                        return http_response!(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "worker is draining"
                        );
                    }
                    match path.as_ref() {
                        // Liveness stays healthy while accepted work drains.
                        "/healthz" => http_response!(StatusCode::OK, "ok"),
                        "/readyz" => http_response!(StatusCode::OK, "ok"),
                        "/compact" => handle_compaction(ctx, req).await,
                        path if path.starts_with("/cdc") => {
                            replication_worker::handle_cdc_request(ctx.rep_scheduler.as_ref(), req)
                                .await
                        }
                        "/coprocessor" => handle_coprocessor(ctx, req).await,
                        "/coprocessor/batch" => handle_remote_coprocessor_batch(ctx, req).await,
                        "/load_data" => handle_load_data(ctx, req).await,
                        "/metrics" => handle_get_metrics(req).await,
                        "/debug/pprof/profile" => {
                            StatusServer::<u8, u8>::dump_cpu_prof_to_resp(req).await
                        }
                        "/debug/pprof/heap" => CloudStatusServer::dump_heap_prof_to_resp(req),
                        "/debug/pprof/cmdline" => CloudStatusServer::get_cmdline(req),
                        "/debug/pprof/symbol" => {
                            if req.method() == Method::GET {
                                CloudStatusServer::get_symbol_count(req)
                            } else if req.method() == Method::POST {
                                CloudStatusServer::get_symbol(req).await
                            } else {
                                http_response!(hyper::StatusCode::NOT_FOUND, "Not Found")
                            }
                        }
                        #[cfg(debug_assertions)]
                        "/debug/sleep" => handle_sleep(ctx).await,
                        #[cfg(debug_assertions)]
                        "/debug/load-data-sleep" => handle_load_data_sleep(ctx).await,
                        native_br::BACKUPS_API_PATH => {
                            native_br::handle_backup(ctx.br_manager.clone(), req).await
                        }
                        path if path.starts_with(native_br::RESTORE_KEYSPACE_API_PATH) => {
                            handle_restore_keyspace(ctx, req).await
                        }
                        "/txn_chunk" => handle_txn_chunk(ctx, req).await,
                        "/write_sst" => handle_write_sst(ctx, req).await,

                        path if path.starts_with(native_br::v1x::API_V1X) => {
                            native_br::v1x::serve(ctx.br_manager.clone(), req).await
                        }
                        _ => http_response!(hyper::StatusCode::NOT_FOUND, "Not Found"),
                    }
                })
            }))
        }
    }));
    Box::new(server.with_graceful_shutdown(Box::pin(async move {
        shutdown.cancelled().await;
    })))
}

fn is_authorized(
    config: &SecurityConfig,
    peer_identity: Option<&TlsPeerIdentity>,
    method: &Method,
    path: &str,
) -> bool {
    matches!(
        (method, path),
        (&Method::GET, "/healthz") | (&Method::GET, "/readyz") | (&Method::GET, "/metrics")
    ) || is_http_client_authorized(config, peer_identity)
}

/// Reject before request-body reads or resource acquisition, keeping liveness
/// and diagnostics reachable. Execution must still use race-safe admission.
fn should_reject_while_draining(lifecycle: &WorkerLifecycle, path: &str) -> bool {
    !matches!(path, "/healthz" | "/metrics" | "/debug")
        && !path.starts_with("/debug/")
        && !lifecycle.is_accepting()
}

/// Rejects a whole coprocessor HTTP request before decoding its type.
pub(crate) fn coprocessor_draining_response() -> Response<Body> {
    record_remote_cop_outcome(
        RemoteCopRequestType::Unknown,
        RemoteCopRequestOutcome::failure,
    );
    REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.draining.inc();
    crate::common::make_response(StatusCode::SERVICE_UNAVAILABLE, "worker is draining")
}

/// Returns `None` on closure, dropping the pending upload. Callers must still
/// acquire execution admission after a successful read.
pub(crate) async fn receive_body_while_accepting<T>(
    lifecycle: &WorkerLifecycle,
    receive: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = lifecycle.closed() => None,
        result = receive => Some(result),
    }
}

/// Acquires lifecycle admission for an HTTP handler that does not yet own it.
async fn spawn_and_await<F>(ctx: Arc<Context>, f: F) -> hyper::Result<hyper::Response<Body>>
where
    F: Future<Output = hyper::Result<hyper::Response<Body>>> + Send + 'static,
{
    let Some(work) = ctx.lifecycle.try_admit() else {
        return http_response!(StatusCode::SERVICE_UNAVAILABLE, "worker is draining");
    };
    spawn_admitted_and_await(
        &ctx.thread_pool,
        SpawnAdmission::AcceptedWork { _work: work },
        f,
    )
    .await
}

enum SpawnAdmission {
    AcceptedWork { _work: AcceptedWork },
    Permit { _permit: Permit },
}

/// Runs an already-admitted handler on the worker runtime. The spawned task
/// owns admission so dropping the HTTP waiter detaches the task without
/// releasing its resources. A join failure returns HTTP 500.
async fn spawn_admitted_and_await<F>(
    thread_pool: &tokio::runtime::Handle,
    admission: SpawnAdmission,
    f: F,
) -> hyper::Result<hyper::Response<Body>>
where
    F: Future<Output = hyper::Result<hyper::Response<Body>>> + Send + 'static,
{
    thread_pool
        .spawn(tikv_util::init_task_local(async move {
            let _admission = admission;
            f.await
        }))
        .await
        .unwrap_or_else(|err| {
            error!("worker task failed"; "err" => %err);
            http_response!(StatusCode::INTERNAL_SERVER_ERROR, err.to_string())
        })
}

async fn handle_compaction(
    ctx: Arc<Context>,
    req: Request<Body>,
) -> hyper::Result<hyper::Response<Body>> {
    // Parse the request body to get the compaction request.
    let Some(body_bytes) =
        receive_body_while_accepting(&ctx.lifecycle, hyper::body::to_bytes(req.into_body())).await
    else {
        return http_response!(StatusCode::SERVICE_UNAVAILABLE, "worker is draining");
    };
    let result: Result<CompactionRequest, _> = serde_json::from_slice(&body_bytes?);
    if let Err(err) = &result {
        return http_response!(http::StatusCode::BAD_REQUEST, err.to_string());
    }
    let comp_req = result.unwrap();

    let keyspace_id = 0; // Keyspace is not supported yet.
    // Try to acquire a permit with timeout
    let timeout = ctx.compaction_limiter.wait_timeout();
    let res =
        tokio::time::timeout(timeout, ctx.compaction_limiter.acquire_permit(keyspace_id)).await;

    match res {
        Ok(Ok(permit)) => {
            fail::fail_point!("worker_compaction_after_admission");
            // Reuse the permit's lifecycle admission even if admission has closed.
            spawn_admitted_and_await(
                &ctx.thread_pool,
                SpawnAdmission::Permit { _permit: permit },
                handle_compaction_internal(ctx.clone(), comp_req),
            )
            .await
        }
        Ok(Err(PermitError::Closed)) => {
            REMOTE_COMPACT_FAILED_REQUESTS_COUNTER_VEC.draining.inc();
            http_response!(StatusCode::SERVICE_UNAVAILABLE, "worker is draining")
        }
        Ok(Err(PermitError::QueueFull)) => {
            REMOTE_COMPACT_FAILED_REQUESTS_COUNTER_VEC.queue_full.inc();
            http_response!(
                http::StatusCode::SERVICE_UNAVAILABLE,
                "compaction request wait queue is full"
            )
        }
        Err(_) => {
            // Timeout
            REMOTE_COMPACT_FAILED_REQUESTS_COUNTER_VEC
                .wait_timeout
                .inc();
            http_response!(http::StatusCode::SERVICE_UNAVAILABLE, "wait permit timeout")
        }
    }
}

// Extract common compaction processing logic into a separate function
async fn handle_compaction_internal(
    ctx: Arc<Context>,
    comp_req: CompactionRequest,
) -> hyper::Result<hyper::Response<Body>> {
    REMOTE_COMPACT_PROCESSING_REQUESTS_COUNTER.inc();
    defer! {
        REMOTE_COMPACT_PROCESSING_REQUESTS_COUNTER.dec()
    }

    let handle_start = Instant::now_coarse();
    let allocator = Arc::new(PdIdAllocator::new(ctx.pd.clone()));
    fail::fail_point!("worker_compaction_before_execute");
    let resp = execute_remote_compaction(ctx, comp_req, allocator).await;

    if resp.is_ok() && resp.as_ref().unwrap().status().is_success() {
        // Record processing time histogram
        REMOTE_COMPACT_REQ_HANDLE_HISTOGRAM
            .observe(handle_start.saturating_elapsed().as_secs_f64());
    }

    resp
}

/// Decides whether a compaction reads its inputs by segment. `Err` carries why
/// not, or `None` when the feature is off or the shape never has streamed
/// inputs, which is not counted. `open_inputs` can still fall back for a file
/// before `old_kv_size`.
fn pick_segment_fetcher(
    comp_req: &CompactionRequest,
    streaming_config: &CompactionStreamingConfig,
    segment_fetcher: &SegmentFetcher,
) -> Result<SegmentFetcher, Option<StreamingDecision>> {
    let can_stream = matches!(
        comp_req.compaction_tp,
        CompactionType::L0(_) | CompactionType::L1Plus(_) | CompactionType::Major(_)
    );
    if !streaming_config.enabled || !can_stream {
        return Err(None);
    }
    let streamed_metas = comp_req.streamed_input_metas();
    if streamed_metas.is_empty() {
        return Err(Some(StreamingDecision::no_streamable_input));
    }
    // See `min_streamed_input_size` for why small requests read whole.
    if streamed_metas.size() < streaming_config.min_streamed_input_size.0 {
        return Err(Some(StreamingDecision::below_min_streamed_input_size));
    }
    Ok(segment_fetcher.clone())
}

/// One stage of the compaction's memory admission.
fn acquire_compaction_memory(
    memory_limiter: &MemoryLimiter,
    request_size: u64,
    stage: RemoteCompactMemoryLimitStage,
    tag: &str,
) -> Result<MemoryLimiterGuard, hyper::Response<hyper::Body>> {
    memory_limiter
        .acquire(request_size)
        .map_err(|exceeded_size| {
            ENGINE_REMOTE_COMPACT_EXCEED_MEMORY_LIMIT_COUNTER_VEC
                .get(stage)
                .inc();
            warn!("compaction memory limit exceeded";
              "tag" => tag,
              "stage" => stage.get_str(),
              "request_size" => request_size,
              "exceeded" => exceeded_size,
              "limiter" => ?memory_limiter);
            hyper::Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(hyper::Body::from("memory limit exceeded"))
                .unwrap()
        })
}

/// What a compaction reserves once it knows whether it has streamed inputs. A
/// streaming request keeps its measured figure even above `input_size * 2`,
/// because that figure sizes what its output builder holds and the 2x does not.
/// Clamped to the limiter's capacity, so an oversized request runs alone on an
/// idle pod instead of being refused on every retry. If it then outgrows the
/// pod, the OOM is the accepted cost: never compacting the range is worse.
fn compaction_reservation(
    comp_req: &CompactionRequest,
    max_inflight_upload_size: u64,
    streamed_inputs: Option<&StreamedInputs>,
    limiter_capacity: u64,
) -> u64 {
    let size = comp_req.estimated_peak_memory(max_inflight_upload_size, streamed_inputs);
    if streamed_inputs.is_some() {
        size.min(limiter_capacity)
    } else {
        size
    }
}

/// Reserves the compaction's memory and opens its streamed inputs. The lower
/// bound comes first, so a full pod answers 503 before downloading any meta
/// tail; the measured figure follows once the inputs are open.
async fn reserve_memory_and_open_inputs(
    ctx: &Context,
    comp_req: &CompactionRequest,
) -> Result<(Option<StreamedInputs>, [MemoryLimiterGuard; 2]), hyper::Response<hyper::Body>> {
    let tag = comp_req.get_tag();
    let picked = pick_segment_fetcher(
        comp_req,
        &ctx.config.compaction_streaming,
        &ctx.segment_fetcher,
    );
    let (segment_fetcher, mut decision) = match picked {
        Ok(fetcher) => (Some(fetcher), Some(StreamingDecision::streamed)),
        Err(reason) => (None, reason),
    };
    let max_inflight_upload_size = ctx.config.compaction_limiter.max_inflight_upload_size.0;
    let unmeasured = segment_fetcher.is_some().then(StreamedInputs::unmeasured);
    let capacity = ctx.memory_limiter.capacity();
    // Neither outcome reserves less: a fallback takes `input_size * 2`.
    let lower_bound = compaction_reservation(
        comp_req,
        max_inflight_upload_size,
        unmeasured.as_ref(),
        capacity,
    )
    .min(comp_req.input_size * 2);
    let lower_bound_guard = acquire_compaction_memory(
        &ctx.memory_limiter,
        lower_bound,
        RemoteCompactMemoryLimitStage::lower_bound,
        &tag,
    )?;

    // Opened here rather than inside the compaction so the reservation can
    // measure the real segment and block sizes.
    let streamed_inputs = match segment_fetcher {
        Some(fetcher) => {
            let opts = dfs::Options::default().with_shard(comp_req.shard_id, comp_req.shard_ver);
            let segment_size = ctx.config.ia.segment_size as u64;
            let inputs = open_inputs(&fetcher, segment_size, comp_req, opts)
                .await
                .map_err(|e| {
                    error!("failed to open compaction inputs"; "tag" => &tag, "err" => %e);
                    hyper::Response::builder()
                        .status(StatusCode::INTERNAL_SERVER_ERROR)
                        .body(format!("failed to open compaction inputs: {}", e).into())
                        .unwrap()
                })?;
            if inputs.is_none() {
                decision = Some(StreamingDecision::no_old_kv_size);
            }
            inputs
        }
        None => None,
    };
    // The same estimate with the opened inputs. It never drops below
    // `lower_bound` (kvengine's monotonicity test pins that), so the guard below
    // takes only the difference and the two guards together hold `measured`.
    let measured = compaction_reservation(
        comp_req,
        max_inflight_upload_size,
        streamed_inputs.as_ref(),
        capacity,
    );
    // A streaming figure at exactly the capacity is the clamp's.
    if streamed_inputs.is_some() && measured == capacity {
        decision = Some(StreamingDecision::streamed_clamped);
    }
    let measured_guard = acquire_compaction_memory(
        &ctx.memory_limiter,
        measured - lower_bound,
        RemoteCompactMemoryLimitStage::measured,
        &tag,
    )?;
    // Counted once admitted, so a 503 and its retries count once.
    if let Some(decision) = decision {
        ENGINE_COMPACTION_STREAMING_DECISION_TOTAL
            .get(decision)
            .inc();
    }
    Ok((streamed_inputs, [lower_bound_guard, measured_guard]))
}

/// Execute a remote compaction request submitted by a tikv node.
///
/// Runs preparation and `local_compact` in the admitted worker task.
/// Vector-index permits and memory guards stay owned here until execution
/// finishes, even if the HTTP waiter disconnects.
async fn execute_remote_compaction(
    ctx: Arc<Context>,
    comp_req: CompactionRequest,
    id_allocator: Arc<dyn IdAllocator>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    tikv_util::set_current_region(comp_req.shard_id);
    let dfs = ctx.dfs.clone();
    let compression_lvl = ctx.compression_lvl;
    let checksum_type = ctx.checksum_type;
    let master_key = ctx.master_key.clone();

    if comp_req.compactor_version > CURRENT_COMPACTOR_VERSION {
        warn!(
            "received incompatible compactor-version({}). Upgrade tikv-worker (version:{}). Request: {:?}",
            comp_req.compactor_version, CURRENT_COMPACTOR_VERSION, comp_req,
        );
        let err_str = format!("incompatible compactor version ({CURRENT_COMPACTOR_VERSION})");
        return Ok(hyper::Response::builder()
            .status(INCOMPATIBLE_COMPACTOR_ERROR_CODE)
            .body(err_str.into())
            .unwrap());
    }

    if comp_req.input_size == 0 {
        warn!("input_size not set: {:?}", comp_req);
        // TODO: `debug_assert!(false)`.
    }

    // Vector-index throttle (only for `CompactionType::VectorIndex`): tries a
    // non-blocking permit acquire; returns HTTP 503 immediately on failure so
    // the tikv node can retry another worker instance.
    let _vector_index_permit =
        if let CompactionType::VectorIndex(vec_idx_update) = &comp_req.compaction_tp {
            // Try acquire permit without waiting. If failed, return ASAP to make the client
            // retry request to another worker instance.
            match ctx.compaction_limiter.try_acquire_vector_index_permit() {
                Ok(permit) => Some(permit),
                Err(_) => {
                    let err_str = "vector index compaction requests throttled";
                    warn!("{}: {:?}", err_str, vec_idx_update);
                    let body = hyper::Body::from(err_str);
                    return Ok(hyper::Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(body)
                        .unwrap());
                }
            }
        } else {
            None
        };

    let (streamed_inputs, _mem_limiter_guards) =
        match reserve_memory_and_open_inputs(&ctx, &comp_req).await {
            Ok(admitted) => admitted,
            Err(resp) => return Ok(resp),
        };
    let max_inflight_upload_size = ctx.config.compaction_limiter.max_inflight_upload_size.0;

    let encryption_key = if !comp_req.exported_encryption_meta.is_empty() {
        match cloud_encryption::current_data_key_from_encryption_meta_bytes(
            ctx.encryption_key_manager.clone(),
            &comp_req.exported_encryption_meta,
            Some(comp_req.keyspace_id()),
        ) {
            Ok(key) => Some(key),
            Err(e) => {
                let is_retryable = e.is_retryable();
                warn!(
                    "failed to parse exported encryption meta in remote compaction request";
                    "tag" => comp_req.get_tag(),
                    "keyspace_id" => comp_req.keyspace_id(),
                    "err" => %e,
                );
                if is_retryable {
                    return Ok(hyper::Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(format!("encryption key is not ready: {}", e).into())
                        .unwrap());
                } else {
                    return Ok(hyper::Response::builder()
                        .status(StatusCode::BAD_REQUEST)
                        .body(format!("invalid exported encryption meta: {}", e).into())
                        .unwrap());
                }
            }
        }
    } else if !comp_req.exported_encryption_key.is_empty() {
        Some(
            master_key
                .decrypt_encryption_key(&comp_req.exported_encryption_key)
                .unwrap(),
        )
    } else {
        None
    };
    let comp_ctx = CompactionCtx {
        req: Arc::new(comp_req),
        dfs,
        compression_lvl,
        id_allocator,
        encryption_key,
        local_dirs: vec![],
        for_restore: false,
        checksum_type,
        columnar_meta_cache: ctx.columnar_meta_cache.clone(),
        streamed_inputs,
        max_inflight_upload_size,
    };

    match local_compact(&comp_ctx).await {
        Ok(cs) => {
            // serialized as `pb::ChangeSet` in the HTTP response body.
            let data = cs.write_to_bytes().unwrap();
            Ok(hyper::Response::builder()
                .status(StatusCode::OK)
                .body(data.into())
                .unwrap())
        }
        Err(e) => {
            let err_str = e.to_string();
            error!("compaction failed {}", err_str);
            let (status, body) = match &e {
                kvengine::Error::TableError(kvengine::table::Error::SchemaOutOfDate(info)) => (
                    SCHEMA_OUT_OF_DATE_ERROR_CODE,
                    hyper::Body::from(serde_json::to_string(info).unwrap()),
                ),
                _ => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    hyper::Body::from(err_str),
                ),
            };
            Ok(hyper::Response::builder()
                .status(status)
                .body(body)
                .unwrap())
        }
    }
}

pub(crate) fn memory_pressure_response() -> hyper::Response<hyper::Body> {
    crate::common::make_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "worker memory usage reached high water",
    )
}

/// Keeps a request or response's memory charge until its last byte view drops.
struct CoprocessorBuffer {
    data: Bytes,
    _memory_guard: MemoryLimiterGuard,
}

impl AsRef<[u8]> for CoprocessorBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

async fn read_coprocessor_body(
    mut body: Body,
    limiter: &MemoryLimiter,
    ia_ctx: &IaCtx,
) -> Result<Bytes, Response<Body>> {
    let receive = async {
        let (received, length) = match body.size_hint().exact() {
            Some(length) => (None, length),
            None => {
                // Older HTTPS clients lose the size hint in their body bridge.
                // Bound reception, then charge before decoding or queuing.
                let data = collect_coprocessor_body(&mut body, limiter.capacity()).await?;
                let length = data.len() as u64;
                (Some(data), length)
            }
        };
        let admission = match ia_ctx {
            IaCtx::Enabled(manager, _) => manager.acquire_memory(length, limiter).await,
            _ => limiter.acquire(length),
        };
        let memory_guard = admission.map_err(|_| {
            REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.memory_limiter.inc();
            crate::common::make_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "worker memory budget exhausted by request body",
            )
        })?;
        let data = match received {
            Some(data) => data,
            None => collect_coprocessor_body(&mut body, length).await?,
        };
        Ok(Bytes::from_owner(CoprocessorBuffer {
            data,
            _memory_guard: memory_guard,
        }))
    };
    tokio::time::timeout(DEFAULT_COP_TIMEOUT, receive)
        .await
        .map_err(|_| {
            REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC
                .body_read_timeout
                .inc();
            crate::common::make_response(StatusCode::SERVICE_UNAVAILABLE, "body read timeout")
        })?
}

async fn collect_coprocessor_body(body: &mut Body, limit: u64) -> Result<Bytes, Response<Body>> {
    let length = body.size_hint().exact();
    let mut first = Bytes::new();
    let mut buffer = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk.map_err(|_| {
            crate::common::make_response(StatusCode::BAD_REQUEST, "failed to read request body")
        })?;
        if chunk.len() as u64 > limit - (first.len() + buffer.len()) as u64 {
            let status = if length.is_some() {
                StatusCode::BAD_REQUEST
            } else {
                REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.memory_limiter.inc();
                StatusCode::SERVICE_UNAVAILABLE
            };
            return Err(crate::common::make_response(
                status,
                "request body exceeds length limit",
            ));
        }
        if chunk.is_empty() {
            continue;
        }
        if buffer.is_empty() && first.is_empty() {
            first = chunk;
            continue;
        }
        let reservation = if let Some(length) = length {
            let capacity = usize::try_from(length).unwrap_or(usize::MAX);
            buffer.try_reserve_exact(capacity - buffer.len())
        } else {
            buffer.try_reserve(first.len() + chunk.len())
        };
        reservation.map_err(|_| {
            REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC
                .body_allocation_failure
                .inc();
            crate::common::make_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "failed to allocate request body",
            )
        })?;
        buffer.extend_from_slice(&first);
        first = Bytes::new();
        buffer.extend_from_slice(&chunk);
    }
    let data = if buffer.is_empty() {
        first
    } else {
        buffer.into()
    };
    if length.is_some_and(|length| data.len() as u64 != length) {
        return Err(crate::common::make_response(
            StatusCode::BAD_REQUEST,
            "body length mismatch",
        ));
    }
    Ok(data)
}

async fn handle_coprocessor(
    ctx: Arc<Context>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let (parts, body) = req.into_parts();
    // Reject new requests before allocating their buffered body.
    if ctx.memory_pressure() {
        REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.memory_limiter.inc();
        record_remote_cop_outcome(
            RemoteCopRequestType::Unknown,
            RemoteCopRequestOutcome::failure,
        );
        return Ok(memory_pressure_response());
    }
    let Some(body) = receive_body_while_accepting(
        &ctx.lifecycle,
        read_coprocessor_body(body, &ctx.memory_limiter, &ctx.ia_ctx),
    )
    .await
    else {
        return Ok(coprocessor_draining_response());
    };
    let body = match body {
        Ok(body) => body,
        Err(response) => {
            if response.status().is_server_error() {
                record_remote_cop_outcome(
                    RemoteCopRequestType::Unknown,
                    RemoteCopRequestOutcome::failure,
                );
            }
            return Ok(response);
        }
    };
    let cancellation = CancellationToken::new();
    let cancel_on_disconnect = cancellation.clone();
    defer! {{
        cancel_on_disconnect.cancel();
        fail::fail_point!("worker_cop_http_waiter_dropped");
    }}
    // Snapshot construction can own non-abortable blocking file operations.
    // The fair pool retains their owners until preparation drains. Queued
    // requests and the subsequent prefetch/scan stages can be cancelled.
    fail::fail_point!("worker_cop_before_http_admission");
    let Some(work) = ctx.lifecycle.try_admit() else {
        return Ok(coprocessor_draining_response());
    };
    spawn_admitted_and_await(
        &ctx.thread_pool,
        SpawnAdmission::AcceptedWork { _work: work },
        handle_remote_coprocessor(ctx.clone(), parts, body, cancellation),
    )
    .await
}

async fn handle_load_data(
    ctx: Arc<Context>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let load_data_manager = ctx.load_manager.clone();
    let (parts, body) = req.into_parts();
    let Some(body) =
        receive_body_while_accepting(&ctx.lifecycle, hyper::body::to_bytes(body)).await
    else {
        return http_response!(StatusCode::SERVICE_UNAVAILABLE, "worker is draining");
    };
    spawn_and_await(
        ctx.clone(),
        load_data::handle_load_data(load_data_manager, parts, body?),
    )
    .await
}

async fn handle_restore_keyspace(
    ctx: Arc<Context>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let br_manager = ctx.br_manager.clone();
    let (parts, _) = req.into_parts();
    spawn_and_await(
        ctx.clone(),
        native_br::handle_restore_keyspace(br_manager, parts),
    )
    .await
}

async fn handle_txn_chunk(
    ctx: Arc<Context>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    defer! {{
        fail::fail_point!("worker_txn_chunk_http_waiter_dropped");
    }}
    spawn_and_await(ctx.clone(), txn_chunk::handle_txn_chunk(ctx, req)).await
}

async fn handle_write_sst(
    ctx: Arc<Context>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    spawn_and_await(ctx.clone(), write_sst::handle_write_sst(ctx, req)).await
}

// Debug API to sleep for 5 seconds
#[cfg(debug_assertions)]
async fn handle_sleep(_ctx: Arc<Context>) -> hyper::Result<hyper::Response<hyper::Body>> {
    info!("sleep for 5 seconds");
    std::thread::sleep(Duration::from_secs(5));
    info!("sleep done");
    http_response!(http::StatusCode::OK, "OK")
}

#[cfg(debug_assertions)]
async fn handle_load_data_sleep(ctx: Arc<Context>) -> hyper::Result<hyper::Response<hyper::Body>> {
    let load_data_manager = ctx.load_manager.clone();
    spawn_and_await(ctx.clone(), async move {
        info!("sleep for 5 seconds on load-data worker runtime");
        tokio::time::sleep(Duration::from_secs(5)).await;
        drop(load_data_manager);
        info!("load-data worker runtime sleep done");
        http_response!(http::StatusCode::OK, "OK")
    })
    .await
}

/// Ref: https://docs.pingcap.com/tidb/stable/tidb-configuration-file/#copr-req-timeout-new-in-v750
pub(crate) const DEFAULT_COP_TIMEOUT: Duration = Duration::from_secs(60);
const COP_RESPONSE_CHUNK_SIZE: usize = 1024 * 1024;

/// Accounts completed results without discarding work when the budget is full.
/// Execution admission observes this charge; transmission holds no task permit.
pub(crate) fn make_coprocessor_response(
    response: &kvproto::coprocessor::Response,
    limiter: &MemoryLimiter,
) -> protobuf::ProtobufResult<Response<Body>> {
    let content_length = response.compute_size() as usize;
    let memory_guard = limiter.charge(content_length as u64);
    let mut data = Bytes::from_owner(CoprocessorBuffer {
        data: response.write_to_bytes()?.into(),
        _memory_guard: memory_guard,
    });
    let body = if content_length <= COP_RESPONSE_CHUNK_SIZE {
        Body::from(data)
    } else {
        let limiter = limiter.clone();
        Body::wrap_stream(futures::stream::iter(std::iter::from_fn(move || {
            if data.is_empty() {
                return None;
            }
            let chunk = if data.len() <= COP_RESPONSE_CHUNK_SIZE {
                // The final copy has its own allocation and charge. Shared
                // source slices retain the full source charge until drained.
                let memory_guard = limiter.charge(data.len() as u64);
                let chunk = Bytes::from_owner(CoprocessorBuffer {
                    data: Bytes::copy_from_slice(&data),
                    _memory_guard: memory_guard,
                });
                data = Bytes::new();
                chunk
            } else {
                data.split_to(COP_RESPONSE_CHUNK_SIZE)
            };
            Some(Ok::<_, Infallible>(chunk))
        })))
    };
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_LENGTH, content_length)
        .header(CONTENT_TYPE, CONTENT_TYPE_PROTOBUF)
        .body(body)
        .unwrap())
}

/// Records one terminal outcome and its failure reason across fair execution
/// and HTTP cancellation. OFF keeps its existing direct accounting.
#[derive(Clone)]
struct RemoteCopOutcomeRecorder {
    request_type: RemoteCopRequestType,
    recorded: Option<Arc<AtomicBool>>,
}

impl RemoteCopOutcomeRecorder {
    fn new(request_type: RemoteCopRequestType, fair_execution: bool) -> Self {
        Self {
            request_type,
            recorded: fair_execution.then(|| Arc::new(AtomicBool::new(false))),
        }
    }

    fn record_success(&self) {
        self.record(None);
    }

    fn record_failure(&self, reason: RemoteCopFailureType) {
        self.record(Some(reason));
    }

    fn record(&self, failure: Option<RemoteCopFailureType>) {
        fail::fail_point!("worker_cop_before_record_outcome");
        // The first terminal branch owns both counters. No data is published
        // through this flag, so atomic exclusion needs only relaxed ordering.
        if self
            .recorded
            .as_ref()
            .is_some_and(|recorded| recorded.swap(true, Ordering::Relaxed))
        {
            return;
        }
        let outcome = if let Some(reason) = failure {
            REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.get(reason).inc();
            RemoteCopRequestOutcome::failure
        } else {
            RemoteCopRequestOutcome::success
        };
        record_remote_cop_outcome(self.request_type, outcome);
        fail::fail_point!("worker_cop_after_record_outcome");
    }
}

/// Convert the dispatcher's wall-clock deadline once, before local admission.
pub(crate) fn coprocessor_deadline(
    headers: &hyper::HeaderMap,
    max_execution_ms: u64,
    start: Instant,
) -> Result<Deadline, &'static str> {
    let limit = if max_execution_ms == 0 {
        DEFAULT_COP_TIMEOUT
    } else {
        Duration::from_millis(max_execution_ms)
    };
    let local = start + limit;
    let mut values = headers.get_all(COP_DEADLINE_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(Deadline::new(local));
    };
    let invalid = "invalid coprocessor deadline";
    if values.next().is_some() || !value.as_bytes().iter().all(u8::is_ascii_digit) {
        return Err(invalid);
    }
    let ms = value
        .to_str()
        .map_err(|_| invalid)?
        .parse::<u64>()
        .map_err(|_| invalid)?;
    Ok(cap_dispatch_deadline(
        local,
        ms,
        Instant::now_coarse(),
        SystemTime::now(),
    ))
}

/// The wire budget already includes time since the handler started.
fn cap_dispatch_deadline(local: Instant, ms: u64, now: Instant, wall: SystemTime) -> Deadline {
    let elapsed = wall.duration_since(UNIX_EPOCH).unwrap_or_default();
    let remaining = Duration::from_millis(ms).saturating_sub(elapsed);
    Deadline::new(now + remaining.min(local.saturating_duration_since(now)))
}

// Return `StatusCode::SERVICE_UNAVAILABLE` to indicate that the request can be
// retried later.
async fn handle_remote_coprocessor(
    ctx: Arc<Context>,
    parts: Parts,
    req_body: Bytes,
    cancellation: CancellationToken,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let accept_pb = parts.headers.is_accept_protobuf();
    let decode_res = decode_remote_cop_request(req_body.chunk());
    if let Err(err) = decode_res {
        return http_response!(http::StatusCode::BAD_REQUEST, format!("{:?}", err));
    }
    let (req_data, mem_data, snap_data) = decode_res.unwrap();
    let mut cop_req = kvproto::coprocessor::Request::default();
    if let Err(err) = cop_req.merge_from_bytes(req_data) {
        return http_response!(http::StatusCode::BAD_REQUEST, format!("{:?}", err));
    }
    let cop_ctx = cop_req.get_context();
    let keyspace_id = cop_ctx.get_keyspace_id();
    let handle_start = Instant::now_coarse();
    let outcome = RemoteCopOutcomeRecorder::new(
        remote_cop_request_type(&cop_req),
        ctx.coprocessor_pool.is_some(),
    );
    REMOTE_COPR_RANGE_COUNT_HISTOGRAM.observe(cop_req.get_ranges().len() as f64);
    let tag = get_cop_req_tag(&cop_req);
    if ctx.config.black_list.rejects_request(&cop_req) {
        warn!("request rejected by blacklist"; "tag" => &tag);
        outcome.record_failure(RemoteCopFailureType::black_list);
        return http_response!(http::StatusCode::FORBIDDEN, "rejected");
    }
    let deadline = match coprocessor_deadline(
        &parts.headers,
        cop_ctx.get_max_execution_duration_ms(),
        handle_start,
    ) {
        Ok(deadline) => deadline,
        Err(message) => return http_response!(StatusCode::BAD_REQUEST, message),
    };
    let res = tokio::select! {
        biased;
        _ = cancellation.cancelled() => {
            return coprocessor_execution_error_response(
                ExecutionError::Cancelled,
                &outcome,
                accept_pb,
            );
        }
        res = async {
            // Tokio can grant a ready permit even when its timer has expired.
            let permit_timeout = deadline.check().map_err(|_| ExecutionError::Deadline)?;
            tokio::time::timeout(permit_timeout, async {
                if cop_req.get_tp() == REQ_TYPE_DAG {
                    ctx.coprocessor_limiter.acquire_dag_permit(keyspace_id).await
                } else {
                    ctx.coprocessor_limiter.acquire_permit(keyspace_id).await
                }
            })
            .await
            .map_err(|_| ExecutionError::Deadline)
        } => match res {
            Ok(res) => res,
            Err(err) => return coprocessor_execution_error_response(err, &outcome, accept_pb),
        },
    };
    if res.is_ok() {
        fail::fail_point!("worker_cop_after_permit");
    }
    // A ready permit or a capacity rejection can race the request timer.
    if !matches!(res, Err(PermitError::Closed)) && deadline.check().is_err() {
        return coprocessor_execution_error_response(ExecutionError::Deadline, &outcome, accept_pb);
    }
    match res {
        Ok(permit) => {
            let resource_tag = ctx.resource_tag_factory.new_tag(cop_req.get_context());
            let pool = ctx.coprocessor_pool.clone();
            let task_id = tikv::coprocessor::build_task_id(
                cop_req.get_start_ts(),
                cop_req.get_context().get_task_id(),
            );
            let req_len = req_body.len();
            let mem_data = req_body.slice_ref(mem_data);
            let snap_data = req_body.slice_ref(snap_data);
            drop(req_body);
            let dfs_remote_cache_addr = get_dfs_remote_cache_addr(&parts).map(str::to_owned);
            let tracker = pool.as_ref().map(|_| RemoteCopTracker::new(&cop_req));
            let previous_tracker = get_tls_tracker_token();
            if let Some(tracker) = &tracker {
                set_tls_tracker_token(tracker.0);
            }
            let task_outcome = outcome.clone();
            let build = move |control: Option<ExecutionControl>| {
                TrackedFuture::new(
                    async move {
                        let result = handle_remote_coprocessor_internal(
                            ctx,
                            cop_req,
                            req_len,
                            dfs_remote_cache_addr,
                            mem_data,
                            snap_data,
                            handle_start,
                            deadline,
                            tag,
                            accept_pb,
                            task_outcome,
                            permit,
                            tracker,
                            control.clone(),
                        )
                        .await;
                        if let Some(control) = control {
                            control.finish();
                        }
                        result
                    }
                    .in_resource_metering_tag(resource_tag),
                )
            };
            // Install request TLS before pool submission and on every worker poll.
            if let Some(pool) = pool {
                let request = pool.execute_request(keyspace_id, task_id, deadline, |control| {
                    build(Some(control))
                });
                let request = TrackedFuture::new(request);
                set_tls_tracker_token(previous_tracker);
                let result = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => Err(ExecutionError::Cancelled),
                    result = request => result,
                };
                match result.and_then(std::convert::identity) {
                    Ok(response) => Ok(response),
                    Err(
                        err @ ExecutionError::Pool(
                            tikv::read_pool::ReadPoolError::UnifiedReadPoolFull,
                        ),
                    ) => {
                        fail::fail_point!("worker_cop_pool_full");
                        let err = if deadline.check().is_err() {
                            ExecutionError::Deadline
                        } else {
                            err
                        };
                        coprocessor_execution_error_response(err, &outcome, accept_pb)
                    }
                    Err(err) => coprocessor_execution_error_response(err, &outcome, accept_pb),
                }
            } else {
                let request = build(None);
                set_tls_tracker_token(previous_tracker);
                match request.await {
                    Ok(response) => Ok(response),
                    Err(err) => coprocessor_execution_error_response(err, &outcome, accept_pb),
                }
            }
        }
        Err(PermitError::Closed) => {
            outcome.record_failure(RemoteCopFailureType::draining);
            http_response!(StatusCode::SERVICE_UNAVAILABLE, "worker is draining")
        }
        Err(PermitError::QueueFull) => {
            outcome.record_failure(RemoteCopFailureType::queue_full);
            coprocessor_capacity_rejection("coprocessor permits exhausted")
        }
    }
}

/// Mark unary admission failures caused by capacity exhaustion.
fn coprocessor_capacity_rejection(
    message: impl Into<Body>,
) -> hyper::Result<hyper::Response<Body>> {
    crate::metrics::COP_CAPACITY_REJECTIONS.inc();
    Ok(hyper::Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header(COP_BUSY_HEADER, COP_BUSY_PERMITS)
        .body(message.into())
        .unwrap())
}

fn coprocessor_error_response(
    err: tikv::coprocessor::Error,
    accept_pb: bool,
) -> hyper::Response<hyper::Body> {
    let response = hyper::Response::builder().status(StatusCode::INTERNAL_SERVER_ERROR);
    if accept_pb {
        let error = tikv::coprocessor::make_error_response(err);
        response
            .header(CONTENT_TYPE, CONTENT_TYPE_PROTOBUF)
            .body(hyper::Body::from(error.write_to_bytes().unwrap()))
            .unwrap()
    } else {
        response
            .body(hyper::Body::from(format!("{err:?}")))
            .unwrap()
    }
}

fn coprocessor_execution_error_response(
    err: ExecutionError,
    outcome: &RemoteCopOutcomeRecorder,
    accept_pb: bool,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    if matches!(err, ExecutionError::Deadline) {
        outcome.record_failure(RemoteCopFailureType::process_timeout);
        return Ok(coprocessor_error_response(
            tikv::coprocessor::Error::DeadlineExceeded,
            accept_pb,
        ));
    }
    let (status, reason) = match err {
        ExecutionError::Pool(tikv::read_pool::ReadPoolError::UnifiedReadPoolFull) => (
            StatusCode::SERVICE_UNAVAILABLE,
            RemoteCopFailureType::queue_full,
        ),
        ExecutionError::Panicked | ExecutionError::Pool(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            RemoteCopFailureType::process_error,
        ),
        ExecutionError::Cancelled => (
            StatusCode::SERVICE_UNAVAILABLE,
            RemoteCopFailureType::cancelled,
        ),
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
            RemoteCopFailureType::process_error,
        ),
    };
    outcome.record_failure(reason);
    fail::fail_point!("worker_cop_after_record_execution_error");
    if matches!(
        err,
        ExecutionError::Pool(tikv::read_pool::ReadPoolError::UnifiedReadPoolFull)
    ) {
        return coprocessor_capacity_rejection(err.to_string());
    }
    http_response!(status, err.to_string())
}

struct RemoteCopTracker(TrackerToken);

impl RemoteCopTracker {
    fn new(request: &kvproto::coprocessor::Request) -> Self {
        Self(
            GLOBAL_TRACKERS.insert(tracker::Tracker::new(RequestInfo::new(
                request.get_context(),
                RequestType::Unknown,
                request.start_ts,
            ))),
        )
    }
}

impl Drop for RemoteCopTracker {
    fn drop(&mut self) {
        // The handler owns the tracker through its final poll, including
        // cancellation. Publish that poll before removing the tracker entry.
        tikv::read_pool::sync_read_pool_metrics_to_current_tracker(true);
        GLOBAL_TRACKERS.remove(self.0);
    }
}

async fn handle_remote_coprocessor_internal(
    ctx: Arc<Context>,
    mut cop_req: kvproto::coprocessor::Request,
    req_len: usize,
    dfs_remote_cache_addr: Option<String>,
    mem_data: Bytes,
    snap_data: Bytes,
    handle_start: Instant,
    deadline: Deadline,
    tag: String,
    accept_pb: bool,
    outcome: RemoteCopOutcomeRecorder,
    permit: Permit,
    tracker: Option<RemoteCopTracker>,
    control: Option<ExecutionControl>,
) -> Result<hyper::Response<hyper::Body>, ExecutionError> {
    // Queued requests retain their body. Recheck before snapshot construction
    // allocates decoded snapshot data and memtables, with or without a fair pool.
    if ctx.memory_pressure() {
        outcome.record_failure(RemoteCopFailureType::memory_limiter);
        return Ok(memory_pressure_response());
    }
    // Snapshot construction awaits non-abortable blocking file operations
    // (txn files and IA metadata). Keep their resource owners until it drains.
    if let Some(control) = &control {
        control.begin_preparation();
    }
    let _permit = permit;
    REMOTE_COPR_PROCESSING_REQ_COUNTER.inc();
    defer! {
        REMOTE_COPR_PROCESSING_REQ_COUNTER.dec()
    }

    match set_topn_paging_size(&mut cop_req, ctx.config.cop_topn_max_pushdown_rows) {
        Ok(true) => REMOTE_COPR_TOPN_PAGING_REWRITE_TOTAL.inc(),
        Ok(false) => {}
        Err(err) => {
            outcome.record_failure(RemoteCopFailureType::process_error);
            return Ok(coprocessor_error_response(err, accept_pb));
        }
    }
    let req_type = cop_req.get_tp();
    let query_digest = decode_query_digest(cop_req.get_context().get_resource_group_tag());
    let snap_start = Instant::now_coarse();
    let mut snap_ctx = ctx.get_snap_ctx(dfs_remote_cache_addr.as_deref());
    snap_ctx.prepare_on_caller = control.is_some();
    let mem_limiter = ctx.memory_limiter.clone();
    fail::fail_point!("worker_cop_before_snapshot");
    let snap_access_res =
        SnapAccess::construct_snapshot(&tag, &snap_ctx, &mem_data, &snap_data, mem_limiter).await;
    if let Some(control) = &control {
        // Preparation has drained even on error. Honor cancellation/deadline
        // before recording a snapshot failure or starting prefetch.
        control.finish_preparation()?;
    }
    if let Err(err) = snap_access_res.as_ref() {
        let (status_code, reason) = if matches!(err, kvengine::Error::MemoryLimitExceeded(_)) {
            (
                http::StatusCode::SERVICE_UNAVAILABLE,
                RemoteCopFailureType::memory_limiter,
            )
        } else {
            (
                http::StatusCode::INTERNAL_SERVER_ERROR,
                RemoteCopFailureType::snapshot_error,
            )
        };
        outcome.record_failure(reason);
        return http_response!(status_code, format!("{:?}", err));
    }
    if control.is_none() && deadline.check().is_err() {
        info!("construct snapshot timeout"; "tag" => tag);
        outcome.record_failure(RemoteCopFailureType::snapshot_timeout);
        return http_response!(
            http::StatusCode::SERVICE_UNAVAILABLE,
            "construct snapshot timeout"
        );
    }
    let (snap_access, mem_limiter_guard) = snap_access_res.unwrap();
    drop(mem_data);
    drop(snap_data);
    // OFF retains its historical accounting boundary: snapshot preparation
    // does not contribute to the request's IA scan details.
    let tracker = tracker.unwrap_or_else(|| RemoteCopTracker::new(&cop_req));
    let tracker_token = tracker.0;
    let on_fair_pool = control.is_some();

    let tracked = async move {
        let _tracker = tracker;
        tikv_util::cooperative_checkpoint().await;
        let prefetch_start = Instant::now_coarse();
        let mut prefetched_segments = Vec::new();
        if matches!(req_type, REQ_TYPE_DAG if ctx.ia_ctx.is_enabled()) {
            // ON polls the DFS future inline. Dropping prefetch cancels IO
            // together with its permits, so it needs no preparation shield.
            fail::fail_point!("worker_cop_before_prefetch");
            let prefetch_result = tikv::coprocessor::prefetch_ia_remote_segments(
                &tag,
                &snap_ctx,
                &snap_access,
                cop_req.get_ranges(),
                deadline,
            )
            .await;
            match prefetch_result {
                Ok((cache_hit, retained)) => {
                    prefetched_segments = retained;
                    if let Some(cache_hit) = cache_hit {
                        REMOTE_COPR_PREFETCH_CACHE_HIT_PERCENT_HISTOGRAM.observe(cache_hit * 100.0);
                    }
                }
                Err(err) => {
                    if on_fair_pool && matches!(err, tikv::coprocessor::Error::DeadlineExceeded) {
                        return Err(ExecutionError::Deadline);
                    }
                    error!("{} prefetch failed, error {:?}", tag, err);
                    let reason = if matches!(err, tikv::coprocessor::Error::DeadlineExceeded) {
                        RemoteCopFailureType::prefetch_timeout
                    } else {
                        RemoteCopFailureType::prefetch_error
                    };
                    outcome.record_failure(reason);
                    // Encode as a coprocessor pb error so DeadlineExceeded maps
                    // to a server_is_busy region error and tidb-server retries.
                    if accept_pb {
                        let cop_resp = tikv::coprocessor::make_error_response(err);
                        let body = hyper::Body::from(cop_resp.write_to_bytes().unwrap());
                        return Ok(hyper::Response::builder()
                            .status(http::StatusCode::INTERNAL_SERVER_ERROR)
                            .header(CONTENT_TYPE, CONTENT_TYPE_PROTOBUF)
                            .body(body)
                            .unwrap());
                    }
                    return http_response!(
                        http::StatusCode::INTERNAL_SERVER_ERROR,
                        format!("prefetch segments failed: {:?}", err)
                    );
                }
            }
            if let Some(control) = &control {
                control.check()?;
            } else if deadline.check().is_err() {
                info!("prefetch timeout"; "tag" => tag);
                outcome.record_failure(RemoteCopFailureType::prefetch_timeout);
                return http_response!(
                    http::StatusCode::SERVICE_UNAVAILABLE,
                    "prefetch segments timeout"
                );
            }
        }
        tikv_util::cooperative_checkpoint().await;
        fail::fail_point!("worker_cop_before_process");
        let snap = RegionSnapshot::from_snapshot(snap_access, None);
        let process_start = Instant::now_coarse();
        deadline.check().map_err(|_| ExecutionError::Deadline)?;
        fail::fail_point!("worker_cop_before_execute");
        let result = tikv::coprocessor::parse_request_and_handle_remote_cop(
            cop_req,
            None,
            deadline,
            ctx.config.cop_max_resp_size.0,
            snap,
        )
        .await;
        drop(prefetched_segments);
        drop(mem_limiter_guard);
        tikv_util::cooperative_checkpoint().await;
        if let Err(err) = result {
            // IA exhaustion aborts execution with MemoryQuotaExceeded; legacy
            // strict-file-quota errors arrive as Other(String). Both return
            // HTTP 503 for remote_dispatcher to retry with backoff.
            if matches!(err, tikv::coprocessor::Error::MemoryQuotaExceeded)
                || is_strict_file_memory_quota_err(&err)
            {
                warn!("remote coprocessor hit memory quota limit";
                    "tag" => &tag,
                    "err" => ?err,
                );
                outcome.record_failure(RemoteCopFailureType::memory_limiter);
                let body = hyper::Body::from(format!("{}", err));
                return Ok(hyper::Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .body(body)
                    .unwrap());
            }
            if !matches!(err, tikv::coprocessor::Error::Panicked) {
                error!("{} remote coprocessor failed, error {:?}", tag, err);
            }
            let reason = if matches!(&err, tikv::coprocessor::Error::DeadlineExceeded) {
                RemoteCopFailureType::process_timeout
            } else {
                RemoteCopFailureType::process_error
            };
            outcome.record_failure(reason);
            return Ok(coprocessor_error_response(err, accept_pb));
        }

        let finish_time = Instant::now_coarse();
        let permit_wait_duration = snap_start.saturating_duration_since(handle_start);
        let snap_duration = prefetch_start.saturating_duration_since(snap_start);
        let prefetch_duration = process_start.saturating_duration_since(prefetch_start);
        let process_duration = finish_time.saturating_duration_since(process_start);
        let handle_duration = finish_time.saturating_duration_since(handle_start);
        let result = result.unwrap();
        REMOTE_COPR_SNAPSHOT_HISTOGRAM.observe(snap_duration.as_secs_f64());
        REMOTE_COPR_PREFETCH_HISTOGRAM.observe(prefetch_duration.as_secs_f64());
        REMOTE_COPR_PROCESS_HISTOGRAM.observe(process_duration.as_secs_f64());
        REMOTE_COPR_REQ_HANDLE_HISTOGRAM.observe(handle_duration.as_secs_f64());
        record_remote_cop_scan_stats(result.scan_stats);
        let mut response = result.response;
        // Include the current scan poll. Encoding below belongs to this task
        // too, but cannot be included in a response already being serialized.
        tikv::read_pool::sync_read_pool_metrics_to_current_tracker(false);
        with_tls_tracker(|tracker| {
            if let Some(details) = tracker.read_pool_task_details() {
                response
                    .mut_exec_details_v2()
                    .set_read_pool_task_details(details);
            }
        });
        // process_duration includes queue and asynchronous IO waits. Report
        // cumulative queue wait and active poll times separately.
        let pool_details = response.get_exec_details_v2().get_read_pool_task_details();
        let queue_wait_duration = Duration::from_nanos(pool_details.get_total_queue_wait_nanos());
        let poll_wall_duration = Duration::from_nanos(pool_details.get_poll_wall_nanos());
        let poll_cpu_duration = Duration::from_nanos(pool_details.get_poll_cpu_nanos());
        info!(
            "finished remote coprocessor";
            "tag" => &tag,
            "query_digest" => &query_digest,
            "req_size" => req_len,
            "resp_size" => response.data.len(),
            "deadline" => ?deadline,
            "permit_wait_duration" => ?permit_wait_duration,
            "snap_duration" => ?snap_duration,
            "prefetch_duration" => ?prefetch_duration,
            "process_duration" => ?process_duration,
            "fair_queue_enabled" => pool_details.get_fair_queue_enabled(),
            "queue_wait_duration" => ?queue_wait_duration,
            "poll_wall_duration" => ?poll_wall_duration,
            "poll_cpu_duration" => ?poll_cpu_duration,
            "handle_duration" => ?handle_duration,
        );

        match req_type {
            REQ_TYPE_DAG => {
                REMOTE_COPR_DAG_REQ_COUNTER.inc();
                REMOTE_COPR_DAG_RESP_SIZE.inc_by(response.data.len() as u64);
            }
            REQ_TYPE_ANALYZE => {
                REMOTE_ANALYZE_REQ_COUNTER.inc();
                REMOTE_ANALYZE_RESP_SIZE.inc_by(response.data.len() as u64);
            }
            REQ_TYPE_CHECKSUM => {
                REMOTE_CHECKSUM_REQ_COUNTER.inc();
                REMOTE_CHECKSUM_RESP_SIZE.inc_by(response.data.len() as u64);
            }
            _ => {}
        }
        fail::fail_point!("worker_cop_before_encode_response");
        match make_coprocessor_response(&response, &ctx.memory_limiter) {
            Ok(mut response) => {
                if let Some(control) = &control {
                    control.check()?;
                }
                if req_type == REQ_TYPE_DAG {
                    response.headers_mut().insert(
                        COP_READ_KEYS_HEADER,
                        HeaderValue::from(result.scan_stats.read_keys),
                    );
                    response.headers_mut().insert(
                        COP_READ_BYTES_HEADER,
                        HeaderValue::from(result.scan_stats.read_bytes),
                    );
                }
                outcome.record_success();
                Ok(response)
            }
            Err(err) => {
                error!("{} serialize response failed, error {:?}", tag, err);
                outcome.record_failure(RemoteCopFailureType::response_encode_error);
                http_response!(
                    http::StatusCode::INTERNAL_SERVER_ERROR,
                    format!("{:?}", err)
                )
            }
        }
    };
    if on_fair_pool {
        tracked.await
    } else {
        let previous_tracker = get_tls_tracker_token();
        set_tls_tracker_token(tracker_token);
        let tracked = TrackedFuture::new(tracked);
        set_tls_tracker_token(previous_tracker);
        tracked.await
    }
}

/// Applies the compatibility TopN paging policy to remote requests from TiKV
/// versions that still send the paging sentinel. A zero threshold or a finite
/// page returns before decoding the nested DAG.
fn set_topn_paging_size(
    cop_req: &mut kvproto::coprocessor::Request,
    max_pushdown_rows: u64,
) -> Result<bool, tikv::coprocessor::Error> {
    if max_pushdown_rows == 0
        || cop_req.get_tp() != REQ_TYPE_DAG
        || cop_req.get_paging_size() != u32::MAX as u64
    {
        return Ok(false);
    }

    // This compatibility check decodes the DAG before the worker's normal
    // execution boundary. Leave parse errors to the canonical request parser.
    let data = cop_req.get_data();
    let paging_size = tikv_util::catch_cop_panic(|| {
        let mut dag = DagRequest::default();
        dag.merge_from_bytes(data).ok()?;
        large_topn_paging_size(&dag, max_pushdown_rows)
    })
    .map_err(|_| tikv::coprocessor::Error::Panicked)?;
    if let Some(paging_size) = paging_size {
        cop_req.set_paging_size(paging_size);
        return Ok(true);
    }
    Ok(false)
}

pub(crate) fn get_dfs_remote_cache_addr(parts: &http::request::Parts) -> Option<&str> {
    parts
        .headers
        .get(DFS_REMOTE_CACHE_ADDR_HEADER)?
        .to_str()
        .ok()
}

pub fn get_cop_req_tag(cop_req: &kvproto::coprocessor::Request) -> String {
    let cop_ctx = cop_req.get_context();
    let keyspace_id = cop_ctx.get_keyspace_id();
    let start_ts = cop_req.get_start_ts();
    let req_type = cop_req.get_tp();
    let req_type_str = match req_type {
        REQ_TYPE_DAG => "dag".to_string(),
        REQ_TYPE_ANALYZE => "analyze".to_string(),
        REQ_TYPE_CHECKSUM => "checksum".to_string(),
        _ => "".to_string(),
    };
    format!(
        "{} ks{}:{}:{}:{}",
        req_type_str,
        keyspace_id,
        cop_ctx.get_region_id(),
        cop_ctx.get_region_epoch().get_version(),
        start_ts,
    )
}

async fn handle_get_metrics(req: Request<Body>) -> hyper::Result<Response<Body>> {
    let gz_encoding = client_accept_gzip(&req);
    let metrics = if gz_encoding {
        // gzip can reduce the body size to less than 1/10.
        match dump_gzip(true) {
            Ok(metrics) => metrics,
            Err(e) => {
                warn!("gzip metrics export failed"; "err" => ?e);
                return http_response!(StatusCode::INTERNAL_SERVER_ERROR, "Metrics export failed");
            }
        }
    } else {
        dump(true).into_bytes()
    };
    let mut resp = Response::new(metrics.into());
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(TEXT_FORMAT));
    if gz_encoding {
        resp.headers_mut()
            .insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
    }
    Ok(resp)
}

// Reports whether the client accepts gzip compression. Adapted from Prometheus:
// https://github.com/prometheus/client_golang/blob/24172847e35ba46025c49d90b8846b59eb5d9ead/prometheus/promhttp/http.go#L367-L378
// Copyright 2016 The Prometheus Authors
// Modifications Copyright 2023 PingCAP, Inc.
fn client_accept_gzip(req: &Request<Body>) -> bool {
    let encoding = req
        .headers()
        .get(ACCEPT_ENCODING)
        .map(|enc| enc.to_str().unwrap_or_default())
        .unwrap_or_default();
    encoding
        .split(',')
        .map(|s| s.trim())
        .any(|s| s == "gzip" || s.starts_with("gzip;"))
}

// Detect strict-file-memory-quota wait timeouts. These surface as
// `Error::Other(String)` after passing through coprocessor / iterator layers,
// so we match on the Display string. The string is deliberately unique
// (component-prefixed) to avoid colliding with unrelated "memory" errors
// elsewhere in the stack. If you change `dfs::Error::MemoryQuotaWaitTimeout`'s
// Display, update the substring here.
//
// TODO: Replace string matching with a typed `MemoryQuotaExceeded` variant on
// `coprocessor::Error`.
pub(crate) fn is_strict_file_memory_quota_err<E: std::fmt::Display>(err: &E) -> bool {
    format!("{}", err).contains("strict file memory quota wait timeout")
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use flate2::read::GzDecoder;
    use kvproto::coprocessor::Request;
    use tikv_util::config::{ReadableDuration, ReadableSize};
    use tipb::{ExecType, Executor, TopN};

    use super::*;

    #[test]
    fn test_coprocessor_deadline_caps_worker_timeout() {
        let mut headers = hyper::HeaderMap::new();
        let start = Instant::now_coarse();
        let budget = |headers: &hyper::HeaderMap, ms| coprocessor_deadline(headers, ms, start);
        assert_eq!(
            budget(&headers, 0).unwrap().inner(),
            start + DEFAULT_COP_TIMEOUT
        );
        assert_eq!(
            budget(&headers, 150).unwrap().inner(),
            start + Duration::from_millis(150)
        );
        let now = start + Duration::from_millis(30);
        let local = start + Duration::from_millis(150);
        for (wall, left) in [(50, 120), (200, 50), (250, 0), (251, 0)] {
            let deadline =
                cap_dispatch_deadline(local, 250, now, UNIX_EPOCH + Duration::from_millis(wall));
            assert_eq!(deadline.inner(), now + Duration::from_millis(left));
        }
        headers.insert(COP_DEADLINE_HEADER, "250".parse().unwrap());
        headers.append(COP_DEADLINE_HEADER, "250".parse().unwrap());
        budget(&headers, 0).unwrap_err();
        for bad in ["", "-1", "invalid", "18446744073709551616"] {
            headers.insert(COP_DEADLINE_HEADER, bad.parse().unwrap());
            budget(&headers, 0).unwrap_err();
        }
    }

    #[test]
    fn test_draining_rejects_requests_except_liveness_metrics_and_debug() {
        let lifecycle = WorkerLifecycle::default();
        let routes = [
            ("/healthz", false),
            ("/metrics", false),
            ("/debug", false),
            ("/debug/", false),
            ("/debug/pprof/profile", false),
            ("/debug/sleep", false),
            ("/debug/load-data-sleep", false),
            ("/debug/unknown", false),
            ("/readyz", true),
            ("/compact", true),
            ("/coprocessor", true),
            ("/coprocessor/batch", true),
            ("/load_data", true),
            ("/txn_chunk", true),
            ("/write_sst", true),
            ("/cdc/unsafe_recover", true),
            ("/api/v1/backups", true),
            ("/api/v1/restore_keyspace/1", true),
            ("/healthz/", true),
            ("/metrics/", true),
            ("/debugger", true),
            ("/unknown", true),
        ];
        for (path, _) in routes {
            assert!(!should_reject_while_draining(&lifecycle, path), "{}", path);
        }

        lifecycle.close();
        for (path, rejected) in routes {
            assert_eq!(
                should_reject_while_draining(&lifecycle, path),
                rejected,
                "{}",
                path
            );
        }
        lifecycle.wait_drained();
        for (path, rejected) in routes {
            assert_eq!(
                should_reject_while_draining(&lifecycle, path),
                rejected,
                "{}",
                path
            );
        }
    }

    #[test]
    fn test_concurrent_coprocessor_bodies_reclaim_separate_reservations() {
        use kvengine::{
            dfs::{FileType, InMemFs, Options},
            ia::{types::FileSegmentIdent, util::IaConfig},
        };
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let dir = tempfile::TempDir::new().unwrap();
        let config = Config {
            data_dir: dir.path().to_str().unwrap().into(),
            ia_segment_store: crate::IaSegmentStore::Memory,
            ia: IaConfig {
                mem_cap: ReadableSize(4).into(),
                memory_main_queue_cap: ReadableSize(60).into(),
                segment_size: 1,
                freq_update_interval: ReadableDuration::millis(0),
                ..Default::default()
            },
            ..Default::default()
        };
        let fs = Arc::new(InMemFs::new());
        let limiter = MemoryLimiter::new(64, None);
        let ia_ctx = crate::create_ia_ctx(&config, fs.clone(), runtime.handle(), &limiter).unwrap();
        let IaCtx::Enabled(manager, _) = &ia_ctx else {
            panic!("expected memory store");
        };
        runtime.block_on(async {
            for id in 1..=48 {
                fs.create(id, Bytes::from_static(b"x"), Options::default())
                    .await
                    .unwrap();
                // Promote cache entries so the small queue does not trim them.
                for _ in 0..3 {
                    drop(
                        manager
                            .get_segment_handle(
                                FileSegmentIdent::new(id, 0, 1),
                                FileType::Sst,
                                0,
                                None,
                                true,
                                true,
                            )
                            .await
                            .unwrap(),
                    );
                    manager.flush_tasks(Duration::from_secs(5)).await.unwrap();
                }
            }
            assert_eq!(limiter.used(), 48);
            let occupied = limiter.acquire(16).unwrap();

            // Keep every admitted body alive: all sixteen need distinct quota
            // from reclaimable cache, not quota released by another request.
            let bodies = futures::future::join_all(
                (0..16).map(|_| read_coprocessor_body(Body::from(vec![0; 2]), &limiter, &ia_ctx)),
            )
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect::<Vec<_>>();
            assert_eq!(limiter.used(), 64);
            drop(bodies);

            // FIFO must own the next body's quota before its waiter resumes.
            // A real IA prefetch can then reclaim other cache, not this guard.
            let mut admission = Box::pin(read_coprocessor_body(
                Body::from(vec![0; 40]),
                &limiter,
                &ia_ctx,
            ));
            let ready = futures::poll!(&mut admission);
            manager.flush_tasks(Duration::from_secs(5)).await.unwrap();
            assert_eq!(limiter.used(), 64);
            let segments = [(FileSegmentIdent::new(100, 0, 1), FileType::Sst)];
            let prefetch = manager.reserve_prefetch(&segments).await.unwrap().unwrap();
            let body = match ready {
                std::task::Poll::Ready(body) => body,
                std::task::Poll::Pending => admission.await,
            }
            .unwrap();
            assert_eq!(body.len(), 40);
            assert!(limiter.used() <= limiter.capacity());
            drop(body);
            drop(prefetch);

            // Dropping a waiter also releases quota held in an unread reply.
            let mut cancelled = Box::pin(read_coprocessor_body(
                Body::from(vec![0; 48]),
                &limiter,
                &ia_ctx,
            ));
            let ready = futures::poll!(&mut cancelled);
            manager.flush_tasks(Duration::from_secs(5)).await.unwrap();
            assert_eq!(limiter.used(), 64);
            drop(ready);
            drop(cancelled);
            assert_eq!(limiter.used(), 16);
            drop(occupied);
            // Eviction must leave reader-held backing charged until release.
            let pinned = manager
                .get_segment_handle(
                    FileSegmentIdent::new(1, 0, 1),
                    FileType::Sst,
                    0,
                    None,
                    true,
                    true,
                )
                .await
                .unwrap();
            let rejected = read_coprocessor_body(Body::from(vec![0; 64]), &limiter, &ia_ctx)
                .await
                .unwrap_err();
            assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(limiter.used(), 1);
            drop(pinned);
            assert_eq!(limiter.used(), 0);
        });
    }

    #[tokio::test]
    async fn test_coprocessor_response_charges_shared_backing_and_detached_tail() {
        for size in [0, COP_RESPONSE_CHUNK_SIZE * 2 + 17] {
            let limiter = MemoryLimiter::new(1, None);
            let mut message = kvproto::coprocessor::Response::default();
            message.set_data((0..size).map(|i| (i % 251) as u8).collect());
            let expected = message.write_to_bytes().unwrap();
            let length = expected.len();
            // Completed work is delivered even above capacity. New work is
            // refused until the transport releases the charged backing.
            let response = make_coprocessor_response(&message, &limiter).unwrap();
            assert_eq!(response.headers()[CONTENT_LENGTH], length.to_string());
            assert_eq!(limiter.used(), length as u64);
            if length > 0 {
                assert!(limiter.acquire(1).is_err());
            }
            let mut body = response.into_body();
            let mut received = Vec::new();
            while let Some(chunk) = body.data().await {
                let chunk = chunk.unwrap();
                assert!(chunk.len() <= COP_RESPONSE_CHUNK_SIZE);
                if length > COP_RESPONSE_CHUNK_SIZE && received.len() + chunk.len() == length {
                    assert_eq!(
                        limiter.used(),
                        chunk.len() as u64,
                        "tail pins source backing"
                    );
                }
                received.extend_from_slice(&chunk);
            }
            assert_eq!(received, expected);
            assert_eq!(limiter.used(), 0);

            // Hyper can retain a yielded view after dropping the body.
            let response = make_coprocessor_response(&message, &limiter).unwrap();
            let mut body = response.into_body();
            let retained = body.data().await.transpose().unwrap();
            drop(body);
            assert_eq!(limiter.used(), length as u64);
            drop(retained);
            assert_eq!(limiter.used(), 0);
        }
    }

    #[test]
    fn test_tls_worker_authorization_restricts_anonymous_requests() {
        for allowed_cn in [Vec::new(), vec!["allowed".to_owned()]] {
            let config = SecurityConfig {
                ca_path: "ca.pem".to_owned(),
                cert_allowed_cn: allowed_cn.into_iter().collect(),
                ..Default::default()
            };
            for (method, path, allowed) in [
                (Method::GET, "/healthz", true),
                (Method::GET, "/readyz", true),
                (Method::GET, "/metrics", true),
                (Method::GET, "/debug/pprof/profile", false),
                (Method::GET, "/debug/pprof/heap", false),
                (Method::GET, "/debug/pprof/cmdline", false),
                (Method::GET, "/debug/pprof/symbol", false),
                (Method::POST, "/debug/pprof/symbol", false),
                (Method::POST, "/healthz", false),
                (Method::POST, "/readyz", false),
                (Method::HEAD, "/readyz", false),
                (Method::HEAD, "/metrics", false),
                (Method::POST, "/metrics", false),
                (Method::GET, "/healthz/", false),
                (Method::GET, "/readyz/", false),
                (Method::GET, "/debug/pprof", false),
                (Method::GET, "/debug/pprof-other/profile", false),
                (Method::GET, "/api/v1/backups", false),
                (Method::POST, "/coprocessor", false),
                (Method::POST, "/compact", false),
                (Method::PUT, "/load_data", false),
                (Method::PUT, "/txn_chunk", false),
                (Method::PUT, "/cdc/unsafe_recover", false),
            ] {
                assert_eq!(
                    is_authorized(&config, None, &method, path),
                    allowed,
                    "{method} {path}"
                );
                assert_eq!(
                    is_authorized(&config, Some(&TlsPeerIdentity::default()), &method, path),
                    allowed,
                    "pending handshake: {method} {path}"
                );
            }
        }
    }

    #[test]
    fn test_metrics_exports_cop_worker_sync_reads() {
        use kvengine::metrics::ENGINE_IA_COP_WORKER_SYNC_READ_COUNTER;

        // Exercise the HTTP exporter after the first fallback. Zero counters
        // are omitted by dump(true), so rate alone can miss this first event.
        ENGINE_IA_COP_WORKER_SYNC_READ_COUNTER.inc();
        let sample = format!(
            "kv_engine_ia_cop_worker_sync_read_total {}",
            ENGINE_IA_COP_WORKER_SYNC_READ_COUNTER.get()
        );
        for gzip in [false, true] {
            let mut request = hyper::Request::builder().uri("/metrics");
            if gzip {
                request = request.header(http::header::ACCEPT_ENCODING, "gzip");
            }
            let response = futures::executor::block_on(handle_get_metrics(
                request.body(Body::empty()).unwrap(),
            ))
            .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()[CONTENT_TYPE], TEXT_FORMAT);
            assert_eq!(
                response
                    .headers()
                    .get(CONTENT_ENCODING)
                    .map(|v| v.as_bytes()),
                gzip.then_some(b"gzip".as_slice())
            );
            let body =
                futures::executor::block_on(hyper::body::to_bytes(response.into_body())).unwrap();
            let metrics = if gzip {
                let mut metrics = String::new();
                GzDecoder::new(body.as_ref())
                    .read_to_string(&mut metrics)
                    .unwrap();
                metrics
            } else {
                String::from_utf8(body.to_vec()).unwrap()
            };
            assert!(metrics.lines().any(|line| line == sample));
            assert!(metrics.contains("# TYPE kv_engine_ia_cop_worker_sync_read_total counter\n"));
        }
    }

    #[test]
    fn test_cop_panic_response_is_a_non_retryable_coprocessor_error() {
        let response = coprocessor_error_response(tikv::coprocessor::Error::Panicked, true);
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(response.headers().is_content_type_protobuf());
        let body =
            futures::executor::block_on(hyper::body::to_bytes(response.into_body())).unwrap();
        let mut error = kvproto::coprocessor::Response::default();
        error.merge_from_bytes(&body).unwrap();
        assert_eq!(error.get_other_error(), "coprocessor request panicked");
        assert!(!error.has_region_error());
        assert!(error.get_data().is_empty());
    }

    #[test]
    fn test_pool_unavailable_marks_capacity_rejections_for_all_request_types() {
        for request_type in [
            RemoteCopRequestType::Dag,
            RemoteCopRequestType::Analyze,
            RemoteCopRequestType::Checksum,
        ] {
            let outcome = RemoteCopOutcomeRecorder::new(request_type, true);
            let err = ExecutionError::Pool(tikv::read_pool::ReadPoolError::UnifiedReadPoolFull);
            let message = err.to_string();
            let rejections = crate::metrics::COP_CAPACITY_REJECTIONS.get();
            let failures = REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.queue_full.get();
            let response = coprocessor_execution_error_response(err, &outcome, true).unwrap();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(response.headers()[COP_BUSY_HEADER], COP_BUSY_PERMITS);
            let body =
                futures::executor::block_on(hyper::body::to_bytes(response.into_body())).unwrap();
            assert_eq!(body.as_ref(), message.as_bytes());
            assert_eq!(
                crate::metrics::COP_CAPACITY_REJECTIONS.get(),
                rejections + 1
            );
            assert_eq!(
                REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.queue_full.get(),
                failures + 1
            );
        }

        for (err, counter) in [
            (
                ExecutionError::Stopped,
                &REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.process_error,
            ),
            (
                ExecutionError::Cancelled,
                &REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.cancelled,
            ),
        ] {
            let failures = REMOTE_COPR_REQUESTS_COUNTER_VEC.unknown.failure.get();
            let errors = counter.get();
            let process_errors = REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.process_error.get();
            let cancelled = matches!(err, ExecutionError::Cancelled);
            let message = err.to_string();
            let outcome = RemoteCopOutcomeRecorder::new(RemoteCopRequestType::Unknown, false);
            let response = coprocessor_execution_error_response(err, &outcome, false).unwrap();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert!(!response.headers().contains_key(COP_BUSY_HEADER));
            let body =
                futures::executor::block_on(hyper::body::to_bytes(response.into_body())).unwrap();
            assert_eq!(body.as_ref(), message.as_bytes());
            assert_eq!(
                REMOTE_COPR_REQUESTS_COUNTER_VEC.unknown.failure.get(),
                failures + 1
            );
            assert_eq!(counter.get(), errors + 1);
            if cancelled {
                assert_eq!(
                    REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.process_error.get(),
                    process_errors
                );
            }
        }
    }

    fn topn_request(limit: u64, partitioned: bool) -> Request {
        let mut topn = TopN::default();
        topn.set_limit(limit);
        if partitioned {
            topn.mut_partition_by().push(Default::default());
        }

        let mut executor = Executor::default();
        executor.set_tp(ExecType::TypeTopN);
        executor.set_top_n(topn);

        let mut dag = DagRequest::default();
        dag.mut_executors().push(executor);

        let mut req = Request::default();
        req.set_tp(REQ_TYPE_DAG);
        req.set_data(dag.write_to_bytes().unwrap());
        req.set_paging_size(u32::MAX as u64);
        req
    }

    #[test]
    fn test_set_topn_paging_size_for_large_topn() {
        let mut req = topn_request(50_001, false);
        assert!(set_topn_paging_size(&mut req, 50_000).unwrap());
        assert_eq!(req.get_paging_size(), 50_000);
    }

    #[test]
    fn test_keep_paging_size_for_topn_at_threshold() {
        let mut req = topn_request(50_000, false);
        assert!(!set_topn_paging_size(&mut req, 50_000).unwrap());
        assert_eq!(req.get_paging_size(), u32::MAX as u64);
    }

    #[test]
    fn test_keep_paging_size_for_partition_topn() {
        let mut req = topn_request(50_001, true);
        assert!(!set_topn_paging_size(&mut req, 50_000).unwrap());
        assert_eq!(req.get_paging_size(), u32::MAX as u64);
    }

    #[test]
    fn test_keep_caller_paging_size() {
        let mut req = topn_request(50_001, false);
        req.set_paging_size(128);

        assert!(!set_topn_paging_size(&mut req, 50_000).unwrap());
        assert_eq!(req.get_paging_size(), 128);
    }

    #[test]
    fn test_zero_threshold_disables_topn_bypass() {
        let mut req = topn_request(50_001, false);

        assert!(!set_topn_paging_size(&mut req, 0).unwrap());
        assert_eq!(req.get_paging_size(), u32::MAX as u64);
    }

    #[test]
    fn test_zero_threshold_keeps_malformed_dag_untouched() {
        let mut req = Request::default();
        req.set_tp(REQ_TYPE_DAG);
        req.set_paging_size(u32::MAX as u64);
        req.set_data(vec![0xff]);

        assert!(!set_topn_paging_size(&mut req, 0).unwrap());
        assert_eq!(req.get_paging_size(), u32::MAX as u64);
        assert_eq!(req.get_data(), &[0xff]);
    }

    #[test]
    fn test_finite_page_keeps_malformed_dag_untouched() {
        let mut req = Request::default();
        req.set_tp(REQ_TYPE_DAG);
        req.set_paging_size(50_000);
        req.set_data(vec![0xff]);

        assert!(!set_topn_paging_size(&mut req, 50_000).unwrap());
        assert_eq!(req.get_paging_size(), 50_000);
        assert_eq!(req.get_data(), &[0xff]);
    }

    /// A streaming request measured above `input_size * 2` keeps its figure: it
    /// is what the output builder holds for a hot row's old versions. The clamp
    /// keeps it admissible on an idle pod instead of refused on every retry.
    #[test]
    fn test_streamed_reservation_keeps_its_measure_up_to_the_limiter_capacity() {
        let input = ReadableSize::mb(200).0;
        let upload_cap = ReadableSize::mb(64).0;
        let req = CompactionRequest {
            input_size: input,
            compaction_tp: kvengine::l1_plus_compaction_for_test(vec![1], vec![2], 1),
            ..Default::default()
        };
        let mut inputs = StreamedInputs::unmeasured();
        inputs.max_sst_block_uncompressed = ReadableSize::gb(1).0;
        let measured = req.estimated_peak_memory(upload_cap, Some(&inputs));
        assert!(measured > input * 2);

        assert_eq!(
            compaction_reservation(&req, upload_cap, Some(&inputs), u64::MAX),
            measured
        );
        let capacity = ReadableSize::gb(2).0;
        assert_eq!(
            compaction_reservation(&req, upload_cap, Some(&inputs), capacity),
            capacity
        );
        assert_eq!(
            compaction_reservation(&req, upload_cap, None, capacity),
            input * 2,
            "a request without streamed inputs keeps today's figure"
        );
    }

    /// Shapes that never have streamed inputs, and pools with the feature off,
    /// are not counted; the rest name why they read whole.
    #[test]
    fn test_pick_segment_fetcher_names_why_a_request_reads_whole() {
        let fetcher = SegmentFetcher::new(Arc::new(kvengine::dfs::InMemFs::new()), 1);
        let mut config = CompactionStreamingConfig {
            enabled: true,
            min_streamed_input_size: ReadableSize(0),
        };
        let l1_plus = CompactionRequest {
            compaction_tp: kvengine::l1_plus_compaction_for_test(vec![1], vec![2], 1),
            ..Default::default()
        };
        let reason = |req: &CompactionRequest, config: &CompactionStreamingConfig| {
            pick_segment_fetcher(req, config, &fetcher).err()
        };
        assert_eq!(
            reason(&l1_plus, &config),
            Some(Some(StreamingDecision::no_streamable_input))
        );
        assert_eq!(reason(&CompactionRequest::default(), &config), Some(None));
        config.enabled = false;
        assert_eq!(reason(&l1_plus, &config), Some(None));
    }

    /// Only bytes read by segment count toward `min-streamed-input-size`: an
    /// input downloaded whole, such as an L0 table, gains nothing from
    /// streaming however large it is.
    #[test]
    fn test_pick_segment_fetcher_counts_only_streamed_bytes() {
        let fetcher = SegmentFetcher::new(Arc::new(kvengine::dfs::InMemFs::new()), 1);
        let config = CompactionStreamingConfig::default();
        let streamed_meta = |size: ReadableSize| kvengine::FileMeta {
            cf: kvengine::WRITE_CF as i8,
            level: 2,
            file_type: kvengine::dfs::FileType::Sst,
            table_meta_off: size.0 as u32,
            ..Default::default()
        };
        // Id 1 has no `FileMeta`, so it is read whole and counts only in
        // `input_size`.
        let mut req = CompactionRequest {
            compaction_tp: kvengine::l1_plus_compaction_for_test(vec![1], vec![2], 1),
            input_size: ReadableSize::mb(210).0,
            ..Default::default()
        };
        req.input_files
            .insert(2, streamed_meta(ReadableSize::mb(10)));
        assert_eq!(
            pick_segment_fetcher(&req, &config, &fetcher).err(),
            Some(Some(StreamingDecision::below_min_streamed_input_size))
        );

        req.input_files
            .insert(2, streamed_meta(ReadableSize::mb(200)));
        pick_segment_fetcher(&req, &config, &fetcher).unwrap();
    }

    #[test]
    fn test_staged_acquire_releases_the_lower_bound_on_a_measured_rejection() {
        let limiter = MemoryLimiter::new(150, None);
        let lower = acquire_compaction_memory(
            &limiter,
            100,
            RemoteCompactMemoryLimitStage::lower_bound,
            "[1:1:1]",
        )
        .unwrap();
        let rejected = ENGINE_REMOTE_COMPACT_EXCEED_MEMORY_LIMIT_COUNTER_VEC
            .measured
            .get();
        let resp = acquire_compaction_memory(
            &limiter,
            150,
            RemoteCompactMemoryLimitStage::measured,
            "[1:1:1]",
        )
        .err()
        .unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            ENGINE_REMOTE_COMPACT_EXCEED_MEMORY_LIMIT_COUNTER_VEC
                .measured
                .get(),
            rejected + 1,
            "the 503 must say which acquire refused the request"
        );
        assert_eq!(limiter.used(), 100, "the lower bound is still held");
        drop(lower);
        assert_eq!(limiter.used(), 0, "a 503 must leave nothing held");
    }
}
