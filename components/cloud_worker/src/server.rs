// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{error::Error as StdError, future::Future, sync::Arc, time::Duration};

use bytes::{Buf, Bytes};
use cloud_encryption::MasterKey;
use cloud_server::StatusServer as CloudStatusServer;
use dashmap::DashMap;
use flate2::{Compression, write::GzEncoder};
use http::{
    HeaderValue, Method, Request, Response, StatusCode,
    header::{ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_TYPE},
    request::Parts,
};
use hyper::{
    Body,
    server::accept::Accept,
    service::{make_service_fn, service_fn},
};
use kvengine::{
    CURRENT_COMPACTOR_VERSION, CompactionCtx, CompactionRequest, CompactionType,
    INCOMPATIBLE_COMPACTOR_ERROR_CODE, IdAllocator, SnapAccess,
    context::{IaCtx, MetaFileCacheWeighter, PrepareType, SnapCtx},
    dfs,
    dfs::{DFS_REMOTE_CACHE_ADDR_HEADER, Dfs},
    local_compact,
    metrics::ENGINE_REMOTE_COMPACT_EXCEED_MEMORY_LIMIT_COUNTER,
    table::{
        ChecksumType,
        columnar::ColumnarMetaCache,
        file::File,
        fts::{FtsCache, FtsDeltaCache},
        schema_file::SchemaFile,
        sstable::BlockCache,
    },
    txn_chunk_manager::TxnChunkManager,
};
use pd_client::PdClient;
use prometheus::TEXT_FORMAT;
use protobuf::Message;
use replication_worker::ReplicationScheduler;
use rfstore::store::{PdIdAllocator, RegionSnapshot};
use security::HttpClient;
use tikv::{
    coprocessor::{
        REQ_TYPE_ANALYZE, REQ_TYPE_CHECKSUM, REQ_TYPE_DAG,
        remote_dispatcher::decode_remote_cop_request,
    },
    server::status_server::StatusServer,
};
use tikv_util::{
    deadline::Deadline,
    defer, error,
    http::{CONTENT_TYPE_PROTOBUF, HeaderExt},
    http_response, info,
    memory::MemoryLimiter,
    metrics::{dump, dump_to},
    quota_limiter::QuotaLimiter,
    time::Instant,
    warn,
};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::{
    Config,
    common::make_json_response,
    load_data::{self, LoadDataManager},
    metrics::*,
    native_br::{self, NativeBrManager},
    spfresh_incremental_lifecycle::SpfreshIncrementalLifecycleManager,
    txn_chunk,
    txn_chunk::TxnChunkHandler,
    vector_load::{self, VectorLoadManager},
    vector_search::{self, VectorSearchManager},
    worker_limiter::WorkerLimiter,
    write_sst,
    write_sst::WriteSstManager,
};

pub(crate) struct Context {
    pub config: Config,
    pub cluster_id: u64,
    pub block_size: usize,
    pub compression_lvl: i32,
    pub checksum_type: ChecksumType,
    pub thread_pool: tokio::runtime::Handle,
    pub dfs: Arc<dyn Dfs>,
    pub load_manager: Arc<LoadDataManager>,
    pub vector_load_manager: Arc<VectorLoadManager>,
    pub vector_search_manager: Arc<VectorSearchManager>,
    #[allow(dead_code)]
    pub spfresh_incremental_lifecycle_manager: Arc<SpfreshIncrementalLifecycleManager>,
    pub br_manager: Arc<NativeBrManager>,
    pub rep_scheduler: Option<ReplicationScheduler>,
    pub txn_chunk_handler: Arc<TxnChunkHandler>,
    pub pd: Arc<dyn PdClient>,
    pub master_key: MasterKey,
    pub quota_limiter: Arc<QuotaLimiter>,
    pub block_cache: BlockCache,
    pub columnar_meta_cache: ColumnarMetaCache,
    pub schema_files: Option<Arc<DashMap<u64, SchemaFile>>>,
    pub coprocessor_limiter: WorkerLimiter,
    pub compaction_limiter: WorkerLimiter,
    pub memory_limiter: MemoryLimiter,
    pub txn_chunk_manager: TxnChunkManager,
    pub ia_ctx: IaCtx,
    pub read_columnar: bool,
    pub meta_file_cache: Arc<quick_cache::sync::Cache<u64, Arc<dyn File>, MetaFileCacheWeighter>>,
    pub http_client: Arc<HttpClient>,
    pub remote_cache_ttl: Duration,
    pub write_sst_manager: WriteSstManager,
}

impl Context {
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
            schema_files: self.schema_files.clone(),
            txn_chunk_manager: self.txn_chunk_manager.clone(),
            ia_ctx: self.ia_ctx.clone(),
            prepare_type,
            read_columnar: self.read_columnar,
            meta_file_cache: self.meta_file_cache.clone(),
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
    I::Conn: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let server = builder.serve(make_service_fn(move |_| {
        let ctx = ctx.clone();
        async move {
            Ok::<_, hyper::Error>(service_fn(move |req: hyper::Request<hyper::Body>| {
                let ctx = ctx.clone();
                tikv_util::init_task_local(async move {
                    let path = req.uri().path().to_owned();
                    match path.as_ref() {
                        "/healthz" => http_response!(hyper::StatusCode::OK, "ok"),
                        "/compact" => handle_compaction(ctx, req).await,
                        path if path.starts_with("/cdc") => {
                            replication_worker::handle_cdc_request(ctx.rep_scheduler.as_ref(), req)
                                .await
                        }
                        "/coprocessor" => handle_coprocessor(ctx, req).await,
                        "/load_data" => handle_load_data(ctx, req).await,
                        "/vector_load" => handle_vector_load(ctx, req).await,
                        "/vector_search" => handle_vector_search(ctx, req).await,
                        "/metrics" => handle_get_metrics(req).await,
                        "/debug/spfresh/incremental_lifecycle" => {
                            handle_spfresh_incremental_lifecycle_debug(ctx, req).await
                        }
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
    Box::new(server)
}

// Helper function to spawn a task on the thread pool and await its result
async fn spawn_and_await<F, T>(thread_pool: tokio::runtime::Handle, f: F) -> T
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static + std::fmt::Debug,
{
    let handle = thread_pool.spawn(tikv_util::init_task_local(f));
    match handle.await {
        Ok(res) => res,
        Err(err) => {
            panic!("spawn and await failed: {:?}", err);
        }
    }
}

async fn handle_compaction(
    ctx: Arc<Context>,
    req: Request<Body>,
) -> hyper::Result<hyper::Response<Body>> {
    // Parse the request body to get the compaction request.
    let body_bytes = hyper::body::to_bytes(req.into_body()).await?;
    let result: Result<CompactionRequest, _> = serde_json::from_slice(&body_bytes);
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
        Ok(Some(_permit)) => handle_compaction_internal(ctx, comp_req).await,
        Ok(None) => {
            // Queue is full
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
    let resp = execute_remote_compaction(ctx, comp_req, allocator).await;

    if resp.is_ok() && resp.as_ref().unwrap().status().is_success() {
        // Record processing time histogram
        REMOTE_COMPACT_REQ_HANDLE_HISTOGRAM
            .observe(handle_start.saturating_elapsed().as_secs_f64());
    }

    resp
}

async fn execute_remote_compaction(
    ctx: Arc<Context>,
    comp_req: CompactionRequest,
    id_allocator: Arc<dyn IdAllocator>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let thread_pool = ctx.thread_pool.clone();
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

    let memory_limiter = ctx.memory_limiter.clone();
    // The memory usage is 2x input size for both reading and writing.
    let request_size = comp_req.input_size * 2;
    let mem_limiter_guard = match memory_limiter.acquire(request_size) {
        Ok(guard) => guard,
        Err(exceeded_size) => {
            ENGINE_REMOTE_COMPACT_EXCEED_MEMORY_LIMIT_COUNTER.inc();
            warn!("{} memory limit exceeded", comp_req.get_tag();
                "request_size" => request_size, "exceeded" => exceeded_size,
                "limiter" => ?memory_limiter);
            let body = hyper::Body::from("memory limit exceeded");
            return Ok(hyper::Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(body)
                .unwrap());
        }
    };

    let encryption_key = if comp_req.exported_encryption_key.is_empty() {
        None
    } else {
        Some(
            master_key
                .decrypt_encryption_key(&comp_req.exported_encryption_key)
                .unwrap(),
        )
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
    };

    let task = thread_pool.spawn(tikv_util::init_task_local(async move {
        tikv_util::set_current_region(comp_ctx.req.shard_id);
        let _guard = mem_limiter_guard;
        local_compact(&comp_ctx).await
    }));

    match task.await {
        Ok(Ok(cs)) => {
            let data = cs.write_to_bytes().unwrap();
            Ok(hyper::Response::builder()
                .status(StatusCode::OK)
                .body(data.into())
                .unwrap())
        }
        err @ Err(_) | err @ Ok(Err(_)) => {
            let err_str = format!("{:?}", err);
            error!("compaction failed {}", err_str);
            let body = hyper::Body::from(err_str);
            Ok(hyper::Response::builder()
                .status(StatusCode::INTERNAL_SERVER_ERROR)
                .body(body)
                .unwrap())
        }
    }
}

async fn handle_coprocessor(
    ctx: Arc<Context>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let (parts, body) = req.into_parts();
    let body = hyper::body::to_bytes(body).await?;
    spawn_and_await(
        ctx.thread_pool.clone(),
        handle_remote_coprocessor(ctx, parts, body),
    )
    .await
}

async fn handle_load_data(
    ctx: Arc<Context>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let load_data_manager = ctx.load_manager.clone();
    let (parts, body) = req.into_parts();
    let body = hyper::body::to_bytes(body).await?;
    spawn_and_await(
        ctx.thread_pool.clone(),
        load_data::handle_load_data(load_data_manager, parts, body),
    )
    .await
}

async fn handle_vector_load(
    ctx: Arc<Context>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let manager = ctx.vector_load_manager.clone();
    let (parts, body) = req.into_parts();
    let body = hyper::body::to_bytes(body).await?;
    spawn_and_await(
        ctx.thread_pool.clone(),
        vector_load::handle_vector_load(manager, parts, body),
    )
    .await
}

async fn handle_vector_search(
    ctx: Arc<Context>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let manager = ctx.vector_search_manager.clone();
    let (parts, body) = req.into_parts();
    let body = hyper::body::to_bytes(body).await?;
    spawn_and_await(
        ctx.thread_pool.clone(),
        vector_search::handle_vector_search(manager, parts, body),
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
        ctx.thread_pool.clone(),
        native_br::handle_restore_keyspace(br_manager, parts),
    )
    .await
}

async fn handle_txn_chunk(
    ctx: Arc<Context>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    let (parts, body) = req.into_parts();
    let body = hyper::body::to_bytes(body).await?;
    spawn_and_await(
        ctx.thread_pool.clone(),
        txn_chunk::handle_txn_chunk(ctx, parts, body),
    )
    .await
}

async fn handle_write_sst(
    ctx: Arc<Context>,
    req: hyper::Request<hyper::Body>,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    spawn_and_await(
        ctx.thread_pool.clone(),
        write_sst::handle_write_sst(ctx, req),
    )
    .await
}

// Debug API to sleep for 5 seconds
#[cfg(debug_assertions)]
async fn handle_sleep(_ctx: Arc<Context>) -> hyper::Result<hyper::Response<hyper::Body>> {
    info!("sleep for 5 seconds");
    std::thread::sleep(Duration::from_secs(5));
    info!("sleep done");
    http_response!(http::StatusCode::OK, "OK")
}

const DEFAULT_COP_TIMEOUT: Duration = Duration::from_secs(20);

// Return `StatusCode::SERVICE_UNAVAILABLE` to indicate that the request can be
// retried later.
async fn handle_remote_coprocessor(
    ctx: Arc<Context>,
    parts: Parts,
    req_body: Bytes,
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
    let keyspace_id = cop_ctx.keyspace_id;
    let handle_start = Instant::now_coarse();
    let tag = get_cop_req_tag(&cop_req);
    let mut timeout = Duration::from_millis(cop_ctx.get_max_execution_duration_ms());
    if timeout.is_zero() {
        timeout = DEFAULT_COP_TIMEOUT;
    }
    let deadline = Deadline::from_now(timeout);

    let res =
        tokio::time::timeout(timeout, ctx.coprocessor_limiter.acquire_permit(keyspace_id)).await;
    match res {
        Ok(Some(_permit)) => {
            handle_remote_coprocessor_internal(
                ctx,
                cop_req,
                req_body.len(),
                get_dfs_remote_cache_addr(&parts),
                mem_data,
                snap_data,
                handle_start,
                timeout,
                deadline,
                tag,
                accept_pb,
            )
            .await
        }
        Ok(None) => {
            // Queue is full
            REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.queue_full.inc();
            http_response!(
                http::StatusCode::SERVICE_UNAVAILABLE,
                "coprocessor request wait queue is full"
            )
        }
        Err(_) => {
            // Timeout
            REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.wait_timeout.inc();
            http_response!(http::StatusCode::SERVICE_UNAVAILABLE, "wait permit timeout")
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_remote_coprocessor_internal(
    ctx: Arc<Context>,
    cop_req: kvproto::coprocessor::Request,
    req_len: usize,
    dfs_remote_cache_addr: Option<&str>,
    mem_data: &[u8],
    snap_data: &[u8],
    handle_start: Instant,
    timeout: Duration,
    deadline: Deadline,
    tag: String,
    accept_pb: bool,
) -> hyper::Result<hyper::Response<hyper::Body>> {
    REMOTE_COPR_PROCESSING_REQ_COUNTER.inc();
    defer! {
        REMOTE_COPR_PROCESSING_REQ_COUNTER.dec()
    }

    let req_type = cop_req.get_tp();
    let snap_start = Instant::now_coarse();
    let snap_ctx = ctx.get_snap_ctx(dfs_remote_cache_addr);
    let mem_limiter = ctx.memory_limiter.clone();
    let snap_access_res =
        SnapAccess::construct_snapshot(&tag, &snap_ctx, mem_data, snap_data, mem_limiter).await;
    if let Err(err) = snap_access_res.as_ref() {
        let status_code = if matches!(err, kvengine::Error::MemoryLimitExceeded(_)) {
            http::StatusCode::SERVICE_UNAVAILABLE
        } else {
            http::StatusCode::INTERNAL_SERVER_ERROR
        };
        return http_response!(status_code, format!("{:?}", err));
    }
    if handle_start.saturating_elapsed() > timeout {
        info!("construct snapshot timeout"; "tag" => tag);
        return http_response!(
            http::StatusCode::SERVICE_UNAVAILABLE,
            "construct snapshot timeout"
        );
    }
    let (snap_access, mem_limiter_guard) = snap_access_res.unwrap();

    let prefetch_start = Instant::now_coarse();
    if matches!(req_type, REQ_TYPE_DAG if ctx.ia_ctx.is_enabled()) {
        match tikv::coprocessor::prefetch_ia_remote_segments(
            &tag,
            &snap_ctx,
            &snap_access,
            cop_req.get_ranges(),
            deadline,
        )
        .await
        {
            Ok(cache_hit) => {
                if let Some(cache_hit) = cache_hit {
                    REMOTE_COPR_PREFETCH_CACHE_HIT_PERCENT_HISTOGRAM.observe(cache_hit * 100.0);
                }
            }
            Err(err) => {
                error!("{} prefetch failed, error {:?}", tag, err);
                return http_response!(
                    http::StatusCode::INTERNAL_SERVER_ERROR,
                    "prefetch segments failed"
                );
            }
        }
        if deadline.check().is_err() {
            info!("prefetch timeout"; "tag" => tag);
            return http_response!(
                http::StatusCode::SERVICE_UNAVAILABLE,
                "prefetch segments timeout"
            );
        }
    }

    let snap = RegionSnapshot::from_snapshot(snap_access, None, None);
    let process_start = Instant::now_coarse();
    let result = tikv::coprocessor::parse_request_and_handle_remote_cop(
        cop_req,
        None,
        Duration::from_secs(60),
        ctx.config.cop_max_resp_size.0,
        ctx.quota_limiter.clone(),
        snap,
    )
    .await;
    drop(mem_limiter_guard);
    if let Err(err) = result {
        error!("{} remote coprocessor failed, error {:?}", tag, err);
        if accept_pb {
            let cop_resp = tikv::coprocessor::make_error_response(err);
            let body = hyper::Body::from(cop_resp.write_to_bytes().unwrap());
            return Ok(hyper::Response::builder()
                .status(http::StatusCode::INTERNAL_SERVER_ERROR)
                .header(CONTENT_TYPE, CONTENT_TYPE_PROTOBUF)
                .body(body)
                .unwrap());
        } else {
            return http_response!(
                http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("{:?}", err)
            );
        }
    }

    let finish_time = Instant::now_coarse();
    let permit_wait_duration = snap_start.saturating_duration_since(handle_start);
    let snap_duration = prefetch_start.saturating_duration_since(snap_start);
    let prefetch_duration = process_start.saturating_duration_since(prefetch_start);
    let process_duration = finish_time.saturating_duration_since(process_start);
    let handle_duration = finish_time.saturating_duration_since(handle_start);
    REMOTE_COPR_SNAPSHOT_HISTOGRAM.observe(snap_duration.as_secs_f64());
    REMOTE_COPR_PREFETCH_HISTOGRAM.observe(prefetch_duration.as_secs_f64());
    REMOTE_COPR_REQ_HANDLE_HISTOGRAM.observe(handle_duration.as_secs_f64());
    let response = result.unwrap();
    info!(
        "finished remote coprocessor";
        "tag" => &tag,
        "req_size" => req_len,
        "resp_size" => response.data.len(),
        "timeout" => ?timeout,
        "permit_wait_duration" => ?permit_wait_duration,
        "snap_duration" => ?snap_duration,
        "prefetch_duration" => ?prefetch_duration,
        "process_duration" => ?process_duration,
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
    match response.write_to_bytes() {
        Ok(response_data) => http_response!(http::StatusCode::OK, response_data),
        Err(err) => {
            error!("{} serialize response failed, error {:?}", tag, err);
            http_response!(
                http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("{:?}", err)
            )
        }
    }
}

fn get_dfs_remote_cache_addr(parts: &http::request::Parts) -> Option<&str> {
    parts
        .headers
        .get(DFS_REMOTE_CACHE_ADDR_HEADER)?
        .to_str()
        .ok()
}

pub fn get_cop_req_tag(cop_req: &kvproto::coprocessor::Request) -> String {
    let cop_ctx = cop_req.get_context();
    let keyspace_id = cop_ctx.keyspace_id;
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
        let mut encoder = GzEncoder::new(vec![], Compression::default());
        dump_to(&mut encoder, true);
        encoder.finish().unwrap()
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

#[derive(serde::Serialize)]
struct SpfreshIncrementalLifecycleDebugRegistration {
    keyspace_id: u32,
    table_id: i64,
    index_id: i64,
    runtime_state: &'static str,
    base_snapshot_ts: u64,
    applied_base_ts: u64,
    global_resolved_ts: u64,
    lag_seconds: u64,
    active_regions: usize,
    buffered_events: usize,
    buffered_bytes: usize,
    lease_expire_ts: u64,
    last_error: Option<String>,
    generation: u64,
    runtime_running: bool,
}

async fn handle_spfresh_incremental_lifecycle_debug(
    ctx: Arc<Context>,
    req: Request<Body>,
) -> hyper::Result<Response<Body>> {
    if req.method() != Method::GET {
        return http_response!(hyper::StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed");
    }

    let registrations = ctx
        .spfresh_incremental_lifecycle_manager
        .registrations_snapshot()
        .into_iter()
        .map(|snapshot| SpfreshIncrementalLifecycleDebugRegistration {
            keyspace_id: snapshot.registration.key.keyspace_id,
            table_id: snapshot.registration.key.table_id,
            index_id: snapshot.registration.key.index_id,
            runtime_state: snapshot.status.runtime_state.as_metric_label(),
            base_snapshot_ts: snapshot.status.base_snapshot_ts,
            applied_base_ts: snapshot.status.applied_base_ts,
            global_resolved_ts: snapshot.status.global_resolved_ts,
            lag_seconds: snapshot.status.lag_seconds,
            active_regions: snapshot.status.active_regions,
            buffered_events: snapshot.status.buffered_events,
            buffered_bytes: snapshot.status.buffered_bytes,
            lease_expire_ts: snapshot.status.lease_expire_ts,
            last_error: snapshot.status.last_error,
            generation: snapshot.generation,
            runtime_running: snapshot.runtime_running,
        })
        .collect::<Vec<_>>();

    Ok(make_json_response(StatusCode::OK, &registrations))
}

// check if the client allow return response with gzip compression
// the following logic is port from prometheus's golang:
// https://github.com/prometheus/client_golang/blob/24172847e35ba46025c49d90b8846b59eb5d9ead/prometheus/promhttp/http.go#L155-L176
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
