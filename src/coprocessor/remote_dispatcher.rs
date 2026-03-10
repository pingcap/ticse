// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::VecDeque, fmt::Write, ops::Deref, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::{Buf, BufMut, Bytes};
use codec::number::NumberDecoder;
use http::{header, StatusCode};
use kvengine::{dfs::DFS_REMOTE_CACHE_ADDR_HEADER, SnapAccess, LOCK_CF};
use kvproto::coprocessor::{KeyRange, Response};
use protobuf::Message;
use security::SecurityManager;
use tikv_alloc::MemoryTraceGuard;
use tikv_kv::Statistics;
use tikv_util::{
    backoff::ExponentialBackoff,
    deadline::Deadline,
    http::{HeaderExt, CONTENT_TYPE_PROTOBUF},
    retry::sleep_async,
};
use tipb::{DagRequest, ExecType, Executor, ExprType::ColumnRef};
use txn_types::{TimeStamp, TsSet};

use crate::{
    coprocessor::{
        metrics::{
            COPR_REMOTE_BLOCKS_ESTIMATED_SIZE_HISTOGRAM,
            COPR_REMOTE_BLOCKS_THRESHOLD_SIZE_HISTOGRAM, COPR_REMOTE_DAG_ESTIMATE_BLOCKS_HISTOGRAM,
            COPR_REMOTE_LAZY_AVG_DURATION_HISTOGRAM, COPR_REMOTE_LAZY_AVG_SIZE_HISTOGRAM,
            COPR_REMOTE_LAZY_SHOULD_OFFLOAD_COUNTER, COPR_REMOTE_OFFLOAD_CONGESTION_COUNTER,
            COPR_REMOTE_OFFLOAD_DECISION_COUNTER, COPR_REMOTE_PROCESSED_SIZE,
        },
        Error, ReqContext, RequestHandler, Result, MEMTRACE_ROOT, REQ_TYPE_DAG,
    },
    storage::txn::check_locks,
};

pub const REMOTE_REQUEST_TIMEOUT: Duration = Duration::from_secs(60 * 5);

pub const REMOTE_COP_FORMAT_V1: u32 = 1;

const RETRY_MAX_ATTEMPTS: usize = 10;
const REMOTE_MIN_PAGING_SIZE: u64 = 4096;
const RETRY_BASE_DELAY: Duration = Duration::from_secs(1);
const RETRY_MAX_DELAY: Duration = Duration::from_secs(30);
const OFFLOAD_DECISION_OFFLOAD: &str = "offload";
const OFFLOAD_DECISION_LOCAL: &str = "local";
const OFFLOAD_REASON_OFFLOAD: &str = "offload";
const OFFLOAD_REASON_NO_REMOTE_CTX: &str = "no_remote_ctx";
const OFFLOAD_REASON_NO_SNAPSHOT: &str = "no_snapshot";
const OFFLOAD_REASON_NO_WORKER: &str = "no_worker";
const OFFLOAD_REASON_NOT_DAG: &str = "not_dag";
const OFFLOAD_REASON_NOT_LAZY_PATTERN: &str = "not_lazy_pattern";
const OFFLOAD_REASON_LAZY_SHOULD_OFFLOAD_FALSE: &str = "lazy_should_offload_false";
const OFFLOAD_REASON_INDEX_SMALL_PAGING_SKIP: &str = "index_small_paging_skip";
const OFFLOAD_REASON_BLOCKS_TOO_SMALL: &str = "blocks_too_small";
const OFFLOAD_REASON_SCALED_BY_CONGESTION: &str = "scaled_by_congestion";
const OFFLOAD_REASON_BYPASSED_BY_CONGESTION: &str = "bypassed_by_congestion";
const OFFLOAD_CONGESTION_MODE_SCALE: &str = "scale";
const OFFLOAD_CONGESTION_MODE_BYPASS: &str = "bypass";

#[derive(Default, Debug)]
pub struct RemoteRequest {
    pub key: String,
    pub cop_req: Vec<u8>,
    pub req_body: Bytes,
}

pub async fn remote_request(
    remote_ctx: &RemoteContext,
    remote_addr: &str,
    tag: &str,
    req_body: Bytes,
    deadline: Deadline,
) -> Result<Vec<u8>> {
    let req = hyper::Request::builder()
        .method(hyper::Method::POST)
        .uri(remote_addr)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::ACCEPT, CONTENT_TYPE_PROTOBUF)
        .header(DFS_REMOTE_CACHE_ADDR_HEADER, remote_ctx.status_addr.clone())
        .body(hyper::Body::from(req_body))
        .map_err(|e| Error::Other(e.to_string()))?;
    let client = remote_ctx.client.clone();
    remote_ctx
        .runtime
        .spawn(async move {
            tokio::time::timeout_at(deadline.to_tokio_instant(), async move {
                let response = client
                    .request(req)
                    .await
                    .map_err(|e| Error::RemoteNetwork(e.to_string()))?;
                let is_pb_resp = response.headers().is_content_type_protobuf();
                let status = response.status();
                let body = hyper::body::to_bytes(response.into_body())
                    .await
                    .map_err(|e| Error::RemoteNetwork(e.to_string()))?;
                if !status.is_success() && !is_pb_resp {
                    let msg = String::from_utf8_lossy(body.chunk()).to_string();
                    let err = if status == StatusCode::SERVICE_UNAVAILABLE {
                        Error::RemoteServiceUnavailable(msg)
                    } else {
                        Error::Other(msg)
                    };
                    return Err(err);
                }
                Ok(body.to_vec())
            })
            .await
            .map_err(|_| Error::DeadlineExceeded)?
        })
        .await
        .map_err(|err| Error::Other(format!("{tag} join remote request task failed: {err:?}")))?
}

pub async fn remote_handle_request(
    req_type: &str,
    tag: &str,
    remote_ctx: &RemoteContext,
    remote_req: &RemoteRequest,
    deadline: Deadline,
) -> Result<Response> {
    info!("handle {} request, {}", req_type, tag);
    let req_body = remote_req.req_body.clone();
    let resp_body = remote_request(
        remote_ctx,
        &remote_ctx.remote_worker_url,
        tag,
        req_body,
        deadline,
    )
    .await?;
    let mut resp = Response::default();
    resp.merge_from_bytes(&resp_body)
        .map_err(|err| Error::Other(format!("{tag}: decode response failed: {err:?}")))?;

    debug_assert!(
        !resp.has_region_error() && !resp.has_locked(),
        "unexpected error in remote cop resp: {:?}",
        resp
    );
    Ok(resp)
}

pub async fn remote_handle_request_with_retry(
    req_type: &str,
    tag: &str,
    remote_ctx: &RemoteContext,
    remote_req: &RemoteRequest,
) -> Result<Response> {
    let deadline = Deadline::from_now(REMOTE_REQUEST_TIMEOUT);
    let mut backoff =
        ExponentialBackoff::new(RETRY_BASE_DELAY, RETRY_MAX_DELAY, RETRY_MAX_ATTEMPTS);
    loop {
        match remote_handle_request(req_type, tag, remote_ctx, remote_req, deadline).await {
            Ok(resp) => return Ok(resp),
            Err(err @ Error::RemoteNetwork(_) | err @ Error::RemoteServiceUnavailable(_)) => {
                if deadline.check().is_err() {
                    warn!("{}:{}: deadline is exceeded", tag, req_type);
                    return Err(err);
                }

                if let Ok(delay) = backoff.next_delay() {
                    sleep_async(delay).await;
                } else {
                    warn!("{}:{}: retry limit exceeded", tag, req_type; "backoff" => ?backoff);
                    return Err(err);
                }
            }
            Err(err) => return Err(err),
        }
    }
}

#[derive(Clone)]
pub struct RemoteContext {
    pub core: Arc<RemoteContextCore>,
}

impl Deref for RemoteContext {
    type Target = RemoteContextCore;
    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct RemoteContextCore {
    pub remote_worker_url: String,
    pub cop_worker_provider: Arc<dyn CopWorkerProvider>,
    pub cop_min_blocks_size: usize,
    pub cop_num_ranges: usize,
    pub cop_min_process_duration: Duration,
    pub congestion_scale_enabled: bool,
    pub congestion_scale_schedule_wait_threshold: Duration,
    pub congestion_threshold_factor: f64,
    pub congestion_bypass_enabled: bool,
    pub congestion_bypass_schedule_wait_threshold: Duration,
    pub runtime: tokio::runtime::Handle,
    pub client: security::HttpClient,
    status_addr: String,
    lazy_remote_patterns: dashmap::DashMap<String, RemotePatternStats>,
}

pub trait CopWorkerProvider: Send + Sync {
    fn get(&self, keyspace_id: u32, start_ts: u64) -> Option<String>;
}

pub struct StaticCopWorkerProvider {
    worker_url: String,
}

impl CopWorkerProvider for StaticCopWorkerProvider {
    fn get(&self, _keyspace_id: u32, _start_ts: u64) -> Option<String> {
        if self.worker_url.is_empty() {
            return None;
        }
        Some(self.worker_url.clone())
    }
}

impl RemoteContext {
    pub fn new(
        remote_worker_url: String,
        cop_worker_url: String,
        cop_min_blocks_size: usize,
        cop_num_ranges: usize,
        cop_min_process_duration: Duration,
        congestion_scale_enabled: bool,
        congestion_scale_schedule_wait_threshold: Duration,
        congestion_threshold_factor: f64,
        congestion_bypass_enabled: bool,
        congestion_bypass_schedule_wait_threshold: Duration,
        security_mgr: Arc<SecurityManager>,
        runtime: tokio::runtime::Handle,
        status_addr: String,
    ) -> Option<Self> {
        if remote_worker_url.is_empty() && cop_worker_url.is_empty() {
            return None;
        }
        let client = security_mgr
            .http_client(hyper::Client::builder().pool_max_idle_per_host(0).clone())
            .unwrap();
        let cop_worker_provider = Arc::new(StaticCopWorkerProvider {
            worker_url: cop_worker_url,
        });
        let lazy_remote_patterns = dashmap::DashMap::new();
        Some(Self {
            core: Arc::new(RemoteContextCore {
                remote_worker_url,
                cop_min_blocks_size,
                cop_num_ranges,
                cop_min_process_duration,
                congestion_scale_enabled,
                congestion_scale_schedule_wait_threshold,
                congestion_threshold_factor,
                congestion_bypass_enabled,
                congestion_bypass_schedule_wait_threshold,
                cop_worker_provider,
                runtime,
                client,
                status_addr,
                lazy_remote_patterns,
            }),
        })
    }

    pub fn report_lazy_remote_pattern(
        &self,
        pattern: String,
        processed_size: usize,
        processed_duration: Duration,
    ) {
        let mut stats = self.lazy_remote_patterns.entry(pattern).or_default();
        stats.push(processed_size, processed_duration);
    }

    pub fn should_offload(&self, pattern: &str) -> bool {
        self.should_offload_with_threshold(
            pattern,
            self.cop_min_blocks_size,
            self.cop_min_process_duration,
        )
    }

    pub fn should_offload_with_threshold(
        &self,
        pattern: &str,
        threshold_size: usize,
        threshold_duration: Duration,
    ) -> bool {
        if let Some(stats) = self.lazy_remote_patterns.get(pattern) {
            stats.should_offload(threshold_size, threshold_duration)
        } else {
            false
        }
    }
}

pub(crate) fn try_remote_dag_handler(
    snap: Option<&kvengine::SnapAccess>,
    dag: &DagRequest,
    req_ctx: &ReqContext,
    remote_ctx: Option<RemoteContext>,
    paging_size: Option<u64>,
    schedule_wait_time: Duration,
) -> Option<Box<dyn RequestHandler>> {
    let Some(remote_ctx) = remote_ctx else {
        observe_remote_offload_decision(OFFLOAD_DECISION_LOCAL, OFFLOAD_REASON_NO_REMOTE_CTX);
        return None;
    };
    let Some(snap) = snap.cloned() else {
        observe_remote_offload_decision(OFFLOAD_DECISION_LOCAL, OFFLOAD_REASON_NO_SNAPSHOT);
        return None;
    };
    let start_ts = req_ctx.txn_start_ts.into_inner();
    let Some(worker_addr) = remote_ctx
        .cop_worker_provider
        .get(snap.get_keyspace_id(), start_ts)
    else {
        observe_remote_offload_decision(OFFLOAD_DECISION_LOCAL, OFFLOAD_REASON_NO_WORKER);
        return None;
    };
    let keyspace_id = snap.get_keyspace_id();
    if let Some(paging_size) = paging_size {
        if is_index_full_scan(dag) && paging_size <= REMOTE_MIN_PAGING_SIZE {
            // Do not offload index full scan with small paging size because the upper layer
            // operator may quickly finish the query.
            observe_remote_offload_decision(
                OFFLOAD_DECISION_LOCAL,
                OFFLOAD_REASON_INDEX_SMALL_PAGING_SKIP,
            );
            return None;
        }
    }
    let executors = dag.get_executors();
    if executors.is_empty() {
        observe_remote_offload_decision(OFFLOAD_DECISION_LOCAL, OFFLOAD_REASON_NOT_DAG);
        return None;
    }
    let mut offload_reason = OFFLOAD_REASON_OFFLOAD;
    let lazy_remote_pattern = if let Some(lazy_remote_pattern) = &req_ctx.lazy_remote_pattern {
        // Dag that extracts lazy remote pattern should be offloaded to remote
        // coprocessor based on actual execution cost.
        let mut should_offload = remote_ctx.should_offload(lazy_remote_pattern);
        should_offload = apply_congestion_hotfix(
            &remote_ctx,
            lazy_remote_pattern,
            schedule_wait_time,
            should_offload,
            &mut offload_reason,
        );
        if !should_offload {
            observe_remote_offload_decision(
                OFFLOAD_DECISION_LOCAL,
                OFFLOAD_REASON_LAZY_SHOULD_OFFLOAD_FALSE,
            );
            return None;
        }
        lazy_remote_pattern.as_str()
    } else {
        let last_executor = executors.last().unwrap();
        if last_executor.has_limit() {
            // Do not offload coprocessor with limit because the actual cost may be much
            // smaller.
            observe_remote_offload_decision(
                OFFLOAD_DECISION_LOCAL,
                OFFLOAD_REASON_NOT_LAZY_PATTERN,
            );
            return None;
        }
        ""
    };
    let mut ranges = Vec::with_capacity(req_ctx.ranges.len());
    for ran in &req_ctx.ranges {
        let start = Bytes::copy_from_slice(&ran.start);
        let end = Bytes::copy_from_slice(&ran.end);
        ranges.push((start, end))
    }
    let blocks_size = if ranges.len() < remote_ctx.cop_num_ranges {
        snap.estimated_range_blocks_size(&ranges)
    } else {
        // skip calculate blocks size if the number of ranges is too large.
        remote_ctx.cop_min_blocks_size
    };
    let min_blocks_size =
        calc_min_blocks_size(req_ctx.txn_start_ts, remote_ctx.cop_min_blocks_size);
    COPR_REMOTE_BLOCKS_ESTIMATED_SIZE_HISTOGRAM.observe(blocks_size as f64);
    COPR_REMOTE_BLOCKS_THRESHOLD_SIZE_HISTOGRAM.observe(min_blocks_size as f64);
    if blocks_size < min_blocks_size {
        observe_remote_offload_decision(OFFLOAD_DECISION_LOCAL, OFFLOAD_REASON_BLOCKS_TOO_SMALL);
        return None;
    }
    COPR_REMOTE_DAG_ESTIMATE_BLOCKS_HISTOGRAM.observe(blocks_size as f64);
    let tag = format!(
        "ks{}:{}:{}:{}",
        keyspace_id,
        snap.get_id(),
        snap.get_version(),
        req_ctx.txn_start_ts.into_inner()
    );
    info!(
        "{} {} send remote coprocessor blocks_size:{} ranges:{}",
        tag,
        lazy_remote_pattern,
        blocks_size,
        ranges.len(),
    );
    // reassemble a coprocessor request.
    let mut cop_req = kvproto::coprocessor::Request::default();
    cop_req.set_context(req_ctx.context.clone());
    cop_req.tp = REQ_TYPE_DAG;
    cop_req.start_ts = req_ctx.txn_start_ts.into_inner();
    cop_req.data = dag.write_to_bytes().unwrap();
    cop_req.ranges = req_ctx.ranges.clone().into();
    // Set the `paging_size` to a large enough value to reduce the number of
    // requests.
    cop_req.paging_size = u32::MAX as u64;
    let handler = Some(
        RemoteDagDispatcher::new(
            cop_req,
            snap,
            ranges,
            req_ctx.bypass_locks.clone(),
            remote_ctx,
            worker_addr,
            tag,
            req_ctx.deadline,
        )
        .into_boxed(),
    );
    observe_remote_offload_decision(OFFLOAD_DECISION_OFFLOAD, offload_reason);
    handler
}

fn is_index_full_scan(dag: &DagRequest) -> bool {
    let executors = dag.get_executors();
    executors.len() == 1 && executors[0].get_tp() == ExecType::TypeIndexScan
}

fn apply_congestion_hotfix(
    remote_ctx: &RemoteContext,
    lazy_remote_pattern: &str,
    schedule_wait_time: Duration,
    mut should_offload: bool,
    offload_reason: &mut &'static str,
) -> bool {
    if remote_ctx.congestion_scale_enabled
        && schedule_wait_time >= remote_ctx.congestion_scale_schedule_wait_threshold
    {
        let scaled_threshold_size = ((remote_ctx.cop_min_blocks_size as f64
            * remote_ctx.congestion_threshold_factor)
            .max(1.0)) as usize;
        let scaled_threshold_duration = remote_ctx
            .cop_min_process_duration
            .mul_f64(remote_ctx.congestion_threshold_factor);
        let scaled_should_offload = remote_ctx.should_offload_with_threshold(
            lazy_remote_pattern,
            scaled_threshold_size,
            scaled_threshold_duration,
        );
        observe_remote_offload_congestion_decision(
            OFFLOAD_CONGESTION_MODE_SCALE,
            if scaled_should_offload {
                OFFLOAD_DECISION_OFFLOAD
            } else {
                OFFLOAD_DECISION_LOCAL
            },
        );
        if !should_offload && scaled_should_offload {
            *offload_reason = OFFLOAD_REASON_SCALED_BY_CONGESTION;
        }
        should_offload = scaled_should_offload;
    }

    if remote_ctx.congestion_bypass_enabled
        && schedule_wait_time >= remote_ctx.congestion_bypass_schedule_wait_threshold
    {
        if !should_offload {
            should_offload = true;
            *offload_reason = OFFLOAD_REASON_BYPASSED_BY_CONGESTION;
        }
        observe_remote_offload_congestion_decision(
            OFFLOAD_CONGESTION_MODE_BYPASS,
            if should_offload {
                OFFLOAD_DECISION_OFFLOAD
            } else {
                OFFLOAD_DECISION_LOCAL
            },
        );
    }
    should_offload
}

#[inline]
fn observe_remote_offload_decision(decision: &str, reason: &str) {
    COPR_REMOTE_OFFLOAD_DECISION_COUNTER
        .with_label_values(&[decision, reason])
        .inc();
}

#[inline]
fn observe_remote_offload_congestion_decision(mode: &str, decision: &str) {
    COPR_REMOTE_OFFLOAD_CONGESTION_COUNTER
        .with_label_values(&[mode, decision])
        .inc();
}

pub struct RemoteDagDispatcher {
    req: kvproto::coprocessor::Request,
    snap: SnapAccess,
    ranges: Vec<(Bytes, Bytes)>,
    bypass_locks: TsSet,
    remote_ctx: RemoteContext,
    worker_addr: String,
    tag: String,
    deadline: Deadline,
}

impl RemoteDagDispatcher {
    fn new(
        req: kvproto::coprocessor::Request,
        snap: SnapAccess,
        ranges: Vec<(Bytes, Bytes)>,
        bypass_locks: TsSet,
        remote_ctx: RemoteContext,
        worker_addr: String,
        tag: String,
        deadline: Deadline,
    ) -> Self {
        Self {
            req,
            snap,
            ranges,
            bypass_locks,
            remote_ctx,
            worker_addr,
            tag,
            deadline,
        }
    }

    fn check_locks(&self) -> Result<()> {
        let mut stats = Statistics::default();
        let mut lock_iter = self.snap.new_iterator(LOCK_CF, false, false, None, true);
        for (start, end) in &self.ranges {
            lock_iter.set_range(start.clone(), end.clone());
            check_locks(
                &mut lock_iter,
                &self.bypass_locks,
                self.req.start_ts,
                &mut stats,
            )?;
        }
        Ok(())
    }

    async fn dispatch(&self, deadline: Deadline) -> Result<Vec<u8>> {
        let cop_req: Vec<u8> = self.req.write_to_bytes().unwrap();
        let (_, req_body) = encode_remote_request_body(
            &cop_req,
            &self.ranges,
            self.req.start_ts,
            &self.snap,
            false,
        );
        let req_body = Bytes::from(req_body);

        let mut backoff = ExponentialBackoff::new(RETRY_BASE_DELAY, RETRY_MAX_DELAY, usize::MAX);
        loop {
            match remote_request(
                &self.remote_ctx,
                &self.worker_addr,
                &self.tag,
                req_body.clone(),
                deadline,
            )
            .await
            {
                Ok(data) => return Ok(data),
                Err(err @ Error::RemoteNetwork(_) | err @ Error::RemoteServiceUnavailable(_)) => {
                    let dur_left: Duration =
                        deadline.check().map_err(|_| Error::DeadlineExceeded)?;

                    warn!(
                        "{} dispatch remote coprocessor error {:?}, attempts {}, {:?} until deadline",
                        self.tag,
                        err,
                        backoff.current_attempts(),
                        dur_left,
                    );
                    if let Ok(delay) = backoff.next_delay() {
                        sleep_async(delay).await;
                    } else {
                        // Should not reach here. But still handle the error for safety.
                        error!("{} dispatch remote coprocessor: retry limit exceeded", self.tag; "backoff" => ?backoff);
                        return Err(err);
                    }
                }
                Err(err) => return Err(err),
            }
        }
    }
}

#[async_trait]
impl RequestHandler for RemoteDagDispatcher {
    async fn handle_request(&mut self) -> Result<MemoryTraceGuard<kvproto::coprocessor::Response>> {
        self.check_locks()?;
        let ret = self.dispatch(self.deadline).await;
        match ret {
            Ok(data) => {
                let memory_size = data.capacity();
                let mut resp = kvproto::coprocessor::Response::default();
                resp.merge_from_bytes(&data).unwrap();
                let processed_size = resp
                    .get_exec_details_v2()
                    .get_scan_detail_v2()
                    .get_processed_versions_size();
                COPR_REMOTE_PROCESSED_SIZE.inc_by(processed_size);
                Ok(MEMTRACE_ROOT.trace_guard(resp, memory_size))
            }
            Err(Error::Other(e)) => {
                error!("{} remote coprocessor failed, error {}", self.tag, e);
                let mut resp = kvproto::coprocessor::Response::default();
                resp.set_other_error(e);
                Ok(resp.into())
            }
            Err(e) => {
                error!("{} remote coprocessor failed, error {:?}", self.tag, e);
                Err(e)
            }
        }
    }

    async fn handle_streaming_request(
        &mut self,
    ) -> Result<(Option<kvproto::coprocessor::Response>, bool)> {
        unimplemented!()
    }
}

impl RemoteContext {
    pub fn extract(
        &self,
        keyspace_id: u32,
        ranges: &[KeyRange],
        dag: &DagRequest,
    ) -> Option<String> {
        let executors = dag.get_executors();
        if executors.is_empty() {
            return None;
        }
        let scan_executor = &executors[0];
        if ranges.len() >= self.cop_num_ranges {
            // Large range pattern.
            let mut str_buf = String::new();
            write!(str_buf, "k{}", keyspace_id).unwrap();
            Self::write_scan_digest(&mut str_buf, scan_executor);
            write!(str_buf, "r").unwrap();
            return Some(str_buf);
        }
        if executors.len() < 3 {
            return None;
        }
        let last_executor = &executors[executors.len() - 1];
        let second_last_executor = &executors[executors.len() - 2];
        if !last_executor.has_limit() || !second_last_executor.has_selection() {
            return None;
        }
        // Selection with limit pattern.
        let mut str_buf = String::new();
        write!(str_buf, "k{}", keyspace_id).unwrap();
        Self::write_scan_digest(&mut str_buf, scan_executor);
        let selection = second_last_executor.get_selection();
        Self::write_selection_digest(&mut str_buf, selection);
        Some(str_buf)
    }

    fn write_scan_digest(s: &mut String, executor: &Executor) {
        match executor.get_tp() {
            ExecType::TypeTableScan => {
                let tbl_scan = executor.get_tbl_scan();
                write!(s, "t{}", tbl_scan.get_table_id()).unwrap();
                for col in tbl_scan.get_columns() {
                    write!(s, "c{}", col.get_column_id()).unwrap();
                }
            }
            ExecType::TypeIndexScan => {
                let idx_scan = executor.get_idx_scan();
                write!(s, "t{}", idx_scan.get_table_id()).unwrap();
                write!(s, "i{}", idx_scan.get_index_id()).unwrap();
                for col in idx_scan.get_columns() {
                    write!(s, "c{}", col.get_column_id()).unwrap();
                }
            }
            _ => {}
        }
    }

    fn write_selection_digest(s: &mut String, selection: &tipb::Selection) {
        s.push('s');
        for expr in selection.get_conditions() {
            Self::extract_expr(s, expr);
        }
    }

    fn extract_expr(s: &mut String, expr: &tipb::Expr) {
        if expr.get_tp() == ColumnRef {
            write!(s, "c{}", expr.get_val().read_i64().unwrap_or_default()).unwrap();
        }
        if !expr.get_children().is_empty() {
            for child in expr.get_children() {
                Self::extract_expr(s, child);
            }
        }
    }
}

#[derive(Default)]
struct RemotePatternStats {
    process_stats: VecDeque<ProcessStat>,
}

#[derive(Default, Copy, Clone)]
struct ProcessStat {
    size: usize,
    duration: Duration,
}

impl RemotePatternStats {
    fn push(&mut self, processed_size: usize, process_duration: Duration) {
        self.process_stats.push_back(ProcessStat {
            size: processed_size,
            duration: process_duration,
        });
        if self.process_stats.len() > 5 {
            self.process_stats.pop_front();
        }
    }

    fn should_offload(&self, threshold_size: usize, threshold_dur: Duration) -> bool {
        if self.process_stats.len() < 2 {
            COPR_REMOTE_LAZY_SHOULD_OFFLOAD_COUNTER
                .with_label_values(&["false"])
                .inc();
            return false;
        }
        let sum_size: usize = self.process_stats.iter().map(|x| x.size).sum();
        let avg_size = sum_size / self.process_stats.len();
        let sum_duration: Duration = self.process_stats.iter().map(|stat| stat.duration).sum();
        let avg_duration = sum_duration / self.process_stats.len() as u32;
        COPR_REMOTE_LAZY_AVG_SIZE_HISTOGRAM.observe(avg_size as f64);
        COPR_REMOTE_LAZY_AVG_DURATION_HISTOGRAM.observe(avg_duration.as_secs_f64());
        let should_offload = avg_size > threshold_size || avg_duration > threshold_dur;
        COPR_REMOTE_LAZY_SHOULD_OFFLOAD_COUNTER
            .with_label_values(&[if should_offload { "true" } else { "false" }])
            .inc();
        should_offload
    }
}

/// If the query has already run for a long time, the additional latency for
/// offloading to remote coprocessor is non-significant, we can decreases the
/// min blocks size to reduce the tikv-server resource consumption.
fn calc_min_blocks_size(start_ts: TimeStamp, config_min_blocks_size: usize) -> usize {
    const LONG_QUERY_MS: u64 = 15 * 1000;
    let elapsed_ms = TimeStamp::physical_now().saturating_sub(start_ts.physical());
    if elapsed_ms > LONG_QUERY_MS * 4 {
        // 60s
        config_min_blocks_size / 8
    } else if elapsed_ms > LONG_QUERY_MS * 2 {
        // 30s
        config_min_blocks_size / 4
    } else if elapsed_ms > LONG_QUERY_MS {
        // 15s
        config_min_blocks_size / 2
    } else {
        config_min_blocks_size
    }
}

pub fn encode_remote_request_body(
    cop_req: &[u8],
    ranges: &[(Bytes, Bytes)],
    start_ts: u64,
    snap: &SnapAccess,
    cache_key: bool,
) -> (String, Vec<u8>) {
    let mem_data = snap.build_mem_data(ranges, start_ts);
    let (key, snap_data) = snap.marshal(ranges, true, cache_key);
    let req_body = encode_remote_cop_request(cop_req, &mem_data, &snap_data);
    (key, req_body)
}

pub fn encode_remote_cop_request(cop_req: &[u8], mem_data: &[u8], snap_data: &[u8]) -> Vec<u8> {
    let extra_len = 4 * 4;
    let mut req_body: Vec<u8> =
        Vec::with_capacity(extra_len + cop_req.len() + mem_data.len() + snap_data.len());
    req_body.put_u32_le(REMOTE_COP_FORMAT_V1);
    req_body.put_u32_le(cop_req.len() as u32);
    req_body.extend_from_slice(cop_req);
    req_body.put_u32_le(mem_data.len() as u32);
    req_body.extend_from_slice(mem_data);
    req_body.put_u32_le(snap_data.len() as u32);
    req_body.extend_from_slice(snap_data);
    req_body
}

pub fn decode_remote_cop_request(body: &[u8]) -> Result<(&[u8], &[u8], &[u8])> {
    let mut body_buf = body;
    let err = Error::Other("failed to decode cop request".to_string());
    if body_buf.len() < 4 {
        return Err(err);
    }
    let format = body_buf.get_u32_le();
    if format != REMOTE_COP_FORMAT_V1 {
        return Err(err);
    }
    if body_buf.len() < 4 {
        return Err(err);
    }
    let req_data_len = body_buf.get_u32_le() as usize;
    if body_buf.len() < req_data_len {
        return Err(err);
    }
    let req_data = &body_buf[..req_data_len];
    body_buf = &body_buf[req_data_len..];
    if body_buf.len() < 4 {
        return Err(Error::Other("invalid cop request".to_string()));
    }
    let mem_data_len = body_buf.get_u32_le() as usize;
    if body_buf.len() < mem_data_len {
        return Err(err);
    }
    let mem_data = &body_buf[..mem_data_len];
    body_buf = &body_buf[mem_data_len..];
    if body_buf.len() < 4 {
        return Err(Error::Other("invalid cop request".to_string()));
    }
    let snap_data_len = body_buf.get_u32_le() as usize;
    if body_buf.len() < snap_data_len {
        return Err(err);
    }
    let snap_data = &body_buf[..snap_data_len];
    Ok((req_data, mem_data, snap_data))
}

#[cfg(test)]
mod tests {
    use codec::number::NumberEncoder;
    use tidb_query_datatype::{FieldTypeAccessor, FieldTypeTp};
    use tipb::{Expr, ScalarFuncSig};

    use super::*;

    #[test]
    fn test_remote_cop_coded() {
        let cop_req = b"cop_req".to_vec();
        let mem_data = b"mem_data".to_vec();
        let snap_data = b"snap_data".to_vec();
        let req_body = encode_remote_cop_request(&cop_req, &mem_data, &snap_data);
        let (cop_req, mem_data, snap_data) = decode_remote_cop_request(&req_body).unwrap();
        assert_eq!(cop_req, "cop_req".as_bytes());
        assert_eq!(mem_data, "mem_data".as_bytes());
        assert_eq!(snap_data, "snap_data".as_bytes());
    }

    #[test]
    fn test_remote_cop_coded_with_empty_mem() {
        let cop_req = b"cop_req".to_vec();
        let mem_data = b"".to_vec();
        let snap_data = b"snap_data".to_vec();
        let req_body = encode_remote_cop_request(&cop_req, &mem_data, &snap_data);
        let (cop_req, mem_data, snap_data) = decode_remote_cop_request(&req_body).unwrap();
        assert_eq!(cop_req, "cop_req".as_bytes());
        assert_eq!(mem_data, "".as_bytes());
        assert_eq!(snap_data, "snap_data".as_bytes());
    }

    #[test]
    fn test_calc_min_blocks() {
        let conf_min_blocks_size = 512usize;
        let ts = TimeStamp::default();
        assert_eq!(calc_min_blocks_size(ts, conf_min_blocks_size), 64);
        let ts = TimeStamp::max();
        assert_eq!(calc_min_blocks_size(ts, conf_min_blocks_size), 512);

        let phys_now = TimeStamp::physical_now();
        let ts = TimeStamp::compose(phys_now - 70 * 1000, 1);
        assert_eq!(calc_min_blocks_size(ts, conf_min_blocks_size), 64);
        let ts = TimeStamp::compose(phys_now - 40 * 1000, 1);
        assert_eq!(calc_min_blocks_size(ts, conf_min_blocks_size), 128);
        let ts = TimeStamp::compose(phys_now - 20 * 1000, 1);
        assert_eq!(calc_min_blocks_size(ts, conf_min_blocks_size), 256);
        let ts = TimeStamp::compose(phys_now - 10 * 1000, 1);
        assert_eq!(calc_min_blocks_size(ts, conf_min_blocks_size), 512);
        let ts = TimeStamp::compose(phys_now + 20 * 1000, 1);
        assert_eq!(calc_min_blocks_size(ts, conf_min_blocks_size), 512);
    }

    #[test]
    fn test_remote_pattern() {
        let mut dag = DagRequest::default();
        dag.mut_executors()
            .push(new_table_scan_executor(1, vec![1, 2, 3]));
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let remote_ctx = RemoteContext::new(
            "a".to_string(),
            "b".to_string(),
            100,
            2,
            Duration::from_millis(10),
            false,
            Duration::from_millis(30),
            0.25,
            false,
            Duration::from_millis(60),
            Arc::new(security::SecurityManager::default()),
            runtime.handle().clone(),
            "".to_string(),
        )
        .unwrap();
        let make_key_range = |start: u8, end: u8| KeyRange {
            start: vec![start],
            end: vec![end],
            ..Default::default()
        };
        let small_key_ranges = vec![make_key_range(1, 2)];
        assert!(remote_ctx.extract(1, &small_key_ranges, &dag).is_none());
        let large_key_ranges = vec![
            make_key_range(1, 2),
            make_key_range(3, 4),
            make_key_range(5, 6),
        ];
        let large_key_range_pattern = remote_ctx.extract(1, &large_key_ranges, &dag).unwrap();
        assert_eq!(large_key_range_pattern, "k1t1c1c2c3r");

        assert!(remote_ctx.extract(1, &small_key_ranges, &dag).is_none());
        dag.mut_executors().push(new_selection(vec![1, 2]));
        assert!(remote_ctx.extract(1, &small_key_ranges, &dag).is_none());
        dag.mut_executors().push(new_limit(100));
        let tbl_pattern = remote_ctx.extract(1, &small_key_ranges, &dag).unwrap();
        assert_eq!(tbl_pattern, "k1t1c1c2c3sc1c2");

        let mut idx_dag = dag.clone();
        let executors = idx_dag.mut_executors();
        executors[0] = new_index_scan_executor(3, 2, vec![1, 2, 3]);
        let idx_pattern = remote_ctx.extract(1, &small_key_ranges, &idx_dag).unwrap();
        assert_eq!(idx_pattern, "k1t3i2c1c2c3sc1c2");

        let short_process_dur = Duration::from_millis(5);
        let long_process_dur = Duration::from_millis(100);
        remote_ctx.report_lazy_remote_pattern(tbl_pattern.clone(), 101, long_process_dur);
        assert!(!remote_ctx.should_offload(&tbl_pattern));
        remote_ctx.report_lazy_remote_pattern(tbl_pattern.clone(), 101, long_process_dur);
        assert!(remote_ctx.should_offload(&tbl_pattern));

        #[derive(Debug)]
        struct Case {
            processed_size: usize,
            process_duration: Duration,
            should_offload: bool,
        }
        let cases = vec![
            Case {
                processed_size: 50,
                process_duration: short_process_dur,
                should_offload: false,
            },
            Case {
                processed_size: 50,
                process_duration: long_process_dur,
                should_offload: true,
            },
            Case {
                processed_size: 101,
                process_duration: short_process_dur,
                should_offload: true,
            },
            Case {
                processed_size: 101,
                process_duration: long_process_dur,
                should_offload: true,
            },
        ];
        for case in cases {
            for _ in 0..10 {
                remote_ctx.report_lazy_remote_pattern(
                    tbl_pattern.clone(),
                    case.processed_size,
                    case.process_duration,
                );
            }
            assert_eq!(
                remote_ctx.should_offload(&tbl_pattern),
                case.should_offload,
                "case: {:?}",
                case
            );
        }
    }

    #[test]
    fn test_try_remote_dag_handler_no_remote_ctx_reason() {
        let before = COPR_REMOTE_OFFLOAD_DECISION_COUNTER
            .with_label_values(&[OFFLOAD_DECISION_LOCAL, OFFLOAD_REASON_NO_REMOTE_CTX])
            .get();
        let req_ctx = ReqContext::default_for_test();
        let dag = DagRequest::default();
        assert!(
            try_remote_dag_handler(None, &dag, &req_ctx, None, None, Duration::default()).is_none()
        );
        let after = COPR_REMOTE_OFFLOAD_DECISION_COUNTER
            .with_label_values(&[OFFLOAD_DECISION_LOCAL, OFFLOAD_REASON_NO_REMOTE_CTX])
            .get();
        assert_eq!(after, before + 1);
    }

    #[test]
    fn test_try_remote_dag_handler_no_snapshot_reason() {
        let before = COPR_REMOTE_OFFLOAD_DECISION_COUNTER
            .with_label_values(&[OFFLOAD_DECISION_LOCAL, OFFLOAD_REASON_NO_SNAPSHOT])
            .get();
        let req_ctx = ReqContext::default_for_test();
        let dag = DagRequest::default();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let remote_ctx = RemoteContext::new(
            "http://remote-worker".to_string(),
            "http://cop-worker".to_string(),
            100,
            2,
            Duration::from_millis(10),
            false,
            Duration::from_millis(30),
            0.25,
            false,
            Duration::from_millis(60),
            Arc::new(security::SecurityManager::default()),
            runtime.handle().clone(),
            "".to_string(),
        )
        .unwrap();
        assert!(
            try_remote_dag_handler(
                None,
                &dag,
                &req_ctx,
                Some(remote_ctx),
                None,
                Duration::default()
            )
            .is_none()
        );
        let after = COPR_REMOTE_OFFLOAD_DECISION_COUNTER
            .with_label_values(&[OFFLOAD_DECISION_LOCAL, OFFLOAD_REASON_NO_SNAPSHOT])
            .get();
        assert_eq!(after, before + 1);
    }

    #[test]
    fn test_remote_pattern_should_offload_metrics() {
        let mut stats = RemotePatternStats::default();
        let false_before = COPR_REMOTE_LAZY_SHOULD_OFFLOAD_COUNTER
            .with_label_values(&["false"])
            .get();
        let true_before = COPR_REMOTE_LAZY_SHOULD_OFFLOAD_COUNTER
            .with_label_values(&["true"])
            .get();
        let avg_size_count_before = COPR_REMOTE_LAZY_AVG_SIZE_HISTOGRAM.get_sample_count();
        let avg_dur_count_before = COPR_REMOTE_LAZY_AVG_DURATION_HISTOGRAM.get_sample_count();

        assert!(!stats.should_offload(100, Duration::from_millis(10)));
        stats.push(101, Duration::from_millis(1));
        stats.push(101, Duration::from_millis(1));
        assert!(stats.should_offload(100, Duration::from_secs(1)));

        let false_after = COPR_REMOTE_LAZY_SHOULD_OFFLOAD_COUNTER
            .with_label_values(&["false"])
            .get();
        let true_after = COPR_REMOTE_LAZY_SHOULD_OFFLOAD_COUNTER
            .with_label_values(&["true"])
            .get();
        let avg_size_count_after = COPR_REMOTE_LAZY_AVG_SIZE_HISTOGRAM.get_sample_count();
        let avg_dur_count_after = COPR_REMOTE_LAZY_AVG_DURATION_HISTOGRAM.get_sample_count();

        assert_eq!(false_after, false_before + 1);
        assert_eq!(true_after, true_before + 1);
        assert_eq!(avg_size_count_after, avg_size_count_before + 1);
        assert_eq!(avg_dur_count_after, avg_dur_count_before + 1);
    }

    #[test]
    fn test_apply_congestion_hotfix_scale_not_triggered_below_threshold() {
        let (remote_ctx, pattern) = new_remote_ctx_for_congestion_test(
            true,
            Duration::from_millis(30),
            0.25,
            false,
            Duration::from_millis(60),
            20,
            Duration::from_millis(10),
        );
        let mut reason = OFFLOAD_REASON_OFFLOAD;
        let scale_before = COPR_REMOTE_OFFLOAD_CONGESTION_COUNTER
            .with_label_values(&[OFFLOAD_CONGESTION_MODE_SCALE, OFFLOAD_DECISION_LOCAL])
            .get();
        let should_offload = apply_congestion_hotfix(
            &remote_ctx,
            &pattern,
            Duration::from_millis(29),
            false,
            &mut reason,
        );
        let scale_after = COPR_REMOTE_OFFLOAD_CONGESTION_COUNTER
            .with_label_values(&[OFFLOAD_CONGESTION_MODE_SCALE, OFFLOAD_DECISION_LOCAL])
            .get();
        assert!(!should_offload);
        assert_eq!(reason, OFFLOAD_REASON_OFFLOAD);
        assert_eq!(scale_after, scale_before);
    }

    #[test]
    fn test_apply_congestion_hotfix_scale_promote_to_offload() {
        let (remote_ctx, pattern) = new_remote_ctx_for_congestion_test(
            true,
            Duration::from_millis(30),
            0.25,
            false,
            Duration::from_millis(60),
            20,
            Duration::from_millis(10),
        );
        let mut reason = OFFLOAD_REASON_OFFLOAD;
        let scale_before = COPR_REMOTE_OFFLOAD_CONGESTION_COUNTER
            .with_label_values(&[OFFLOAD_CONGESTION_MODE_SCALE, OFFLOAD_DECISION_OFFLOAD])
            .get();
        let should_offload = apply_congestion_hotfix(
            &remote_ctx,
            &pattern,
            Duration::from_millis(30),
            false,
            &mut reason,
        );
        let scale_after = COPR_REMOTE_OFFLOAD_CONGESTION_COUNTER
            .with_label_values(&[OFFLOAD_CONGESTION_MODE_SCALE, OFFLOAD_DECISION_OFFLOAD])
            .get();
        assert!(should_offload);
        assert_eq!(reason, OFFLOAD_REASON_SCALED_BY_CONGESTION);
        assert!(scale_after >= scale_before + 1);
    }

    #[test]
    fn test_apply_congestion_hotfix_bypass_promote_to_offload() {
        let (remote_ctx, pattern) = new_remote_ctx_for_congestion_test(
            false,
            Duration::from_millis(30),
            0.25,
            true,
            Duration::from_millis(60),
            5,
            Duration::from_millis(2),
        );
        let mut reason = OFFLOAD_REASON_OFFLOAD;
        let bypass_before = COPR_REMOTE_OFFLOAD_CONGESTION_COUNTER
            .with_label_values(&[OFFLOAD_CONGESTION_MODE_BYPASS, OFFLOAD_DECISION_OFFLOAD])
            .get();
        let should_offload = apply_congestion_hotfix(
            &remote_ctx,
            &pattern,
            Duration::from_millis(60),
            false,
            &mut reason,
        );
        let bypass_after = COPR_REMOTE_OFFLOAD_CONGESTION_COUNTER
            .with_label_values(&[OFFLOAD_CONGESTION_MODE_BYPASS, OFFLOAD_DECISION_OFFLOAD])
            .get();
        assert!(should_offload);
        assert_eq!(reason, OFFLOAD_REASON_BYPASSED_BY_CONGESTION);
        assert!(bypass_after >= bypass_before + 1);
    }

    #[test]
    fn test_apply_congestion_hotfix_scale_and_bypass_both_enabled() {
        let (remote_ctx, pattern) = new_remote_ctx_for_congestion_test(
            true,
            Duration::from_millis(30),
            0.25,
            true,
            Duration::from_millis(60),
            5,
            Duration::from_millis(2),
        );
        let mut reason = OFFLOAD_REASON_OFFLOAD;
        let scale_local_before = COPR_REMOTE_OFFLOAD_CONGESTION_COUNTER
            .with_label_values(&[OFFLOAD_CONGESTION_MODE_SCALE, OFFLOAD_DECISION_LOCAL])
            .get();
        let bypass_offload_before = COPR_REMOTE_OFFLOAD_CONGESTION_COUNTER
            .with_label_values(&[OFFLOAD_CONGESTION_MODE_BYPASS, OFFLOAD_DECISION_OFFLOAD])
            .get();

        let should_offload = apply_congestion_hotfix(
            &remote_ctx,
            &pattern,
            Duration::from_millis(60),
            false,
            &mut reason,
        );

        let scale_local_after = COPR_REMOTE_OFFLOAD_CONGESTION_COUNTER
            .with_label_values(&[OFFLOAD_CONGESTION_MODE_SCALE, OFFLOAD_DECISION_LOCAL])
            .get();
        let bypass_offload_after = COPR_REMOTE_OFFLOAD_CONGESTION_COUNTER
            .with_label_values(&[OFFLOAD_CONGESTION_MODE_BYPASS, OFFLOAD_DECISION_OFFLOAD])
            .get();
        assert!(should_offload);
        assert_eq!(reason, OFFLOAD_REASON_BYPASSED_BY_CONGESTION);
        assert!(scale_local_after >= scale_local_before + 1);
        assert!(bypass_offload_after >= bypass_offload_before + 1);
    }

    #[test]
    fn test_apply_congestion_hotfix_bypass_keeps_scaled_reason_when_already_offload() {
        let (remote_ctx, pattern) = new_remote_ctx_for_congestion_test(
            true,
            Duration::from_millis(30),
            0.25,
            true,
            Duration::from_millis(60),
            20,
            Duration::from_millis(10),
        );
        let mut reason = OFFLOAD_REASON_OFFLOAD;
        let should_offload = apply_congestion_hotfix(
            &remote_ctx,
            &pattern,
            Duration::from_millis(60),
            false,
            &mut reason,
        );
        assert!(should_offload);
        assert_eq!(reason, OFFLOAD_REASON_SCALED_BY_CONGESTION);
    }

    fn new_remote_ctx_for_congestion_test(
        scale_enabled: bool,
        scale_threshold: Duration,
        scale_factor: f64,
        bypass_enabled: bool,
        bypass_threshold: Duration,
        processed_size: usize,
        processed_duration: Duration,
    ) -> (RemoteContext, String) {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let remote_ctx = RemoteContext::new(
            "http://remote-worker".to_string(),
            "http://cop-worker".to_string(),
            100,
            2,
            Duration::from_millis(30),
            scale_enabled,
            scale_threshold,
            scale_factor,
            bypass_enabled,
            bypass_threshold,
            Arc::new(security::SecurityManager::default()),
            runtime.handle().clone(),
            "".to_string(),
        )
        .unwrap();
        let pattern = "k1t1c1".to_string();
        remote_ctx.report_lazy_remote_pattern(pattern.clone(), processed_size, processed_duration);
        remote_ctx.report_lazy_remote_pattern(pattern.clone(), processed_size, processed_duration);
        (remote_ctx, pattern)
    }

    #[derive(Clone, Copy)]
    enum CongestionBenchWorkload {
        DenseHealthyNoCongestion,
        DenseHeavyRequestBaseOffload,
        SparseRangeMildNoControls,
        SparseRangeMildScaleOnly,
        SparseRangeBelowScaleThreshold,
        SparseRangeBurstHeavyBaseOffload,
        SparseRangeSevereBypassOnly,
        SparseRangeSevereScaleThenBypassFallback,
        SparseRangeSevereScaleWinsWithBypass,
    }

    impl CongestionBenchWorkload {
        fn name(self) -> &'static str {
            match self {
                Self::DenseHealthyNoCongestion => "dense_healthy_no_congestion",
                Self::DenseHeavyRequestBaseOffload => "dense_heavy_request_base_offload",
                Self::SparseRangeMildNoControls => "sparse_range_mild_no_controls",
                Self::SparseRangeMildScaleOnly => "sparse_range_mild_scale_only",
                Self::SparseRangeBelowScaleThreshold => "sparse_range_below_scale_threshold",
                Self::SparseRangeBurstHeavyBaseOffload => "sparse_range_burst_heavy_base_offload",
                Self::SparseRangeSevereBypassOnly => "sparse_range_severe_bypass_only",
                Self::SparseRangeSevereScaleThenBypassFallback => {
                    "sparse_range_severe_scale_then_bypass_fallback"
                }
                Self::SparseRangeSevereScaleWinsWithBypass => {
                    "sparse_range_severe_scale_wins_with_bypass"
                }
            }
        }

        fn profile(self) -> &'static str {
            match self {
                Self::DenseHealthyNoCongestion | Self::DenseHeavyRequestBaseOffload => "dense",
                Self::SparseRangeMildNoControls
                | Self::SparseRangeMildScaleOnly
                | Self::SparseRangeBelowScaleThreshold
                | Self::SparseRangeBurstHeavyBaseOffload
                | Self::SparseRangeSevereBypassOnly
                | Self::SparseRangeSevereScaleThenBypassFallback
                | Self::SparseRangeSevereScaleWinsWithBypass => "sparse",
            }
        }

        fn expected(self) -> (bool, &'static str) {
            match self {
                Self::DenseHealthyNoCongestion
                | Self::SparseRangeMildNoControls
                | Self::SparseRangeBelowScaleThreshold => {
                    (false, OFFLOAD_REASON_LAZY_SHOULD_OFFLOAD_FALSE)
                }
                Self::DenseHeavyRequestBaseOffload | Self::SparseRangeBurstHeavyBaseOffload => {
                    (true, OFFLOAD_REASON_OFFLOAD)
                }
                Self::SparseRangeMildScaleOnly | Self::SparseRangeSevereScaleWinsWithBypass => {
                    (true, OFFLOAD_REASON_SCALED_BY_CONGESTION)
                }
                Self::SparseRangeSevereBypassOnly
                | Self::SparseRangeSevereScaleThenBypassFallback => {
                    (true, OFFLOAD_REASON_BYPASSED_BY_CONGESTION)
                }
            }
        }

        fn params(self) -> BenchWorkloadParams {
            match self {
                Self::DenseHealthyNoCongestion => BenchWorkloadParams {
                    scale_enabled: false,
                    scale_threshold: Duration::from_millis(30),
                    scale_factor: 0.25,
                    bypass_enabled: false,
                    bypass_threshold: Duration::from_millis(60),
                    processed_size: 20,
                    processed_duration: Duration::from_millis(10),
                    schedule_wait: Duration::from_millis(5),
                },
                Self::DenseHeavyRequestBaseOffload => BenchWorkloadParams {
                    scale_enabled: false,
                    scale_threshold: Duration::from_millis(30),
                    scale_factor: 0.25,
                    bypass_enabled: false,
                    bypass_threshold: Duration::from_millis(60),
                    processed_size: 40,
                    processed_duration: Duration::from_millis(40),
                    schedule_wait: Duration::from_millis(5),
                },
                Self::SparseRangeMildNoControls => BenchWorkloadParams {
                    scale_enabled: false,
                    scale_threshold: Duration::from_millis(30),
                    scale_factor: 0.25,
                    bypass_enabled: false,
                    bypass_threshold: Duration::from_millis(60),
                    processed_size: 20,
                    processed_duration: Duration::from_millis(10),
                    schedule_wait: Duration::from_millis(35),
                },
                Self::SparseRangeMildScaleOnly => BenchWorkloadParams {
                    scale_enabled: true,
                    scale_threshold: Duration::from_millis(30),
                    scale_factor: 0.25,
                    bypass_enabled: false,
                    bypass_threshold: Duration::from_millis(60),
                    processed_size: 20,
                    processed_duration: Duration::from_millis(10),
                    schedule_wait: Duration::from_millis(35),
                },
                Self::SparseRangeBelowScaleThreshold => BenchWorkloadParams {
                    scale_enabled: true,
                    scale_threshold: Duration::from_millis(30),
                    scale_factor: 0.25,
                    bypass_enabled: false,
                    bypass_threshold: Duration::from_millis(60),
                    processed_size: 20,
                    processed_duration: Duration::from_millis(10),
                    schedule_wait: Duration::from_millis(20),
                },
                Self::SparseRangeBurstHeavyBaseOffload => BenchWorkloadParams {
                    scale_enabled: true,
                    scale_threshold: Duration::from_millis(30),
                    scale_factor: 0.25,
                    bypass_enabled: true,
                    bypass_threshold: Duration::from_millis(60),
                    processed_size: 48,
                    processed_duration: Duration::from_millis(35),
                    schedule_wait: Duration::from_millis(20),
                },
                Self::SparseRangeSevereBypassOnly => BenchWorkloadParams {
                    scale_enabled: false,
                    scale_threshold: Duration::from_millis(30),
                    scale_factor: 0.25,
                    bypass_enabled: true,
                    bypass_threshold: Duration::from_millis(60),
                    processed_size: 5,
                    processed_duration: Duration::from_millis(2),
                    schedule_wait: Duration::from_millis(80),
                },
                Self::SparseRangeSevereScaleThenBypassFallback => BenchWorkloadParams {
                    scale_enabled: true,
                    scale_threshold: Duration::from_millis(30),
                    scale_factor: 0.25,
                    bypass_enabled: true,
                    bypass_threshold: Duration::from_millis(60),
                    processed_size: 5,
                    processed_duration: Duration::from_millis(2),
                    schedule_wait: Duration::from_millis(80),
                },
                Self::SparseRangeSevereScaleWinsWithBypass => BenchWorkloadParams {
                    scale_enabled: true,
                    scale_threshold: Duration::from_millis(30),
                    scale_factor: 0.25,
                    bypass_enabled: true,
                    bypass_threshold: Duration::from_millis(60),
                    processed_size: 20,
                    processed_duration: Duration::from_millis(10),
                    schedule_wait: Duration::from_millis(80),
                },
            }
        }
    }

    struct BenchWorkloadParams {
        scale_enabled: bool,
        scale_threshold: Duration,
        scale_factor: f64,
        bypass_enabled: bool,
        bypass_threshold: Duration,
        processed_size: usize,
        processed_duration: Duration,
        schedule_wait: Duration,
    }

    #[test]
    #[ignore = "manual benchmark; enable with CSE_RUN_COPR_CONGESTION_BENCH=1"]
    fn benchmark_congestion_hotfix_workloads() {
        const BENCH_FLAG: &str = "CSE_RUN_COPR_CONGESTION_BENCH";
        if std::env::var(BENCH_FLAG).ok().as_deref() != Some("1") {
            eprintln!("skip benchmark; run with {}=1 and --ignored", BENCH_FLAG);
            return;
        }

        let iterations = std::env::var("CSE_COPR_CONGESTION_BENCH_ITERS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(500_000);
        let workloads = [
            CongestionBenchWorkload::DenseHealthyNoCongestion,
            CongestionBenchWorkload::DenseHeavyRequestBaseOffload,
            CongestionBenchWorkload::SparseRangeMildNoControls,
            CongestionBenchWorkload::SparseRangeMildScaleOnly,
            CongestionBenchWorkload::SparseRangeBelowScaleThreshold,
            CongestionBenchWorkload::SparseRangeBurstHeavyBaseOffload,
            CongestionBenchWorkload::SparseRangeSevereBypassOnly,
            CongestionBenchWorkload::SparseRangeSevereScaleThenBypassFallback,
            CongestionBenchWorkload::SparseRangeSevereScaleWinsWithBypass,
        ];

        eprintln!("workload benchmark iterations={}", iterations);
        eprintln!(
            "{:<52} {:<8} {:>12} {:>10}",
            "workload", "profile", "ns/op", "vs_base"
        );
        let mut base_ns_per_op = 0.0_f64;
        for workload in workloads {
            let elapsed = run_congestion_hotfix_workload(workload, iterations);
            let ns_per_op = elapsed.as_nanos() as f64 / iterations as f64;
            if matches!(workload, CongestionBenchWorkload::DenseHealthyNoCongestion) {
                base_ns_per_op = ns_per_op;
            }
            let ratio = if base_ns_per_op > 0.0 {
                format!("{:.3}x", ns_per_op / base_ns_per_op)
            } else {
                "-".to_string()
            };
            eprintln!(
                "{:<52} {:<8} {:>12.2} {:>10}",
                workload.name(),
                workload.profile(),
                ns_per_op,
                ratio
            );
        }
    }

    fn initial_congestion_bench_reason(base_should_offload: bool) -> &'static str {
        if base_should_offload {
            OFFLOAD_REASON_OFFLOAD
        } else {
            OFFLOAD_REASON_LAZY_SHOULD_OFFLOAD_FALSE
        }
    }

    fn run_congestion_hotfix_workload(
        workload: CongestionBenchWorkload,
        iterations: usize,
    ) -> Duration {
        let params = workload.params();
        let (remote_ctx, pattern) = new_remote_ctx_for_congestion_test(
            params.scale_enabled,
            params.scale_threshold,
            params.scale_factor,
            params.bypass_enabled,
            params.bypass_threshold,
            params.processed_size,
            params.processed_duration,
        );
        let base_should_offload = remote_ctx.should_offload(&pattern);
        let (expected_should_offload, expected_reason) = workload.expected();
        let mut reason = initial_congestion_bench_reason(base_should_offload);
        let single_run_should_offload = apply_congestion_hotfix(
            &remote_ctx,
            &pattern,
            params.schedule_wait,
            base_should_offload,
            &mut reason,
        );
        assert_eq!(
            single_run_should_offload,
            expected_should_offload,
            "unexpected offload decision in workload {}",
            workload.name(),
        );
        assert_eq!(
            reason,
            expected_reason,
            "unexpected offload reason in workload {}",
            workload.name(),
        );

        let start = std::time::Instant::now();
        let mut final_should_offload = false;
        for _ in 0..iterations {
            reason = initial_congestion_bench_reason(base_should_offload);
            final_should_offload = apply_congestion_hotfix(
                &remote_ctx,
                &pattern,
                params.schedule_wait,
                base_should_offload,
                &mut reason,
            );
            std::hint::black_box(final_should_offload);
            std::hint::black_box(reason);
        }
        std::hint::black_box(final_should_offload);
        start.elapsed()
    }

    fn new_table_scan_executor(tbl_id: i64, col_ids: Vec<i64>) -> tipb::Executor {
        let mut executor = tipb::Executor::default();
        executor.set_tp(tipb::ExecType::TypeTableScan);
        let tbl_scan = executor.mut_tbl_scan();
        tbl_scan.set_table_id(tbl_id);
        for col_id in col_ids {
            let mut col = tipb::ColumnInfo::new();
            col.set_column_id(col_id);
            tbl_scan.mut_columns().push(col);
        }
        executor
    }

    fn new_index_scan_executor(tbl_id: i64, index_id: i64, col_ids: Vec<i64>) -> tipb::Executor {
        let mut executor = tipb::Executor::default();
        executor.set_tp(tipb::ExecType::TypeIndexScan);
        let idx_scan = executor.mut_idx_scan();
        idx_scan.set_table_id(tbl_id);
        idx_scan.set_index_id(index_id);
        for col_id in col_ids {
            let mut col = tipb::ColumnInfo::new();
            col.set_column_id(col_id);
            idx_scan.mut_columns().push(col);
        }
        executor
    }

    fn new_selection(col_offs: Vec<i64>) -> tipb::Executor {
        let mut executor = tipb::Executor::default();
        executor.set_tp(tipb::ExecType::TypeSelection);
        let conditions = executor.mut_selection().mut_conditions();
        for col_off in col_offs {
            let mut condition = tipb::Expr::default();
            condition.set_tp(tipb::ExprType::Int64);
            condition.set_sig(ScalarFuncSig::EqInt);
            condition
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);

            let mut col = Expr::default();
            col.set_tp(tipb::ExprType::ColumnRef);
            col.mut_val().write_i64(col_off).unwrap();
            col.mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);

            let mut value = Expr::default();
            value.set_tp(tipb::ExprType::Int64);
            value.mut_val().write_i64(1).unwrap();
            value
                .mut_field_type()
                .as_mut_accessor()
                .set_tp(FieldTypeTp::LongLong);
            condition.mut_children().push(col);
            condition.mut_children().push(value);
            conditions.push(condition);
        }
        executor
    }

    fn new_limit(limit: u64) -> tipb::Executor {
        let mut executor = tipb::Executor::default();
        executor.set_tp(tipb::ExecType::TypeLimit);
        let limit_executor = executor.mut_limit();
        limit_executor.set_limit(limit);
        executor
    }
}
