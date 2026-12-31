// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The complete `/coprocessor/batch` HTTP pipeline: admit and decode one V2
//! envelope, preflight every item, run the items on the worker pool under a
//! deadline taken from the top request's budget, merge the outputs of the
//! items that finished, and encode the combined response.

use std::{future::Future, sync::Arc, time::Duration};

use bytes::Bytes;
use http::{StatusCode, request::Parts};
use hyper::{Body, body::HttpBody};
use kvengine::SnapAccess;
use protobuf::Message;
use resource_metering::FutureExt;
use rfstore::store::RegionSnapshot;
use tikv::coprocessor::{
    REQ_TYPE_ANALYZE, RemoteCopBatchOutput, RemoteCopRequestType, decode_query_digest,
    finalize_remote_cop_batch, parse_request_and_handle_remote_cop_for_batch,
    remote_cop_request_type,
    remote_dispatcher::{decode_remote_analyze_batch, decode_remote_cop_request},
};
use tikv_util::{
    deadline::Deadline, http_response, info, memory::MemoryLimiterGuard, time::Instant, warn,
};
use tracker::{
    GLOBAL_TRACKERS, RequestInfo, RequestType, TrackedFuture, clear_tls_tracker_token,
    set_tls_tracker_token,
};

use crate::{
    metrics::*,
    remote_cop::{record_remote_cop_outcome, record_remote_cop_scan_stats},
    server::{
        Context, coprocessor_draining_response, get_cop_req_tag, get_dfs_remote_cache_addr,
        is_strict_file_memory_quota_err, make_coprocessor_response, memory_pressure_response,
        receive_body_while_accepting,
    },
    worker_limiter::{AcceptedWork, Permit, PermitError},
};

/// One batch request body and the worker memory-limiter charge that covers
/// it, released together.
struct BoundedCoprocessorBatchBody {
    bytes: Bytes,
    _guard: MemoryLimiterGuard,
}

struct BatchHttpError {
    status: StatusCode,
    message: String,
    /// The reason counted once when the error becomes the batch response:
    /// the unary stage reason where the stage is known, `batch_timeout` when
    /// the deadline of a concurrent batch expires. Decode and validation
    /// errors carry none, as on the unary path.
    reason: Option<RemoteCopFailureType>,
}

impl BatchHttpError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            reason: None,
        }
    }

    fn with_reason(mut self, reason: RemoteCopFailureType) -> Self {
        self.reason = Some(reason);
        self
    }
}

#[cfg(test)]
impl std::fmt::Debug for BatchHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BatchHttpError")
            .field("status", &self.status)
            .field("message", &self.message)
            .field("reason", &self.reason.map(|reason| reason.get_str()))
            .finish()
    }
}

struct BatchRequestOutcomeGuard {
    request_type: RemoteCopRequestType,
    succeeded: bool,
}

impl BatchRequestOutcomeGuard {
    fn new(request_type: RemoteCopRequestType) -> Self {
        Self {
            request_type,
            succeeded: false,
        }
    }
}

impl Drop for BatchRequestOutcomeGuard {
    fn drop(&mut self) {
        let outcome = if self.succeeded {
            RemoteCopRequestOutcome::success
        } else {
            RemoteCopRequestOutcome::failure
        };
        record_remote_cop_outcome(self.request_type, outcome);
    }
}

/// Serves one `/coprocessor/batch` request: charges the request body to the
/// worker memory limiter, runs the batch on the worker thread pool, and
/// returns the combined response or an HTTP error.
pub(crate) async fn handle_remote_coprocessor_batch(
    ctx: Arc<Context>,
    request: hyper::Request<Body>,
) -> hyper::Result<hyper::Response<Body>> {
    // Reject new batches before reading their body, as the unary route does.
    // No item has run, so the store's 503 retry repeats no work.
    if ctx.memory_pressure() {
        record_remote_cop_outcome(
            RemoteCopRequestType::Unknown,
            RemoteCopRequestOutcome::failure,
        );
        REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.memory_limiter.inc();
        return Ok(memory_pressure_response());
    }
    // The store sends a fixed-length body that stays alive for the whole
    // batch. Charge it before reading, and reject chunked bodies rather than
    // buffering them without a bound.
    let Some(size) = request.body().size_hint().exact() else {
        return http_response!(
            StatusCode::LENGTH_REQUIRED,
            "coprocessor batch body needs a content length"
        );
    };
    let Ok(guard) = ctx.memory_limiter.acquire(size) else {
        // Do not read an unadmitted body just to classify this failure.
        record_remote_cop_outcome(
            RemoteCopRequestType::Unknown,
            RemoteCopRequestOutcome::failure,
        );
        REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.memory_limiter.inc();
        return http_response!(
            StatusCode::SERVICE_UNAVAILABLE,
            "coprocessor batch memory limit exceeded"
        );
    };
    let (parts, body) = request.into_parts();
    let Some(bytes) =
        receive_body_while_accepting(&ctx.lifecycle, hyper::body::to_bytes(body)).await
    else {
        return Ok(coprocessor_draining_response());
    };
    let body = BoundedCoprocessorBatchBody {
        bytes: bytes?,
        _guard: guard,
    };
    fail::fail_point!("worker_cop_before_http_admission");
    let Some(work) = ctx.lifecycle.try_admit() else {
        return Ok(coprocessor_draining_response());
    };

    // A plain JoinHandle detaches when this HTTP future is dropped. JoinSet
    // instead aborts the coordinator, which owns all item tasks.
    let mut coordinator = tokio::task::JoinSet::new();
    coordinator.spawn_on(
        tikv_util::init_task_local(try_execute_remote_coprocessor_batch(
            Arc::clone(&ctx),
            parts,
            body,
            work,
        )),
        &ctx.thread_pool,
    );
    match coordinator.join_next().await {
        Some(Ok(Ok(response))) => Ok(response),
        Some(Ok(Err(error))) => {
            if let Some(reason) = error.reason {
                REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.get(reason).inc();
            }
            http_response!(error.status, error.message)
        }
        Some(Err(error)) => {
            http_response!(StatusCode::INTERNAL_SERVER_ERROR, format!("{error:?}"))
        }
        None => unreachable!("the coordinator task was spawned"),
    }
}

struct QuotaOwnedBatchItemData {
    mem_data: Bytes,
    snap_data: Bytes,
    _body_owner: Arc<BoundedCoprocessorBatchBody>,
}

struct PreparedRemoteCoprocessorBatchItem {
    request: kvproto::coprocessor::Request,
    data: QuotaOwnedBatchItemData,
}

struct PreparedRemoteCoprocessorBatch {
    top: PreparedRemoteCoprocessorBatchItem,
    children: Vec<(u64, PreparedRemoteCoprocessorBatchItem)>,
}

fn decode_remote_coprocessor_batch_item(
    body: &[u8],
    body_owner: Arc<BoundedCoprocessorBatchBody>,
) -> Result<PreparedRemoteCoprocessorBatchItem, BatchHttpError> {
    let (req_data, mem_data, snap_data) = decode_remote_cop_request(body)
        .map_err(|error| BatchHttpError::new(StatusCode::BAD_REQUEST, format!("{error:?}")))?;
    let mut request = kvproto::coprocessor::Request::default();
    request
        .merge_from_bytes(req_data)
        .map_err(|error| BatchHttpError::new(StatusCode::BAD_REQUEST, format!("{error:?}")))?;
    // The envelope decoder produced `body` from `body_owner.bytes`, and the
    // V1 decoder produced these sub-slices from `body`. Deriving both views
    // from the charged owner keeps that relationship explicit and copy-free.
    let mem_data = body_owner.bytes.slice_ref(mem_data);
    let snap_data = body_owner.bytes.slice_ref(snap_data);
    Ok(PreparedRemoteCoprocessorBatchItem {
        request,
        data: QuotaOwnedBatchItemData {
            mem_data,
            snap_data,
            _body_owner: body_owner,
        },
    })
}

// Every item is decoded and validated before any item takes a permit or builds
// a snapshot, so a malformed or mixed batch fails as one 400 without doing
// work the store would only discard.
fn preflight_remote_coprocessor_batch(
    black_list: &crate::remote_cop::BlackListConfigWithReqTypes,
    top: PreparedRemoteCoprocessorBatchItem,
    children: Vec<(u64, &[u8])>,
    body_owner: Arc<BoundedCoprocessorBatchBody>,
) -> Result<PreparedRemoteCoprocessorBatch, BatchHttpError> {
    // The store batches only Analyze, and items skip the unary route's
    // DAG-only steps (the TopN paging rewrite and IA prefetch). A store that
    // batches another type falls back to V1 on 422.
    if top.request.get_tp() != REQ_TYPE_ANALYZE {
        return Err(BatchHttpError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "coprocessor batch supports only Analyze requests",
        ));
    }
    if black_list.rejects_request(&top.request) {
        return Err(batch_black_list_error());
    }

    // Every child is the top request with different ranges and region. The
    // finalizer can merge compatible outputs or serialize non-mergeable ones,
    // but either path requires one uniform request type and payload.
    let children = children
        .into_iter()
        .map(|(task_id, body)| {
            let item = decode_remote_coprocessor_batch_item(body, Arc::clone(&body_owner))?;
            if item.request.get_tp() != top.request.get_tp() {
                return Err(BatchHttpError::new(
                    StatusCode::BAD_REQUEST,
                    "coprocessor batch child type differs from the top request",
                ));
            }
            if item.request.get_data() != top.request.get_data() {
                return Err(BatchHttpError::new(
                    StatusCode::BAD_REQUEST,
                    "coprocessor batch child payload differs from the top request",
                ));
            }
            if black_list.rejects_request(&item.request) {
                return Err(batch_black_list_error());
            }
            Ok((task_id, item))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PreparedRemoteCoprocessorBatch { top, children })
}

struct BatchTrackerGuard(tracker::TrackerToken);

impl BatchTrackerGuard {
    fn new(request: &kvproto::coprocessor::Request, task_id: Option<u64>) -> Self {
        let mut request_info = RequestInfo::new(
            request.get_context(),
            RequestType::Unknown,
            request.start_ts,
        );
        if let Some(task_id) = task_id {
            request_info.task_id = task_id;
        }
        Self(GLOBAL_TRACKERS.insert(tracker::Tracker::new(request_info)))
    }

    fn token(&self) -> tracker::TrackerToken {
        self.0
    }
}

impl Drop for BatchTrackerGuard {
    fn drop(&mut self) {
        GLOBAL_TRACKERS.remove(self.0);
    }
}

/// Holds an item's admission while its snapshot is built, so an aborted item
/// cannot release it while snapshot IO still runs.
struct BatchItemAdmission {
    data: QuotaOwnedBatchItemData,
    _permit: Permit,
}

impl BatchItemAdmission {
    fn new(data: QuotaOwnedBatchItemData, permit: Permit) -> Self {
        REMOTE_COPR_PROCESSING_REQ_COUNTER.inc();
        Self {
            data,
            _permit: permit,
        }
    }
}

impl Drop for BatchItemAdmission {
    fn drop(&mut self) {
        REMOTE_COPR_PROCESSING_REQ_COUNTER.dec();
    }
}

fn batch_black_list_error() -> BatchHttpError {
    BatchHttpError::new(StatusCode::FORBIDDEN, "rejected")
        .with_reason(RemoteCopFailureType::black_list)
}

/// The deadline of a concurrent batch expired before or while its items ran.
/// Any item this aborts may be in any stage, so the reason names no stage.
fn batch_timeout_error() -> BatchHttpError {
    BatchHttpError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "coprocessor batch timed out",
    )
    .with_reason(RemoteCopFailureType::batch_timeout)
}

fn batch_task_join_error(error: tokio::task::JoinError) -> BatchHttpError {
    BatchHttpError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("{error:?}"))
}

/// Runs the item futures on the worker pool all at once, under the request
/// deadline. Outputs come back in the order of `futures`, whatever the
/// completion order. An item's `BatchHttpError` stops the batch; its `Ok`
/// payload passes through as is. Dropping the set aborts every task it still
/// owns, so failure, timeout, or cancellation stops waiting immediately.
async fn execute_batch_items_concurrently<F, T>(
    thread_pool: &tokio::runtime::Handle,
    futures: Vec<F>,
    deadline: Deadline,
) -> Result<Vec<T>, BatchHttpError>
where
    F: Future<Output = Result<T, BatchHttpError>> + Send + 'static,
    T: Send + 'static,
{
    let remaining = deadline.check().map_err(|_| batch_timeout_error())?;
    let mut tasks = tokio::task::JoinSet::new();
    let run = async {
        let mut outputs = Vec::with_capacity(futures.len());
        for (index, future) in futures.into_iter().enumerate() {
            tasks.spawn_on(
                tikv_util::init_task_local(async move { (index, future.await) }),
                thread_pool,
            );
        }
        while let Some(joined) = tasks.join_next().await {
            let (index, output) = joined.map_err(batch_task_join_error)?;
            outputs.push((index, output?));
        }
        outputs.sort_by_key(|(index, _)| *index);
        Ok(outputs.into_iter().map(|(_, output)| output).collect())
    };
    match tokio::time::timeout(remaining, run).await {
        Ok(result) => result,
        Err(_) => Err(batch_timeout_error()),
    }
}

/// Runs the item futures on the worker pool one at a time until `deadline` and
/// returns the outputs of the items that finished, in the order of `futures`.
///
/// The item that runs out of time is aborted and the items after it never
/// start, so the outputs are a prefix of the batch, and the caller reports the
/// rest for retry. An item's `BatchHttpError` still stops the batch.
async fn execute_batch_items_serially<F, T>(
    thread_pool: &tokio::runtime::Handle,
    futures: Vec<F>,
    deadline: Deadline,
) -> Result<Vec<T>, BatchHttpError>
where
    F: Future<Output = Result<T, BatchHttpError>> + Send + 'static,
    T: Send + 'static,
{
    let mut outputs = Vec::with_capacity(futures.len());
    for future in futures {
        // An item with no time left would start work that is aborted at once.
        let Ok(remaining) = deadline.check() else {
            break;
        };
        // The set owns the item, so a timeout that ends this loop aborts it.
        let mut task = tokio::task::JoinSet::new();
        task.spawn_on(tikv_util::init_task_local(future), thread_pool);
        let Ok(joined) = tokio::time::timeout(remaining, task.join_next()).await else {
            break;
        };
        let output = joined
            .expect("the item task was spawned")
            .map_err(batch_task_join_error)??;
        outputs.push(output);
    }
    Ok(outputs)
}

/// The execution time shared by the items of a serial batch.
///
/// The client stops waiting when the request budget ends: client-go copies its
/// RPC timeout into `max_execution_duration_ms`. Items that scan until then
/// produce a response nobody receives, and the client repeats the whole batch.
/// Reserve one item's share of the budget for the merge, the encoding, and the
/// two hops back to the client, so the items that finished can be delivered.
/// TiDB scales the budget by the item count, which makes that share one
/// standalone request timeout. This is the rule TiKV applies to its serial
/// store batches (tikv/tikv#20088).
///
/// The reserve is best effort: the store starts its clock for the same budget
/// before it prepares the batch and before any retry of this request, and
/// nothing bounds the merge.
///
/// Uses whole milliseconds to match `max_execution_duration_ms`, and rounds the
/// reserve down. `decode_remote_analyze_batch` rejects a batch without
/// children, so the items keep at least half of the budget.
fn serial_batch_item_budget(request_budget: Duration, child_count: usize) -> Duration {
    let budget_ms = request_budget.as_millis() as u64;
    Duration::from_millis(budget_ms - budget_ms / (child_count as u64 + 1))
}

type RemoteBatchItemOutput = tikv::coprocessor::Result<RemoteCopBatchOutput>;

/// Maps a strict file memory quota error to the item's `MemoryQuotaExceeded`,
/// which the client retries like a memory-limited snapshot (see
/// `execute_remote_coprocessor_batch_item`). Any other item result is
/// preserved for the batch finalizer.
fn map_strict_file_quota_error(tag: &str, result: RemoteBatchItemOutput) -> RemoteBatchItemOutput {
    match result {
        Err(error) if is_strict_file_memory_quota_err(&error) => {
            warn!(
                "remote coprocessor batch hit strict file memory quota limit";
                "tag" => tag,
                "err" => ?error,
            );
            Err(tikv::coprocessor::Error::MemoryQuotaExceeded)
        }
        result => result,
    }
}

async fn execute_remote_coprocessor_batch_item(
    ctx: Arc<Context>,
    cache_addr: Option<String>,
    item: PreparedRemoteCoprocessorBatchItem,
    deadline: Deadline,
) -> Result<RemoteBatchItemOutput, BatchHttpError> {
    let PreparedRemoteCoprocessorBatchItem { request, data } = item;
    let keyspace_id = request.get_context().get_keyspace_id();
    let tag = get_cop_req_tag(&request);
    REMOTE_COPR_RANGE_COUNT_HISTOGRAM.observe(request.get_ranges().len() as f64);
    // The batch executor aborts this item at the batch deadline, so the
    // permit wait needs no timer of its own.
    let permit = match ctx.coprocessor_limiter.acquire_permit(keyspace_id).await {
        Ok(permit) => permit,
        Err(PermitError::Closed) => {
            // Closing one item's wait must not turn normal termination into an
            // infrastructure failure that aborts the batch's accepted items.
            REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.draining.inc();
            return Ok(Err(tikv::coprocessor::Error::MaxPendingTasksExceeded));
        }
        Err(PermitError::QueueFull) => {
            return Err(BatchHttpError::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "coprocessor request wait queue is full",
            )
            .with_reason(RemoteCopFailureType::queue_full));
        }
    };
    // Recheck after the permit wait, as the unary route does, and fail only
    // this item, like a snapshot that the memory limiter rejects.
    if ctx.memory_pressure() {
        REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.memory_limiter.inc();
        return Ok(Err(tikv::coprocessor::Error::MemoryQuotaExceeded));
    }
    let admission = BatchItemAdmission::new(data, permit);

    let snap_start = Instant::now_coarse();
    let snap_ctx = ctx.get_snap_ctx(cache_addr.as_deref());
    let memory_limiter = ctx.memory_limiter.clone();
    let snap_tag = tag.clone();
    // Snapshot construction starts DFS downloads and blocking file work that
    // an abort cannot stop. Build it in its own task: an aborted item then
    // only stops waiting, and the detached task keeps the admission until
    // that work drains. The scan stays in this task, so it is still aborted.
    let prepare = TrackedFuture::new(async move {
        let result = SnapAccess::construct_snapshot(
            &snap_tag,
            &snap_ctx,
            &admission.data.mem_data,
            &admission.data.snap_data,
            memory_limiter,
        )
        .await;
        (result, admission)
    })
    .in_resource_metering_tag(ctx.resource_tag_factory.new_tag(request.get_context()));
    let (snapshot, _admission) = ctx
        .thread_pool
        .spawn(tikv_util::init_task_local(prepare))
        .await
        .map_err(batch_task_join_error)?;
    let (snap_access, _memory_guard) = match snapshot {
        Ok(snapshot) => snapshot,
        // The unary route answers 503 here, and the store retries that one
        // request. A batch 503 would make the store repeat every item,
        // including the finished ones, so a worker short of memory might
        // never complete a batch. Fail only this item instead: the client
        // retries a `MemoryQuotaExceeded` item as `server_is_busy`.
        Err(kvengine::Error::MemoryLimitExceeded(_)) => {
            REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.memory_limiter.inc();
            return Ok(Err(tikv::coprocessor::Error::MemoryQuotaExceeded));
        }
        Err(error) => {
            return Err(BatchHttpError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("{error:?}"),
            )
            .with_reason(RemoteCopFailureType::snapshot_error));
        }
    };

    // The deadline passed while this item queued and built its snapshot, the
    // stage the unary route reports as `snapshot_timeout`. Like a handler that
    // runs out of time, this is the item's own outcome: rejecting the batch
    // here would discard the items that already finished.
    if deadline.check().is_err() {
        REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC
            .snapshot_timeout
            .inc();
        return Ok(Err(tikv::coprocessor::Error::DeadlineExceeded));
    }
    let snap = RegionSnapshot::from_snapshot(snap_access, None);
    let process_start = Instant::now_coarse();
    fail::fail_point!("worker_cop_batch_before_execute");
    let output = parse_request_and_handle_remote_cop_for_batch(
        request,
        None,
        deadline,
        ctx.config.cop_max_resp_size.0,
        snap,
    )
    .await;
    let finish_time = Instant::now_coarse();
    let output = map_strict_file_quota_error(&tag, output);
    // Record completed work before another item's infrastructure failure
    // can make the coordinator discard this output. These per-item metrics
    // count logical items; the request duration is the batch's. A handler
    // error is folded into the item's response, so its reason is counted
    // here.
    match &output {
        Ok(success) => {
            let snap_duration = process_start.saturating_duration_since(snap_start);
            let process_duration = finish_time.saturating_duration_since(process_start);
            REMOTE_COPR_SNAPSHOT_HISTOGRAM.observe(snap_duration.as_secs_f64());
            REMOTE_COPR_PROCESS_HISTOGRAM.observe(process_duration.as_secs_f64());
            record_remote_cop_scan_stats(success.scan_stats);
        }
        Err(tikv::coprocessor::Error::DeadlineExceeded) => {
            REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC
                .process_timeout
                .inc();
        }
        Err(tikv::coprocessor::Error::MemoryQuotaExceeded) => {
            REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.memory_limiter.inc();
        }
        Err(_) => {
            REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.process_error.inc();
        }
    }
    Ok(output)
}

fn make_remote_coprocessor_batch_item_future(
    ctx: Arc<Context>,
    cache_addr: Option<String>,
    item: PreparedRemoteCoprocessorBatchItem,
    deadline: Deadline,
    item_tracker: Arc<BatchTrackerGuard>,
    resource_tag: resource_metering::ResourceMeteringTag,
    work: Arc<AcceptedWork>,
) -> impl Future<Output = Result<RemoteBatchItemOutput, BatchHttpError>> + Send + 'static {
    // `TrackedFuture::new` captures the thread-local token and reinstalls it
    // on every poll, so the token is set only around the construction; the
    // caller builds several items in turn, and the handler asserts a valid
    // token when it runs.
    set_tls_tracker_token(item_tracker.token());
    let future = TrackedFuture::new(async move {
        let _item_tracker = item_tracker;
        execute_remote_coprocessor_batch_item(ctx, cache_addr, item, deadline).await
    })
    .in_resource_metering_tag(resource_tag);
    clear_tls_tracker_token();
    async move {
        let _work = work;
        future.await
    }
}

fn remote_batch_response_data_bytes(response: &kvproto::coprocessor::Response) -> u64 {
    response
        .get_batch_responses()
        .iter()
        .fold(response.get_data().len() as u64, |total, child| {
            total.saturating_add(child.get_data().len() as u64)
        })
}

async fn try_execute_remote_coprocessor_batch(
    ctx: Arc<Context>,
    parts: Parts,
    body: BoundedCoprocessorBatchBody,
    work: AcceptedWork,
) -> Result<hyper::Response<hyper::Body>, BatchHttpError> {
    // The coordinator owns merge/encoding after every item's slot is released.
    // Items also retain ownership until cancellation has actually dropped them.
    let work = Arc::new(work);
    let body = Arc::new(body);
    let decoded = decode_remote_analyze_batch(&body.bytes)
        .map_err(|error| BatchHttpError::new(StatusCode::BAD_REQUEST, format!("{error:?}")))?;
    let execute_serially = decoded.execute_serially;
    let top = decode_remote_coprocessor_batch_item(decoded.top, Arc::clone(&body))?;
    let request_type = remote_cop_request_type(&top.request);
    let mut request_outcome = BatchRequestOutcomeGuard::new(request_type);
    let prepared = preflight_remote_coprocessor_batch(
        &ctx.config.black_list,
        top,
        decoded.children,
        Arc::clone(&body),
    )?;

    let request_deadline = crate::server::coprocessor_deadline(
        &parts.headers,
        prepared
            .top
            .request
            .get_context()
            .get_max_execution_duration_ms(),
        Instant::now_coarse(),
    )
    .map_err(|message| BatchHttpError::new(StatusCode::BAD_REQUEST, message))?;
    let remaining = request_deadline
        .check()
        .map_err(|_| batch_timeout_error())?;
    let deadline = if execute_serially {
        let reserve = remaining - serial_batch_item_budget(remaining, prepared.children.len());
        Deadline::new(request_deadline.inner() - reserve)
    } else {
        request_deadline
    };
    let top_context = prepared.top.request.get_context().clone();
    let top_tag = get_cop_req_tag(&prepared.top.request);
    let query_digest = decode_query_digest(top_context.get_resource_group_tag());
    let started_at = Instant::now_coarse();
    let top_tracker = Arc::new(BatchTrackerGuard::new(&prepared.top.request, None));
    let cache_addr = get_dfs_remote_cache_addr(&parts).map(str::to_owned);

    let mut task_ids = Vec::with_capacity(prepared.children.len());
    let mut futures = Vec::with_capacity(prepared.children.len() + 1);
    futures.push(make_remote_coprocessor_batch_item_future(
        Arc::clone(&ctx),
        cache_addr.clone(),
        prepared.top,
        deadline,
        Arc::clone(&top_tracker),
        ctx.resource_tag_factory.new_tag(&top_context),
        work.clone(),
    ));
    for (task_id, item) in prepared.children {
        let item_tracker = Arc::new(BatchTrackerGuard::new(&item.request, Some(task_id)));
        let resource_tag = ctx.resource_tag_factory.new_tag(item.request.get_context());
        task_ids.push(task_id);
        futures.push(make_remote_coprocessor_batch_item_future(
            Arc::clone(&ctx),
            cache_addr.clone(),
            item,
            deadline,
            item_tracker,
            resource_tag,
            work.clone(),
        ));
    }
    // Items own their `Arc`s; dropping the coordinator's here lets the body
    // and its limiter charge go with the last finished item instead of
    // lingering through finalization.
    drop(body);

    let item_count = futures.len();
    let outputs: Vec<RemoteBatchItemOutput> = if execute_serially {
        let mut outputs = execute_batch_items_serially(&ctx.thread_pool, futures, deadline).await?;
        // The deadline stopped the rest or kept them from starting. They may
        // have been in any stage, so the reason names none. Each gets its own
        // deadline error, which the client retries, instead of a rejected
        // batch that would discard the finished items.
        let unfinished = item_count - outputs.len();
        REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC
            .batch_timeout
            .inc_by(unfinished as u64);
        outputs.resize_with(item_count, || {
            Err(tikv::coprocessor::Error::DeadlineExceeded)
        });
        outputs
    } else {
        execute_batch_items_concurrently(&ctx.thread_pool, futures, deadline).await?
    };
    let mut outputs = outputs.into_iter();
    let top = outputs.next().expect("a prepared batch has a top item");
    let children = task_ids.into_iter().zip(outputs).collect();

    // Tracked and tagged like an item, so the merge and the encoding are
    // attributed to the top request.
    //
    // No limiter permit is taken here. Each item that produced a result already
    // ran under one, and a finalizer can only start once its items are done or
    // stopped, so item admission bounds how many finalizers run at once. Waiting
    // for a permit at this point would only hold every item's unserialized
    // result in memory after the expensive work is finished.
    //
    // No deadline applies either: the deadline stops scans, and discarding their
    // finished results here would make the client repeat them.
    let memory_limiter = ctx.memory_limiter.clone();
    set_tls_tracker_token(top_tracker.token());
    let finalize = TrackedFuture::new(async move {
        let _top_tracker = top_tracker;
        fail::fail_point!("worker_cop_batch_before_finalize");
        let merged = finalize_remote_cop_batch(top, children).await;
        // Keep the protobuf error response even when no item survived the merge.
        let succeeded = merged.is_ok();
        let response = merged.unwrap_or_else(|e| tikv::coprocessor::make_error_response(e).into());
        let response_bytes = remote_batch_response_data_bytes(&response);
        let response = make_coprocessor_response(&response, &memory_limiter).map_err(|error| {
            BatchHttpError::new(StatusCode::INTERNAL_SERVER_ERROR, format!("{error:?}"))
                .with_reason(RemoteCopFailureType::response_encode_error)
        })?;
        Ok::<_, BatchHttpError>((response_bytes, response, succeeded))
    })
    .in_resource_metering_tag(ctx.resource_tag_factory.new_tag(&top_context));
    clear_tls_tracker_token();
    let (response_bytes, response, succeeded) = finalize.await?;
    // One request duration per batch, covering the items, merge, and encode,
    // so the histogram keeps counting HTTP requests.
    let handle_duration = started_at.saturating_elapsed();
    REMOTE_COPR_REQ_HANDLE_HISTOGRAM.observe(handle_duration.as_secs_f64());
    info!(
        "finished remote coprocessor batch";
        "tag" => top_tag,
        "query_digest" => query_digest,
        "handle_duration" => ?handle_duration,
    );
    REMOTE_ANALYZE_REQ_COUNTER.inc();
    REMOTE_ANALYZE_RESP_SIZE.inc_by(response_bytes);
    request_outcome.succeeded = succeeded;
    if !succeeded {
        REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC.process_error.inc();
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use kvproto::coprocessor::Request;
    use tikv::coprocessor::{REQ_TYPE_ANALYZE, REQ_TYPE_DAG};
    use tikv_util::memory::MemoryLimiter;

    use super::*;

    fn encoded_item(request_type: i64, data: Vec<u8>) -> Bytes {
        let mut request = Request::default();
        request.set_tp(request_type);
        request.set_data(data);
        Bytes::from(
            tikv::coprocessor::remote_dispatcher::encode_remote_cop_request(
                &request.write_to_bytes().unwrap(),
                &[],
                &[],
            ),
        )
    }

    fn encoded_analyze_item(analyze: &tipb::AnalyzeReq) -> Bytes {
        encoded_item(REQ_TYPE_ANALYZE, analyze.write_to_bytes().unwrap())
    }

    #[test]
    fn test_batch_preflight_accepts_only_uniform_analyze_items() {
        let mut full_sampling = tipb::AnalyzeReq::default();
        full_sampling.set_tp(tipb::AnalyzeType::TypeFullSampling);
        let mut other_layout = full_sampling.clone();
        other_layout.mut_col_req().set_sample_rate(0.5);
        let limiter = MemoryLimiter::new(1 << 20, None);
        let black_list = crate::remote_cop::BlackListConfigWithReqTypes::default();
        let preflight = |top: Bytes, child: Bytes| {
            let top_len = top.len();
            let mut envelope = Vec::with_capacity(top_len + child.len());
            envelope.extend_from_slice(&top);
            envelope.extend_from_slice(&child);
            let body = Arc::new(BoundedCoprocessorBatchBody {
                bytes: Bytes::from(envelope),
                _guard: limiter.acquire(0).unwrap(),
            });
            let top =
                decode_remote_coprocessor_batch_item(&body.bytes[..top_len], Arc::clone(&body))
                    .unwrap();
            preflight_remote_coprocessor_batch(
                &black_list,
                top,
                vec![(1, &body.bytes[top_len..])],
                Arc::clone(&body),
            )
            .map(|_| ())
            .map_err(|error| error.status)
        };

        assert_eq!(
            preflight(
                encoded_analyze_item(&full_sampling),
                encoded_analyze_item(&full_sampling),
            ),
            Ok(())
        );
        assert_eq!(
            preflight(
                encoded_analyze_item(&full_sampling),
                encoded_analyze_item(&other_layout),
            ),
            Err(StatusCode::BAD_REQUEST)
        );
        assert_eq!(
            preflight(
                encoded_analyze_item(&full_sampling),
                encoded_item(REQ_TYPE_DAG, full_sampling.write_to_bytes().unwrap()),
            ),
            Err(StatusCode::BAD_REQUEST)
        );
        assert_eq!(
            preflight(
                encoded_item(REQ_TYPE_DAG, Vec::new()),
                encoded_item(REQ_TYPE_DAG, Vec::new()),
            ),
            Err(StatusCode::UNPROCESSABLE_ENTITY)
        );
    }

    #[test]
    fn test_batch_strict_file_quota_error_remains_retryable() {
        let strict = map_strict_file_quota_error(
            "test",
            Err(tikv::coprocessor::Error::Other(
                "strict file memory quota wait timeout: synthetic".to_owned(),
            )),
        );
        let Err(strict) = strict else {
            panic!("strict file quota errors must fail the item");
        };
        let response = tikv::coprocessor::make_error_response(strict);
        assert!(response.get_region_error().has_server_is_busy());

        let ordinary = map_strict_file_quota_error(
            "test",
            Err(tikv::coprocessor::Error::Other("ordinary error".to_owned())),
        );
        assert!(matches!(ordinary, Err(tikv::coprocessor::Error::Other(_))));
    }

    #[test]
    fn test_batch_cancellation_aborts_running_items() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();
        let worker = runtime.handle().clone();
        let execution = runtime.spawn(async move {
            let futures = vec![async move {
                let _dropped_tx = dropped_tx;
                let _ = started_tx.send(());
                futures::future::pending::<Result<(), BatchHttpError>>().await
            }];
            execute_batch_items_concurrently(
                &worker,
                futures,
                Deadline::from_now(Duration::from_secs(5)),
            )
            .await
        });

        runtime.block_on(async move {
            started_rx.await.unwrap();
            // A dropped HTTP request aborts the coordinator that runs the
            // executor, like this abort.
            execution.abort();
            tokio::time::timeout(Duration::from_secs(1), dropped_rx)
                .await
                .expect("the running item was not aborted")
                .unwrap_err();
        });
    }

    #[test]
    fn test_remote_batch_response_size_includes_unmerged_children() {
        let mut response = kvproto::coprocessor::Response::default();
        response.set_data(vec![1, 2]);
        let mut child = kvproto::coprocessor::StoreBatchTaskResponse::default();
        child.set_data(vec![3, 4, 5]);
        response.set_batch_responses(vec![child].into());

        assert_eq!(remote_batch_response_data_bytes(&response), 5);
    }

    fn run_batch_execution_branch(execute_serially: bool) -> usize {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(3)
            .enable_time()
            .build()
            .unwrap();
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let futures = (1..=3u64)
            .map(|task_id| {
                let active = Arc::clone(&active);
                let max_active = Arc::clone(&max_active);
                async move {
                    let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                    max_active.fetch_max(current, Ordering::SeqCst);
                    // Later items finish first, so the output order shows
                    // that concurrent outputs are put back in item order.
                    tokio::time::sleep(Duration::from_millis(20 * (4 - task_id))).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    Ok::<_, BatchHttpError>(task_id)
                }
            })
            .collect();
        let deadline = Deadline::from_now(Duration::from_secs(1));
        let outputs = if execute_serially {
            runtime.block_on(execute_batch_items_serially(
                runtime.handle(),
                futures,
                deadline,
            ))
        } else {
            runtime.block_on(execute_batch_items_concurrently(
                runtime.handle(),
                futures,
                deadline,
            ))
        };
        assert_eq!(outputs.unwrap(), vec![1, 2, 3]);
        max_active.load(Ordering::SeqCst)
    }

    #[test]
    fn test_batch_execution_stops_after_serial_infrastructure_failure() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let started = Arc::new(AtomicUsize::new(0));
        let futures = (0..3)
            .map(|index| {
                let started = Arc::clone(&started);
                async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    if index == 0 {
                        Err(BatchHttpError::new(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "synthetic infrastructure failure",
                        ))
                    } else {
                        Ok(index)
                    }
                }
            })
            .collect();

        let error = runtime
            .block_on(execute_batch_items_serially(
                runtime.handle(),
                futures,
                Deadline::from_now(Duration::from_secs(1)),
            ))
            .unwrap_err();
        assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(started.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_batch_execution_aborts_concurrent_items_after_infrastructure_failure() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let pending_barrier = Arc::new(tokio::sync::Barrier::new(2));
        let failure_barrier = Arc::clone(&pending_barrier);
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();
        let futures: Vec<futures::future::BoxFuture<'static, Result<(), BatchHttpError>>> = vec![
            Box::pin(async move {
                failure_barrier.wait().await;
                Err(BatchHttpError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "synthetic infrastructure failure",
                ))
            }),
            Box::pin(async move {
                let _dropped_tx = dropped_tx;
                pending_barrier.wait().await;
                futures::future::pending().await
            }),
        ];

        let error = runtime.block_on(async {
            let error = tokio::time::timeout(
                Duration::from_secs(1),
                execute_batch_items_concurrently(
                    runtime.handle(),
                    futures,
                    Deadline::from_now(Duration::from_secs(5)),
                ),
            )
            .await
            .expect("infrastructure failure did not stop the batch")
            .unwrap_err();
            tokio::time::timeout(Duration::from_secs(1), dropped_rx)
                .await
                .expect("outstanding batch item was not aborted")
                .unwrap_err();
            error
        });
        assert_eq!(error.message, "synthetic infrastructure failure");
    }

    #[test]
    fn test_serial_batch_keeps_finished_items_at_deadline() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let started = Arc::new(AtomicUsize::new(0));
        let (first, second, third) = (
            Arc::clone(&started),
            Arc::clone(&started),
            Arc::clone(&started),
        );
        let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();
        let futures: Vec<futures::future::BoxFuture<'static, Result<u64, BatchHttpError>>> = vec![
            Box::pin(async move {
                first.fetch_add(1, Ordering::SeqCst);
                Ok(1)
            }),
            Box::pin(async move {
                let _dropped_tx = dropped_tx;
                second.fetch_add(1, Ordering::SeqCst);
                futures::future::pending().await
            }),
            Box::pin(async move {
                third.fetch_add(1, Ordering::SeqCst);
                Ok(3)
            }),
        ];

        let outputs = runtime.block_on(async {
            let outputs = execute_batch_items_serially(
                runtime.handle(),
                futures,
                Deadline::from_now(Duration::from_millis(500)),
            )
            .await
            .unwrap();
            tokio::time::timeout(Duration::from_secs(5), dropped_rx)
                .await
                .expect("the item that ran out of time was not aborted")
                .unwrap_err();
            outputs
        });
        // The item after the one that ran out of time never starts.
        assert_eq!(outputs, vec![1]);
        assert_eq!(started.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn test_serial_batch_starts_no_item_after_deadline() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_time()
            .build()
            .unwrap();
        let started = Arc::new(AtomicUsize::new(0));
        let futures = (0..2)
            .map(|index| {
                let started = Arc::clone(&started);
                async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, BatchHttpError>(index)
                }
            })
            .collect();

        let outputs = runtime
            .block_on(execute_batch_items_serially(
                runtime.handle(),
                futures,
                Deadline::from_now(Duration::ZERO),
            ))
            .unwrap();
        assert!(outputs.is_empty());
        assert_eq!(started.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn test_serial_batch_item_budget_reserves_one_item_share() {
        let budget = |ms, child_count| {
            serial_batch_item_budget(Duration::from_millis(ms), child_count).as_millis() as u64
        };
        // TiDB sends 60 s for each of the five items.
        assert_eq!(budget(300_000, 4), 240_000);
        // The reserve rounds down, so the items keep the remainder.
        assert_eq!(budget(10, 2), 7);
    }

    #[test]
    fn test_batch_execution_serializes_or_overlaps_on_worker_pool() {
        assert_eq!(run_batch_execution_branch(true), 1);
        assert!(run_batch_execution_branch(false) > 1);
    }
}
