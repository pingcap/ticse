// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::VecDeque,
    fmt::Write,
    ops::Deref,
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use bytes::{Buf, BufMut, Bytes};
use codec::number::NumberDecoder;
use http::{StatusCode, header};
use kvengine::{LOCK_CF, SnapAccess, dfs::DFS_REMOTE_CACHE_ADDR_HEADER};
use kvproto::{
    coprocessor::{KeyRange, Response},
    db9_coprocessor::{Db9DagRequest, Db9ScanKind},
    kvrpcpb::ExecDetailsV2,
};
use parking_lot::{Mutex, RwLock};
use protobuf::Message;
use rand::{seq::SliceRandom, thread_rng};
use security::SecurityManager;
use tidb_query_common::execute_stats::ExecSummary;
use tikv_alloc::MemoryTraceGuard;
use tikv_kv::Statistics;
use tikv_util::{
    backoff::ExponentialBackoff,
    deadline::Deadline,
    http::{CONTENT_TYPE_PROTOBUF, HeaderExt},
    retry::sleep_async,
};
use tipb::{DagRequest, ExecType, Executor, ExprType::ColumnRef};
use trust_dns_resolver::{TokioAsyncResolver, proto::rr::RecordType};
use txn_types::{TimeStamp, TsSet};
use url::Url;

use crate::{
    coprocessor::{
        Error, MEMTRACE_ROOT, REQ_TYPE_DAG, REQ_TYPE_DB9_DAG, ReqContext, RequestHandler, Result,
        metrics::*,
    },
    storage::txn::check_locks,
};

pub const REMOTE_REQUEST_TIMEOUT: Duration = Duration::from_secs(60 * 5);

pub const REMOTE_COP_FORMAT_V1: u32 = 1;

const RETRY_MAX_ATTEMPTS: usize = 10;
const RETRY_IMMEDIATE_ATTEMPTS: usize = 2;
const REMOTE_MIN_PAGING_SIZE: u64 = 4096;
const REMOTE_RETRY_BASE_DELAY: Duration = Duration::from_secs(1);
const REMOTE_RETRY_MAX_DELAY: Duration = Duration::from_secs(30);
const REMOTE_DAG_RETRY_BASE_DELAY: Duration = Duration::from_millis(10);
const REMOTE_DAG_RETRY_MAX_DELAY: Duration = Duration::from_secs(5);
const COP_WORKER_SRV_PORT_NAME: &str = "api";
const COP_WORKER_DISCOVERY_REFRESH_INTERVAL: Duration = Duration::from_secs(10);
const COP_WORKER_UNROUTABLE_TTL: Duration = Duration::from_secs(5);
const COP_WORKER_EWMA_ALPHA: f64 = 0.2;
const COP_WORKER_INITIAL_LATENCY_MS: f64 = 100.0;
const COP_WORKER_STATUS_PATH: &str = "/coprocessor/status";

#[derive(Debug, Eq, PartialEq)]
enum RetryDelay {
    Immediate,
    Backoff(Duration),
    Exhausted,
}

#[derive(Default, Debug)]
pub struct RemoteRequest {
    pub key: String,
    pub cop_req: Vec<u8>,
    pub req_body: Bytes,
}

#[derive(Clone, Debug, Default)]
pub struct RemoteResponseMeta {
    pub worker_state: Option<CopWorkerLifecycleState>,
    pub inflight: Option<u64>,
}

#[derive(Clone, Debug, Default)]
pub struct RemoteResponseBody {
    pub body: Vec<u8>,
    pub meta: RemoteResponseMeta,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CopWorkerLifecycleState {
    Ready,
    Draining,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CopWorkerRequestOutcome {
    Success,
    RetryableFailure,
    NonRetryableFailure,
}

fn parse_cop_worker_meta(headers: &http::HeaderMap) -> RemoteResponseMeta {
    RemoteResponseMeta {
        worker_state: headers
            .get("X-Copr-Worker-State")
            .and_then(|value| value.to_str().ok())
            .and_then(parse_cop_worker_state),
        inflight: headers
            .get("X-Copr-Worker-Inflight")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok()),
    }
}

pub async fn remote_request(
    remote_ctx: &RemoteContext,
    remote_addr: &str,
    tag: &str,
    req_body: Bytes,
    deadline: Deadline,
) -> Result<RemoteResponseBody> {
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
                let meta = parse_cop_worker_meta(response.headers());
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
                Ok(RemoteResponseBody {
                    body: body.to_vec(),
                    meta,
                })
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
    resp.merge_from_bytes(&resp_body.body)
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
    let mut backoff = ExponentialBackoff::new(
        REMOTE_RETRY_BASE_DELAY,
        REMOTE_RETRY_MAX_DELAY,
        RETRY_MAX_ATTEMPTS,
    );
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
    pub runtime: tokio::runtime::Handle,
    pub client: security::HttpClient,
    lazy_remote_patterns: dashmap::DashMap<String, RemotePatternStats>,
    status_addr: String,
}

#[derive(Clone, Copy, Debug)]
pub struct CopWorkerStatusProbeConfig {
    pub interval: Duration,
    pub stale_ttl: Duration,
    pub timeout: Duration,
    pub max_per_round: usize,
}

pub trait CopWorkerProvider: Send + Sync {
    fn get(&self, keyspace_id: u32, start_ts: u64) -> Option<String>;
    fn is_available(&self, keyspace_id: u32, start_ts: u64) -> bool {
        self.get(keyspace_id, start_ts).is_some()
    }
    fn on_result(
        &self,
        _worker_url: &str,
        _outcome: CopWorkerRequestOutcome,
        _latency: Duration,
        _meta: Option<&RemoteResponseMeta>,
    ) {
    }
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

    fn is_available(&self, _keyspace_id: u32, _start_ts: u64) -> bool {
        !self.worker_url.is_empty()
    }
}

#[derive(Clone)]
struct CopWorkerEndpoint {
    url: String,
    status_url: String,
    stats: Arc<Mutex<CopWorkerEndpointStats>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ProbeDecision {
    Probe,
    SkipFresh,
    SkipRecent,
    SkipInProgress,
}

#[derive(Debug)]
struct CopWorkerEndpointStats {
    inflight: u64,
    worker_inflight: u64,
    ewma_latency_ms: f64,
    failure_count: u32,
    worker_state: Option<CopWorkerLifecycleState>,
    unroutable_until: Option<Instant>,
    last_observed_at: Instant,
    last_probe_at: Option<Instant>,
    probing: bool,
}

impl Default for CopWorkerEndpointStats {
    fn default() -> Self {
        Self {
            inflight: 0,
            worker_inflight: 0,
            ewma_latency_ms: COP_WORKER_INITIAL_LATENCY_MS,
            failure_count: 0,
            worker_state: None,
            unroutable_until: None,
            last_observed_at: Instant::now(),
            last_probe_at: None,
            probing: false,
        }
    }
}

impl CopWorkerEndpoint {
    fn new(url: String, status_url: String, stale_ttl: Duration) -> Self {
        let mut stats = CopWorkerEndpointStats::default();
        stats.last_observed_at = Instant::now() - stale_ttl;
        Self {
            url,
            status_url,
            stats: Arc::new(Mutex::new(stats)),
        }
    }
}

fn apply_cop_worker_meta(stats: &mut CopWorkerEndpointStats, meta: &RemoteResponseMeta) {
    let now = Instant::now();
    stats.last_observed_at = now;
    if let Some(state) = meta.worker_state {
        stats.worker_state = Some(state);
        stats.unroutable_until = match state {
            CopWorkerLifecycleState::Ready => None,
            CopWorkerLifecycleState::Draining => Some(now + COP_WORKER_UNROUTABLE_TTL),
        };
    } else {
        stats.unroutable_until = None;
    }
    if let Some(inflight) = meta.inflight {
        stats.worker_inflight = inflight;
    }
}

fn should_log_probe_success(
    previous_state: Option<CopWorkerLifecycleState>,
    previous_inflight: u64,
    meta: &RemoteResponseMeta,
) -> bool {
    meta.worker_state != previous_state || meta.inflight != Some(previous_inflight)
}

fn stale_duration(stats: &CopWorkerEndpointStats, now: Instant) -> Duration {
    now.duration_since(stats.last_observed_at)
}

fn probe_decision(
    stats: &CopWorkerEndpointStats,
    now: Instant,
    probe_config: CopWorkerStatusProbeConfig,
) -> ProbeDecision {
    if stats.probing {
        return ProbeDecision::SkipInProgress;
    }
    if now.duration_since(stats.last_observed_at) < probe_config.stale_ttl {
        return ProbeDecision::SkipFresh;
    }
    if let Some(last_probe_at) = stats.last_probe_at {
        if now.duration_since(last_probe_at) < probe_config.interval {
            return ProbeDecision::SkipRecent;
        }
    }
    ProbeDecision::Probe
}

async fn probe_cop_worker_status(
    client: &security::HttpClient,
    status_url: &str,
    timeout: Duration,
) -> std::result::Result<RemoteResponseMeta, String> {
    let req = hyper::Request::builder()
        .method(hyper::Method::GET)
        .uri(status_url)
        .body(hyper::Body::empty())
        .map_err(|err| err.to_string())?;
    let response = tokio::time::timeout(timeout, client.request(req))
        .await
        .map_err(|_| "timeout".to_string())?
        .map_err(|err| err.to_string())?;
    if !response.status().is_success() {
        return Err(format!("unexpected status {}", response.status()));
    }
    Ok(parse_cop_worker_meta(response.headers()))
}

fn collect_probe_candidates(
    endpoints: &[Arc<CopWorkerEndpoint>],
    now: Instant,
    probe_config: CopWorkerStatusProbeConfig,
) -> Vec<(Arc<CopWorkerEndpoint>, Duration, u32)> {
    let mut stale_endpoints = Vec::new();
    for endpoint in endpoints {
        let stats = endpoint.stats.lock();
        match probe_decision(&stats, now, probe_config) {
            ProbeDecision::Probe => {}
            ProbeDecision::SkipFresh => {
                COPR_REMOTE_WORKER_STATUS_PROBE_SKIPPED_TOTAL
                    .with_label_values(&["fresh"])
                    .inc();
                continue;
            }
            ProbeDecision::SkipRecent => {
                COPR_REMOTE_WORKER_STATUS_PROBE_SKIPPED_TOTAL
                    .with_label_values(&["recent"])
                    .inc();
                continue;
            }
            ProbeDecision::SkipInProgress => {
                COPR_REMOTE_WORKER_STATUS_PROBE_SKIPPED_TOTAL
                    .with_label_values(&["in_progress"])
                    .inc();
                continue;
            }
        }
        let stale_for = stale_duration(&stats, now);
        let failure_count = stats.failure_count;
        stale_endpoints.push((endpoint.clone(), stale_for, failure_count));
    }

    stale_endpoints.sort_by(
        |(_, lhs_stale_for, lhs_failure_count), (_, rhs_stale_for, rhs_failure_count)| {
            rhs_stale_for
                .cmp(lhs_stale_for)
                .then_with(|| rhs_failure_count.cmp(lhs_failure_count))
        },
    );

    stale_endpoints
}

fn mark_probe_started(endpoint: &CopWorkerEndpoint, now: Instant) {
    let mut stats = endpoint.stats.lock();
    stats.probing = true;
    stats.last_probe_at = Some(now);
}

fn next_retry_delay(backoff: &mut ExponentialBackoff) -> RetryDelay {
    let attempts = backoff.current_attempts();
    match backoff.next_delay() {
        Ok(_) if attempts < RETRY_IMMEDIATE_ATTEMPTS => RetryDelay::Immediate,
        Ok(delay) => RetryDelay::Backoff(delay),
        Err(_) => RetryDelay::Exhausted,
    }
}

struct SrvCopWorkerProvider {
    fallback_url: String,
    fallback_local: bool,
    endpoints: Arc<RwLock<Vec<Arc<CopWorkerEndpoint>>>>,
}

impl SrvCopWorkerProvider {
    fn new(
        fallback_url: String,
        discovery_url: String,
        fallback_local: bool,
        probe_config: CopWorkerStatusProbeConfig,
        client: security::HttpClient,
        runtime: tokio::runtime::Handle,
    ) -> std::result::Result<Arc<dyn CopWorkerProvider>, String> {
        let resolver = TokioAsyncResolver::tokio_from_system_conf()
            .map_err(|err| format!("create DNS resolver failed: {err}"))?;
        if discovery_url.is_empty() {
            return Ok(Arc::new(StaticCopWorkerProvider {
                worker_url: fallback_url,
            }));
        }
        let Some((srv_name, url_builder)) = derive_srv_query_and_builder(&discovery_url) else {
            warn!(
                "remote copr-worker SRV discovery requires a headless service URL ending with '-peer', falling back to static remote-coprocessor-addr";
                "srv_discovery_url" => &discovery_url,
                "remote_coprocessor_addr" => &fallback_url
            );
            return Ok(Arc::new(StaticCopWorkerProvider {
                worker_url: fallback_url,
            }));
        };

        let endpoints = Arc::new(RwLock::new(Vec::<Arc<CopWorkerEndpoint>>::new()));
        let endpoints_for_task = endpoints.clone();
        runtime.spawn(async move {
            loop {
                match resolver.lookup(srv_name.as_str(), RecordType::SRV).await {
                    Ok(lookup) => {
                            let mut refreshed = Vec::new();
                            for record in lookup {
                                let Some(srv) = record.as_srv() else {
                                    continue;
                                };
                                let host = srv.target().to_utf8();
                                let url = url_builder.build(host.trim_end_matches('.'), srv.port());
                                let status_url =
                                    url_builder.build_status(host.trim_end_matches('.'), srv.port());
                                refreshed.push(Arc::new(CopWorkerEndpoint::new(
                                    url,
                                    status_url,
                                    probe_config.stale_ttl,
                                )));
                            }
                        if !refreshed.is_empty() {
                            COPR_REMOTE_WORKER_SRV_REFRESH_SUCCESS
                                .with_label_values(&[srv_name.as_str()])
                                .inc();
                            let mut guard = endpoints_for_task.write();
                            let refreshed_urls: std::collections::HashSet<_> =
                                refreshed.iter().map(|endpoint| endpoint.url.clone()).collect();
                            let removed_urls: Vec<_> = guard
                                .iter()
                                .filter(|endpoint| !refreshed_urls.contains(&endpoint.url))
                                .map(|endpoint| endpoint.url.clone())
                                .collect();
                            let mut existing =
                                std::collections::HashMap::<String, Arc<CopWorkerEndpoint>>::new();
                            for endpoint in guard.iter() {
                                existing.insert(endpoint.url.clone(), endpoint.clone());
                            }
                            let added_urls: Vec<_> = refreshed
                                .iter()
                                .filter(|endpoint| !existing.contains_key(&endpoint.url))
                                .map(|endpoint| endpoint.url.clone())
                                .collect();
                            if !added_urls.is_empty() {
                                info!(
                                    "discovered new copr-worker endpoints";
                                    "query" => &srv_name,
                                    "count" => added_urls.len(),
                                    "endpoints" => ?added_urls
                                );
                            }
                            if !removed_urls.is_empty() {
                                info!(
                                    "removed copr-worker endpoints";
                                    "query" => &srv_name,
                                    "count" => removed_urls.len(),
                                    "endpoints" => ?removed_urls
                                );
                            }
                            let next_endpoints: Vec<_> = refreshed
                                .into_iter()
                                .map(|endpoint| {
                                    existing
                                        .remove(&endpoint.url)
                                        .unwrap_or(endpoint)
                                })
                                .collect();
                            info!(
                                "refreshed copr-worker endpoints";
                                "query" => &srv_name,
                                "available_endpoints" => next_endpoints.len()
                            );
                            COPR_REMOTE_WORKER_AVAILABLE_ENDPOINTS
                                .with_label_values(&[srv_name.as_str()])
                                .set(next_endpoints.len() as i64);
                            *guard = next_endpoints;
                        }
                    }
                    Err(err) => {
                        COPR_REMOTE_WORKER_SRV_REFRESH_FAILURE
                            .with_label_values(&[srv_name.as_str()])
                            .inc();
                        warn!("refresh copr-worker SRV record failed"; "query" => &srv_name, "err" => %err);
                    }
                }
                tokio::time::sleep(COP_WORKER_DISCOVERY_REFRESH_INTERVAL).await;
            }
        });

        let endpoints_for_probe = endpoints.clone();
        runtime.spawn(async move {
            loop {
                tokio::time::sleep(probe_config.interval).await;

                let now = Instant::now();
                let stale_endpoints = {
                    let endpoints = endpoints_for_probe.read();
                    collect_probe_candidates(&endpoints, now, probe_config)
                };

                for (endpoint, stale_for, failure_count) in
                    stale_endpoints.into_iter().take(probe_config.max_per_round)
                {
                    mark_probe_started(&endpoint, now);
                    match probe_cop_worker_status(
                        &client,
                        &endpoint.status_url,
                        probe_config.timeout,
                    )
                    .await
                    {
                        Ok(meta) => {
                            COPR_REMOTE_WORKER_STATUS_PROBE_TOTAL
                                .with_label_values(&["success"])
                                .inc();
                            let mut stats = endpoint.stats.lock();
                            let previous_state = stats.worker_state;
                            let previous_inflight = stats.worker_inflight;
                            stats.probing = false;
                            apply_cop_worker_meta(&mut stats, &meta);
                            stats.failure_count = stats.failure_count.saturating_sub(1);
                            if should_log_probe_success(previous_state, previous_inflight, &meta) {
                                info!(
                                    "probed copr-worker status";
                                    "endpoint" => &endpoint.url,
                                    "stale_for" => ?stale_for,
                                    "failure_count" => failure_count,
                                    "state" => ?meta.worker_state,
                                    "inflight" => ?meta.inflight,
                                    "previous_state" => ?previous_state,
                                    "previous_inflight" => previous_inflight
                                );
                            }
                        }
                        Err(err) => {
                            COPR_REMOTE_WORKER_STATUS_PROBE_TOTAL
                                .with_label_values(&["failure"])
                                .inc();
                            let mut stats = endpoint.stats.lock();
                            stats.probing = false;
                            stats.failure_count = stats.failure_count.saturating_add(1);
                            stats.unroutable_until =
                                Some(Instant::now() + COP_WORKER_UNROUTABLE_TTL);
                            warn!(
                                "probe copr-worker status failed";
                                "endpoint" => &endpoint.url,
                                "stale_for" => ?stale_for,
                                "failure_count" => failure_count,
                                "err" => %err
                            );
                        }
                    }
                }
            }
        });

        Ok(Arc::new(Self {
            fallback_url,
            fallback_local,
            endpoints,
        }))
    }

    fn score(endpoint: &CopWorkerEndpoint) -> Option<f64> {
        let stats = endpoint.stats.lock();
        if matches!(stats.worker_state, Some(CopWorkerLifecycleState::Draining)) {
            return None;
        }
        if let Some(until) = stats.unroutable_until {
            if until > Instant::now() {
                return None;
            }
        }
        let effective_inflight = stats.inflight.max(stats.worker_inflight) as f64;
        let failure_penalty = 1.0 + f64::from(stats.failure_count);
        Some(stats.ewma_latency_ms * (1.0 + effective_inflight) * failure_penalty)
    }
}

impl CopWorkerProvider for SrvCopWorkerProvider {
    fn get(&self, _keyspace_id: u32, _start_ts: u64) -> Option<String> {
        let endpoints = self.endpoints.read();
        let mut candidates: Vec<_> = endpoints
            .iter()
            .filter_map(|endpoint| Self::score(endpoint).map(|score| (endpoint.clone(), score)))
            .collect();
        if candidates.is_empty() {
            COPR_REMOTE_WORKER_NO_CANDIDATE.inc();
            if self.fallback_local {
                return None;
            }
            if self.fallback_url.is_empty() {
                return None;
            }
            return Some(self.fallback_url.clone());
        }
        COPR_REMOTE_WORKER_CANDIDATES.observe(candidates.len() as f64);

        let mut rng = thread_rng();
        candidates.shuffle(&mut rng);
        let selected = if candidates.len() == 1 {
            candidates.remove(0).0
        } else {
            let first = candidates.remove(0);
            let second = candidates.remove(0);
            if first.1 <= second.1 {
                first.0
            } else {
                second.0
            }
        };
        {
            let mut selected_stats = selected.stats.lock();
            debug!(
                "selected copr-worker endpoint";
                "endpoint" => &selected.url,
                "candidates" => candidates.len() + 1,
                "inflight" => selected_stats.inflight,
                "worker_inflight" => selected_stats.worker_inflight,
                "ewma_latency_ms" => selected_stats.ewma_latency_ms,
                "failure_count" => selected_stats.failure_count,
                "worker_state" => ?selected_stats.worker_state
            );
            selected_stats.inflight += 1;
        }
        COPR_REMOTE_WORKER_SELECTED_TOTAL
            .with_label_values(&[selected.url.as_str()])
            .inc();
        Some(selected.url.clone())
    }

    fn on_result(
        &self,
        worker_url: &str,
        outcome: CopWorkerRequestOutcome,
        latency: Duration,
        meta: Option<&RemoteResponseMeta>,
    ) {
        let endpoints = self.endpoints.read();
        let Some(endpoint) = endpoints.iter().find(|endpoint| endpoint.url == worker_url) else {
            return;
        };
        let mut stats = endpoint.stats.lock();
        stats.inflight = stats.inflight.saturating_sub(1);
        match outcome {
            CopWorkerRequestOutcome::Success => {
                stats.failure_count = 0;
                if let Some(meta) = meta {
                    apply_cop_worker_meta(&mut stats, meta);
                }
                let latency_ms = latency.as_secs_f64() * 1000.0;
                stats.ewma_latency_ms = COP_WORKER_EWMA_ALPHA * latency_ms
                    + (1.0 - COP_WORKER_EWMA_ALPHA) * stats.ewma_latency_ms;
            }
            CopWorkerRequestOutcome::RetryableFailure => {
                stats.failure_count = stats.failure_count.saturating_add(1);
                stats.unroutable_until = Some(Instant::now() + COP_WORKER_UNROUTABLE_TTL);
            }
            CopWorkerRequestOutcome::NonRetryableFailure => {
                stats.failure_count = stats.failure_count.saturating_sub(1);
            }
        }
    }

    fn is_available(&self, _keyspace_id: u32, _start_ts: u64) -> bool {
        if !self.endpoints.read().is_empty() {
            return true;
        }
        !self.fallback_url.is_empty()
    }
}

struct CopWorkerUrlBuilder {
    scheme: String,
    path_and_query: String,
}

impl CopWorkerUrlBuilder {
    fn build(&self, host: &str, port: u16) -> String {
        format!("{}://{}:{}{}", self.scheme, host, port, self.path_and_query)
    }

    fn build_status(&self, host: &str, port: u16) -> String {
        format!(
            "{}://{}:{}{}",
            self.scheme, host, port, COP_WORKER_STATUS_PATH
        )
    }
}

fn derive_srv_query_and_builder(worker_url: &str) -> Option<(String, CopWorkerUrlBuilder)> {
    let parsed = Url::parse(worker_url).ok()?;
    let host = parsed.host_str()?;
    let (service_name, suffix) = host.split_once('.')?;
    if !service_name.ends_with("-peer") {
        return None;
    }
    let path_and_query = match parsed.query() {
        Some(query) => format!("{}?{}", parsed.path(), query),
        None => parsed.path().to_string(),
    };
    Some((
        format!(
            "_{}._tcp.{}.{}",
            COP_WORKER_SRV_PORT_NAME, service_name, suffix
        ),
        CopWorkerUrlBuilder {
            scheme: parsed.scheme().to_string(),
            path_and_query,
        },
    ))
}

fn derive_headless_service_url(worker_url: &str) -> Option<String> {
    let parsed = Url::parse(worker_url).ok()?;
    let host = parsed.host_str()?;
    let (service_name, suffix) = host.split_once('.')?;
    if service_name.ends_with("-peer") {
        return Some(worker_url.to_string());
    }
    let path_and_query = match parsed.query() {
        Some(query) => format!("{}?{}", parsed.path(), query),
        None => parsed.path().to_string(),
    };
    Some(format!(
        "{}://{}-peer.{}:{}{}",
        parsed.scheme(),
        service_name,
        suffix,
        parsed.port_or_known_default()?,
        path_and_query
    ))
}

fn parse_cop_worker_state(value: &str) -> Option<CopWorkerLifecycleState> {
    match value {
        "READY" => Some(CopWorkerLifecycleState::Ready),
        "DRAINING" => Some(CopWorkerLifecycleState::Draining),
        _ => None,
    }
}

impl RemoteContext {
    pub fn new(
        remote_worker_url: String,
        cop_worker_url: String,
        cop_worker_load_balancing: bool,
        cop_worker_fallback_local: bool,
        cop_min_blocks_size: usize,
        cop_num_ranges: usize,
        cop_status_probe_interval: Duration,
        cop_status_stale_ttl: Duration,
        cop_status_probe_timeout: Duration,
        cop_status_probe_max_per_round: usize,
        cop_min_process_duration: Duration,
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
        let cop_worker_discovery_url = if derive_srv_query_and_builder(&cop_worker_url).is_some() {
            cop_worker_url.clone()
        } else if cop_worker_load_balancing {
            derive_headless_service_url(&cop_worker_url).unwrap_or_else(|| {
                warn!(
                    "failed to derive headless service URL for remote copr-worker load balancing, falling back to static remote-coprocessor-addr";
                    "remote_coprocessor_addr" => &cop_worker_url
                );
                String::new()
            })
        } else {
            String::new()
        };
        let probe_config = CopWorkerStatusProbeConfig {
            interval: cop_status_probe_interval,
            stale_ttl: cop_status_stale_ttl,
            timeout: cop_status_probe_timeout,
            max_per_round: cop_status_probe_max_per_round,
        };
        let cop_worker_provider = SrvCopWorkerProvider::new(
            cop_worker_url.clone(),
            cop_worker_discovery_url,
            cop_worker_fallback_local,
            probe_config,
            client.clone(),
            runtime.clone(),
        )
        .unwrap_or_else(|err| {
                warn!("failed to create SRV copr-worker provider, fallback to static URL"; "err" => %err);
                Arc::new(StaticCopWorkerProvider {
                    worker_url: cop_worker_url,
                })
            });
        let lazy_remote_patterns = dashmap::DashMap::new();
        Some(Self {
            core: Arc::new(RemoteContextCore {
                remote_worker_url,
                cop_min_blocks_size,
                cop_num_ranges,
                cop_min_process_duration,
                cop_worker_provider,
                runtime,
                client,
                lazy_remote_patterns,
                status_addr,
            }),
        })
    }

    pub fn report_lazy_remote_pattern(
        &self,
        pattern: String,
        total_size: usize,
        processed_duration: Duration,
    ) {
        let mut stats = self.lazy_remote_patterns.entry(pattern).or_default();
        stats.push(total_size, processed_duration);
    }

    pub fn should_offload(&self, pattern: &str) -> bool {
        if let Some(stats) = self.lazy_remote_patterns.get(pattern) {
            stats.should_offload(self.cop_min_blocks_size, self.cop_min_process_duration)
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
) -> Option<Box<dyn RequestHandler>> {
    let remote_ctx = remote_ctx?;
    let start_ts = req_ctx.txn_start_ts.into_inner();
    let snap = snap.cloned()?;
    if !remote_ctx
        .cop_worker_provider
        .is_available(snap.get_keyspace_id(), start_ts)
    {
        return None;
    }
    let keyspace_id = snap.get_keyspace_id();
    if let Some(paging_size) = paging_size {
        if is_index_full_scan(dag) && paging_size <= REMOTE_MIN_PAGING_SIZE {
            // Do not offload index full scan with small paging size because the upper layer
            // operator may quickly finish the query.
            return None;
        }
    }
    let lazy_remote_pattern = if let Some(lazy_remote_pattern) = &req_ctx.lazy_remote_pattern {
        // Dag that extracts lazy remote pattern should be offloaded to remote
        // coprocessor based on actual execution cost.
        if !remote_ctx.should_offload(lazy_remote_pattern) {
            return None;
        }
        lazy_remote_pattern
    } else {
        let last_executor = dag.get_executors().last().unwrap();
        if last_executor.has_limit() {
            // Do not offload coprocessor with limit because the actual cost may be much
            // smaller.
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
    if blocks_size < min_blocks_size {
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
    let cop_req = build_remote_dag_request(dag, req_ctx);
    Some(
        RemoteDagDispatcher::new(
            cop_req,
            snap,
            ranges,
            req_ctx.bypass_locks.clone(),
            remote_ctx,
            tag,
            req_ctx.deadline,
        )
        .into_boxed(),
    )
}

pub(crate) fn try_remote_db9_handler(
    snap: Option<&kvengine::SnapAccess>,
    db9: &Db9DagRequest,
    req_ctx: &ReqContext,
    remote_ctx: Option<RemoteContext>,
) -> Option<Box<dyn RequestHandler>> {
    let remote_ctx = remote_ctx?;
    let start_ts = req_ctx.txn_start_ts.into_inner();
    let snap = snap.cloned()?;
    let worker_addr = remote_ctx
        .cop_worker_provider
        .get(snap.get_keyspace_id(), start_ts)?;
    let keyspace_id = snap.get_keyspace_id();
    if db9.has_limit() {
        return None;
    }
    // Index scans require base-table row fetches. The remote snapshot only covers
    // the index key ranges, and the worker uses StubAccessor::none(), so any
    // cross-region row fetch silently returns a miss. Reject index scans here to
    // avoid unpredictable results in production.
    if matches!(
        db9.get_scan().get_kind(),
        Db9ScanKind::Db9ScanKindIndex
            | Db9ScanKind::Db9ScanKindIndexRange
            | Db9ScanKind::Db9ScanKindIndexBoundedRange
            | Db9ScanKind::Db9ScanKindInList
    ) {
        return None;
    }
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
    if blocks_size < min_blocks_size {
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
        "{} send remote db9 coprocessor blocks_size:{} ranges:{}",
        tag,
        blocks_size,
        ranges.len(),
    );
    let cop_req = build_remote_db9_request(db9, req_ctx);
    Some(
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
    )
}

fn build_remote_dag_request(
    dag: &DagRequest,
    req_ctx: &ReqContext,
) -> kvproto::coprocessor::Request {
    // Preserve the existing remote DAG paging behavior after removing the
    // shared request builder helper.
    let mut cop_req = kvproto::coprocessor::Request::default();
    cop_req.set_context(req_ctx.context.clone());
    cop_req.tp = REQ_TYPE_DAG;
    cop_req.start_ts = req_ctx.txn_start_ts.into_inner();
    cop_req.data = dag.write_to_bytes().unwrap();
    cop_req.ranges = req_ctx.ranges.clone().into();
    cop_req.paging_size = u32::MAX as u64;
    cop_req
}

fn build_remote_db9_request(
    db9: &Db9DagRequest,
    req_ctx: &ReqContext,
) -> kvproto::coprocessor::Request {
    // DB9 remote cop remains unary and must not participate in DAG paging.
    let mut cop_req = kvproto::coprocessor::Request::default();
    cop_req.set_context(req_ctx.context.clone());
    cop_req.tp = REQ_TYPE_DB9_DAG;
    cop_req.start_ts = req_ctx.txn_start_ts.into_inner();
    cop_req.data = db9.write_to_bytes().unwrap();
    cop_req.ranges = req_ctx.ranges.clone().into();
    cop_req
}

fn is_index_full_scan(dag: &DagRequest) -> bool {
    let executors = dag.get_executors();
    executors.len() == 1 && executors[0].get_tp() == ExecType::TypeIndexScan
}

pub struct RemoteDagDispatcher {
    req: kvproto::coprocessor::Request,
    snap: SnapAccess,
    ranges: Vec<(Bytes, Bytes)>,
    bypass_locks: TsSet,
    remote_ctx: RemoteContext,
    tag: String,
    exec_details: Option<ExecDetailsV2>,
    deadline: Deadline,
}

impl RemoteDagDispatcher {
    fn new(
        req: kvproto::coprocessor::Request,
        snap: SnapAccess,
        ranges: Vec<(Bytes, Bytes)>,
        bypass_locks: TsSet,
        remote_ctx: RemoteContext,
        tag: String,
        deadline: Deadline,
    ) -> Self {
        Self {
            req,
            snap,
            ranges,
            bypass_locks,
            remote_ctx,
            tag,
            exec_details: None,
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

        let mut backoff = ExponentialBackoff::new(
            REMOTE_DAG_RETRY_BASE_DELAY,
            REMOTE_DAG_RETRY_MAX_DELAY,
            usize::MAX,
        );
        loop {
            let Some(worker_addr) = self
                .remote_ctx
                .cop_worker_provider
                .get(self.snap.get_keyspace_id(), self.req.start_ts)
            else {
                return Err(Error::RemoteAllWorkersUnavailable(
                    "no remote copr-worker available".to_string(),
                ));
            };
            let request_start = Instant::now();
            match remote_request(
                &self.remote_ctx,
                &worker_addr,
                &self.tag,
                req_body.clone(),
                deadline,
            )
            .await
            {
                Ok(resp) => {
                    self.remote_ctx.cop_worker_provider.on_result(
                        &worker_addr,
                        CopWorkerRequestOutcome::Success,
                        request_start.elapsed(),
                        Some(&resp.meta),
                    );
                    return Ok(resp.body);
                }
                Err(err @ Error::RemoteNetwork(_) | err @ Error::RemoteServiceUnavailable(_)) => {
                    self.remote_ctx.cop_worker_provider.on_result(
                        &worker_addr,
                        CopWorkerRequestOutcome::RetryableFailure,
                        request_start.elapsed(),
                        None,
                    );
                    let dur_left: Duration =
                        deadline.check().map_err(|_| Error::DeadlineExceeded)?;

                    warn!(
                        "{} dispatch remote coprocessor error {:?}, attempts {}, {:?} until deadline",
                        self.tag,
                        err,
                        backoff.current_attempts(),
                        dur_left,
                    );
                    match next_retry_delay(&mut backoff) {
                        RetryDelay::Immediate => {}
                        RetryDelay::Backoff(delay) => sleep_async(delay).await,
                        RetryDelay::Exhausted => {
                            // Should not reach here. But still handle the error for safety.
                            error!("{} dispatch remote coprocessor: retry limit exceeded", self.tag; "backoff" => ?backoff);
                            return Err(err);
                        }
                    }
                }
                Err(err) => {
                    self.remote_ctx.cop_worker_provider.on_result(
                        &worker_addr,
                        CopWorkerRequestOutcome::NonRetryableFailure,
                        request_start.elapsed(),
                        None,
                    );
                    return Err(err);
                }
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
                let scan_detail_v2 = resp.get_exec_details_v2().get_scan_detail_v2();
                COPR_REMOTE_PROCESSED_SIZE.inc_by(scan_detail_v2.get_processed_versions_size());
                COPR_REMOTE_TOTAL_SIZE.inc_by(scan_detail_v2.get_total_versions_size());
                self.exec_details = Some(resp.get_exec_details_v2().clone());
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

    fn collect_scan_statistics(&mut self, dest: &mut Statistics) {
        if let Some(exec_details_v2) = self.exec_details.as_ref() {
            if let Some(scan_detail_v2) = exec_details_v2.scan_detail_v2.as_ref() {
                dest.processed_size = scan_detail_v2.processed_versions_size as usize;
                dest.write.processed_keys = scan_detail_v2.processed_versions as usize;
                // TODO: we treat arbitrary versions as write, this is not totally accurate,
                // but it should be enough here.
                dest.write.next = scan_detail_v2.total_versions as usize;
                dest.total_size = scan_detail_v2.total_versions_size as usize;
            }
        }
    }

    fn collect_scan_summary(&mut self, dest: &mut ExecSummary) {
        if let Some(exec_details_v2) = self.exec_details.as_ref() {
            if let Some(time_details) = exec_details_v2.time_detail.as_ref() {
                dest.time_processed_ns = time_details.process_wall_time_ms as usize * 1000000;
            }
        }
    }

    fn collect_executor_inputs(&self, dest: &mut kvproto::kvrpcpb::ExecutorInputs) {
        collect_remote_executor_inputs(self.exec_details.as_ref(), dest);
    }

    fn collect_executor_iterations(&self) -> u64 {
        collect_remote_executor_iterations(self.exec_details.as_ref())
    }
}

fn collect_remote_executor_inputs(
    exec_details: Option<&ExecDetailsV2>,
    dest: &mut kvproto::kvrpcpb::ExecutorInputs,
) {
    if let Some(remote_ru_v2) = exec_details.map(ExecDetailsV2::get_ru_v2) {
        *dest = remote_ru_v2.get_executor_inputs().clone();
    }
}

fn collect_remote_executor_iterations(exec_details: Option<&ExecDetailsV2>) -> u64 {
    exec_details.map(ExecDetailsV2::get_ru_v2).map_or(
        0,
        kvproto::kvrpcpb::Ruv2::get_coprocessor_executor_iterations,
    )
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
            // on large range pattern.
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
        // on selection with limit pattern.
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
    // The total size of data processed by the pattern.
    size: usize,
    duration: Duration,
}

impl RemotePatternStats {
    fn push(&mut self, total_size: usize, process_duration: Duration) {
        self.process_stats.push_back(ProcessStat {
            size: total_size,
            duration: process_duration,
        });
        if self.process_stats.len() > 5 {
            self.process_stats.pop_front();
        }
    }

    fn should_offload(&self, threshold_size: usize, threshold_dur: Duration) -> bool {
        if self.process_stats.len() < 2 {
            return false;
        }
        let sum_size: usize = self.process_stats.iter().map(|x| x.size).sum();
        let avg_size = sum_size / self.process_stats.len();
        let sum_duration: Duration = self.process_stats.iter().map(|stat| stat.duration).sum();
        let avg_duration = sum_duration / self.process_stats.len() as u32;
        avg_size > threshold_size || avg_duration > threshold_dur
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
    fn test_remote_patten() {
        let mut dag = DagRequest::default();
        dag.mut_executors()
            .push(new_table_scan_executor(1, vec![1, 2, 3]));
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let remote_ctx = RemoteContext::new(
            "a".to_string(),
            "b".to_string(),
            false,
            false,
            100,
            2,
            Duration::from_secs(5),
            Duration::from_secs(30),
            Duration::from_secs(3),
            2,
            Duration::from_millis(10),
            Arc::new(security::SecurityManager::default()),
            runtime.handle().clone(),
            String::new(),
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
    fn test_collect_remote_ru_v2_metrics() {
        let mut exec_details = ExecDetailsV2::default();
        exec_details
            .mut_ru_v2()
            .set_coprocessor_executor_iterations(7);
        exec_details
            .mut_ru_v2()
            .mut_executor_inputs()
            .set_tikv_coprocessor_executor_work_total_batch_table_scan(11);

        let mut inputs = kvproto::kvrpcpb::ExecutorInputs::default();
        collect_remote_executor_inputs(Some(&exec_details), &mut inputs);

        assert_eq!(collect_remote_executor_iterations(Some(&exec_details)), 7);
        assert_eq!(
            inputs.get_tikv_coprocessor_executor_work_total_batch_table_scan(),
            11
        );
    }

    #[test]
    fn test_build_remote_dag_request_preserves_paging_contract() {
        let req_ctx = ReqContext::default_for_test();
        let dag = DagRequest::default();
        let req = build_remote_dag_request(&dag, &req_ctx);

        assert_eq!(req.get_tp(), REQ_TYPE_DAG);
        assert_eq!(req.get_start_ts(), req_ctx.txn_start_ts.into_inner());
        assert_eq!(req.get_data(), dag.write_to_bytes().unwrap().as_slice());
        assert_eq!(req.get_paging_size(), u32::MAX as u64);
    }

    #[test]
    fn test_build_remote_db9_request_keeps_paging_unset() {
        let req_ctx = ReqContext::default_for_test();
        let db9 = Db9DagRequest::default();
        let req = build_remote_db9_request(&db9, &req_ctx);

        assert_eq!(req.get_tp(), REQ_TYPE_DB9_DAG);
        assert_eq!(req.get_start_ts(), req_ctx.txn_start_ts.into_inner());
        assert_eq!(req.get_data(), db9.write_to_bytes().unwrap().as_slice());
        assert_eq!(req.get_paging_size(), 0);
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

    #[test]
    fn test_derive_srv_query_and_builder() {
        let worker_url = "https://db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy.svc.cluster.local:19000/coprocessor";
        let (srv_query, builder) = derive_srv_query_and_builder(worker_url).unwrap();
        assert_eq!(
            srv_query,
            "_api._tcp.db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy.svc.cluster.local"
        );
        assert_eq!(
            builder.build(
                "db-xxxxx-tikv-zzzzz.db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy.svc.cluster.local",
                19000,
            ),
            "https://db-xxxxx-tikv-zzzzz.db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy.svc.cluster.local:19000/coprocessor"
        );
        assert_eq!(
            builder.build_status(
                "db-xxxxx-tikv-zzzzz.db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy.svc.cluster.local",
                19000,
            ),
            "https://db-xxxxx-tikv-zzzzz.db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy.svc.cluster.local:19000/coprocessor/status"
        );
    }

    #[test]
    fn test_normal_service_does_not_enable_srv_discovery() {
        let worker_url = "https://db-xxxxx-coprocessor-tikv-worker.tidbyyyyy.svc.cluster.local:19000/coprocessor";
        assert!(derive_srv_query_and_builder(worker_url).is_none());
    }

    #[test]
    fn test_derive_headless_service_url_from_regular_service() {
        let worker_url = "https://db-xxxxx-coprocessor-tikv-worker.tidbyyyyy:19000/coprocessor";
        assert_eq!(
            derive_headless_service_url(worker_url).unwrap(),
            "https://db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy:19000/coprocessor"
        );
    }

    #[test]
    fn test_http_headless_service_enables_srv_discovery() {
        let worker_url = "http://db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy:19000/coprocessor";
        let (srv_query, builder) = derive_srv_query_and_builder(worker_url).unwrap();
        assert_eq!(
            srv_query,
            "_api._tcp.db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy"
        );
        assert_eq!(
            builder.build(
                "db-xxxxx-tikv-zzzzz.db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy.svc.cluster.local",
                19000,
            ),
            "http://db-xxxxx-tikv-zzzzz.db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy.svc.cluster.local:19000/coprocessor"
        );
    }

    #[test]
    fn test_derive_headless_service_url_keeps_headless_service() {
        let worker_url = "http://db-xxxxx-coprocessor-tikv-worker-peer.tidbyyyyy:19000/coprocessor";
        assert_eq!(derive_headless_service_url(worker_url).unwrap(), worker_url);
    }

    #[test]
    fn test_parse_cop_worker_state() {
        assert_eq!(
            parse_cop_worker_state("READY"),
            Some(CopWorkerLifecycleState::Ready)
        );
        assert_eq!(
            parse_cop_worker_state("DRAINING"),
            Some(CopWorkerLifecycleState::Draining)
        );
        assert_eq!(parse_cop_worker_state("UNKNOWN"), None);
    }

    #[test]
    fn test_probe_decision() {
        let now = Instant::now();
        let probe_config = CopWorkerStatusProbeConfig {
            interval: Duration::from_secs(5),
            stale_ttl: Duration::from_secs(30),
            timeout: Duration::from_secs(3),
            max_per_round: 2,
        };
        let mut stats = CopWorkerEndpointStats {
            last_observed_at: now - probe_config.stale_ttl - Duration::from_secs(1),
            ..Default::default()
        };
        assert_eq!(
            probe_decision(&stats, now, probe_config),
            ProbeDecision::Probe
        );

        stats.probing = true;
        assert_eq!(
            probe_decision(&stats, now, probe_config),
            ProbeDecision::SkipInProgress
        );
        stats.probing = false;

        stats.last_observed_at = now;
        assert_eq!(
            probe_decision(&stats, now, probe_config),
            ProbeDecision::SkipFresh
        );

        stats.last_observed_at = now - probe_config.stale_ttl - Duration::from_secs(1);
        stats.last_probe_at = Some(now);
        assert_eq!(
            probe_decision(&stats, now, probe_config),
            ProbeDecision::SkipRecent
        );
    }

    #[test]
    fn test_collect_probe_candidates_orders_by_stale_then_failure_count() {
        let now = Instant::now();
        let endpoint_a = Arc::new(CopWorkerEndpoint::new(
            "https://a:19000/coprocessor".to_string(),
            "https://a:19000/coprocessor/status".to_string(),
            Duration::from_secs(30),
        ));
        let endpoint_b = Arc::new(CopWorkerEndpoint::new(
            "https://b:19000/coprocessor".to_string(),
            "https://b:19000/coprocessor/status".to_string(),
            Duration::from_secs(30),
        ));
        let endpoint_c = Arc::new(CopWorkerEndpoint::new(
            "https://c:19000/coprocessor".to_string(),
            "https://c:19000/coprocessor/status".to_string(),
            Duration::from_secs(30),
        ));

        {
            let mut stats = endpoint_a.stats.lock();
            stats.last_observed_at = now - Duration::from_secs(35);
            stats.failure_count = 1;
        }
        {
            let mut stats = endpoint_b.stats.lock();
            stats.last_observed_at = now - Duration::from_secs(35);
            stats.failure_count = 3;
        }
        {
            let mut stats = endpoint_c.stats.lock();
            stats.last_observed_at = now - Duration::from_secs(40);
            stats.failure_count = 0;
        }

        let probe_config = CopWorkerStatusProbeConfig {
            interval: Duration::from_secs(5),
            stale_ttl: Duration::from_secs(30),
            timeout: Duration::from_secs(3),
            max_per_round: 2,
        };
        let candidates = collect_probe_candidates(
            &[endpoint_a.clone(), endpoint_b.clone(), endpoint_c.clone()],
            now,
            probe_config,
        );
        let urls: Vec<_> = candidates
            .iter()
            .map(|(endpoint, ..)| endpoint.url.as_str())
            .collect();
        assert_eq!(
            urls,
            vec![
                "https://c:19000/coprocessor",
                "https://b:19000/coprocessor",
                "https://a:19000/coprocessor",
            ]
        );

        assert!(!endpoint_a.stats.lock().probing);
        assert!(!endpoint_b.stats.lock().probing);
        assert!(!endpoint_c.stats.lock().probing);
    }

    #[test]
    fn test_mark_probe_started_updates_selected_endpoint_only() {
        let now = Instant::now();
        let endpoint = Arc::new(CopWorkerEndpoint::new(
            "https://a:19000/coprocessor".to_string(),
            "https://a:19000/coprocessor/status".to_string(),
            Duration::from_secs(30),
        ));

        {
            let stats = endpoint.stats.lock();
            assert!(!stats.probing);
            assert!(stats.last_probe_at.is_none());
        }

        mark_probe_started(&endpoint, now);

        let stats = endpoint.stats.lock();
        assert!(stats.probing);
        assert_eq!(stats.last_probe_at, Some(now));
    }

    #[test]
    fn test_next_retry_delay_uses_immediate_retries_before_backoff() {
        let mut backoff = ExponentialBackoff::new(
            REMOTE_DAG_RETRY_BASE_DELAY,
            REMOTE_DAG_RETRY_MAX_DELAY,
            RETRY_IMMEDIATE_ATTEMPTS + 1,
        );

        assert_eq!(next_retry_delay(&mut backoff), RetryDelay::Immediate);
        assert_eq!(next_retry_delay(&mut backoff), RetryDelay::Immediate);
        match next_retry_delay(&mut backoff) {
            RetryDelay::Backoff(delay) => {
                assert!(delay > Duration::ZERO);
                assert!(delay <= REMOTE_DAG_RETRY_MAX_DELAY);
            }
            other => panic!("expected backoff delay, got {:?}", other),
        }
        assert_eq!(next_retry_delay(&mut backoff), RetryDelay::Exhausted);
    }
}
