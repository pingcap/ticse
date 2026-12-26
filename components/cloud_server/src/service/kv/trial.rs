// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Local-only comparison of client RPCs on two HTTP/2 executors.
//! The normal grpcio listener remains responsible for cluster setup and other
//! TiKV work.

use std::{
    convert::Infallible,
    future::{Future, poll_fn},
    io,
    marker::PhantomData,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
    thread,
};

use api_version::{KvFormat, api_v2::DEFAULT_KEYSPACE_ID};
use bytes::{Buf, BufMut};
use futures::{Stream, future::BoxFuture};
use grpcio_health::proto::{HealthCheckRequest, HealthCheckResponse};
use hyper::{Body, Request, Response, rt::Executor, server::conn::Http, service::service_fn};
use kvproto::{
    coprocessor::{
        DelegateRequest, DelegateResponse, Request as CoprRequest, Response as CoprResponse,
    },
    kvrpcpb::{
        BatchGetRequest, BatchGetResponse, BatchRollbackRequest, BatchRollbackResponse,
        CheckLeaderRequest, CheckLeaderResponse, CheckSecondaryLocksRequest,
        CheckSecondaryLocksResponse, CheckTxnStatusRequest, CheckTxnStatusResponse,
        CleanupRequest, CleanupResponse, CommitRequest, CommitResponse, DeleteRangeRequest,
        DeleteRangeResponse, GetRequest, GetResponse, MvccGetByKeyRequest, MvccGetByKeyResponse,
        MvccGetByStartTsRequest, MvccGetByStartTsResponse, PessimisticLockRequest,
        PessimisticLockResponse, PessimisticRollbackRequest, PessimisticRollbackResponse,
        PrewriteRequest, PrewriteResponse, ResolveLockRequest, ResolveLockResponse,
        ScanLockRequest, ScanLockResponse, ScanRequest, ScanResponse, SplitRegionRequest,
        SplitRegionResponse, StoreSafeTsRequest, StoreSafeTsResponse, TxnHeartBeatRequest,
        TxnHeartBeatResponse, UnsafeDestroyRangeRequest, UnsafeDestroyRangeResponse,
    },
    tikvpb::{BatchCommandsRequest, BatchCommandsResponse},
};
use protobuf::Message;
use rfstore::store::CheckLeaderTask;
use tidb_goruntime::proc;
use tikv::{
    server::{
        config::TxnProtocolAdmissionConfig,
        metrics::{GRPC_MSG_FAIL_COUNTER, GRPC_MSG_HISTOGRAM_STATIC},
    },
    storage::{Storage, lock_manager::LockManager},
};
use tikv_util::{
    future::paired_future_callback,
    sys::thread::StdThreadBuildWrapper,
    time::Instant,
    worker::Scheduler,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpListener,
    runtime::{Builder, Handle},
    sync::{oneshot, watch},
};
use tonic::{
    Status,
    body::BoxBody,
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    server::{Grpc, UnaryService},
};

use super::{
    BatchReceiver, BatcherBuilder, CallerInfo, Endpoint, GRPC_MSG_MAX_BATCH_BYTES,
    GRPC_MSG_MAX_BATCH_SIZE, GRPC_MSG_NOTIFY_SIZE, GRPC_REQ_BATCH_COMMANDS_SIZE,
    GRPC_RESP_BATCH_COMMANDS_SIZE, HealthController, HealthFeedbackAttacher, MeasuredBatchResponse,
    RaftStoreRouter, ThreadLoadPool, WakePolicy, batch_commands_request,
    future_acquire_pessimistic_lock, future_batch_get, future_batch_rollback,
    future_check_secondary_locks, future_check_txn_status, future_cleanup, future_commit,
    future_copr, future_delete_range, future_get, future_mvcc_get_by_key,
    future_mvcc_get_by_start_ts, future_pessimistic_rollback, future_prewrite, future_resolve_lock,
    future_scan, future_scan_lock, future_split_region, future_txn_heart_beat,
    future_unsafe_destroy_range, handle_batch_commands_request, handle_measures_for_batch_commands,
    unbounded,
};
use crate::{RaftKv, read_runtime::ReadRuntime};

lazy_static::lazy_static! {
    static ref TRIAL_REQUESTS: prometheus::IntCounterVec = prometheus::register_int_counter_vec!(
        "cse_trial_commands_total", "Local trial RPCs by listener and type", &["listener", "kind"]
    ).unwrap();
}

pub(super) fn count(listener: &str, requests: &[batch_commands_request::Request]) {
    use batch_commands_request::request::Cmd;
    TRIAL_REQUESTS
        .with_label_values(&[listener, "frames"])
        .inc();
    for req in requests {
        let kind = match &req.cmd {
            Some(Cmd::Get(_)) => "get",
            Some(Cmd::BatchGet(_)) => "batch_get",
            Some(Cmd::Coprocessor(_)) => "cop",
            Some(Cmd::Prewrite(_)) => "prewrite",
            Some(Cmd::Commit(_)) => "commit",
            Some(Cmd::PessimisticLock(_)) => "lock",
            Some(Cmd::Scan(_)) => "scan",
            _ => "other",
        };
        TRIAL_REQUESTS.with_label_values(&[listener, kind]).inc();
    }
}

#[derive(Clone)]
struct Extras<T> {
    router: T,
    copr: Endpoint<RaftKv>,
    enable: bool,
    store: u64,
    health: HealthController,
    seq: Arc<std::sync::atomic::AtomicU64>,
    interval: Option<std::time::Duration>,
    load: Arc<ThreadLoadPool>,
    check_leader: Option<Scheduler<CheckLeaderTask>>,
}

struct Batch<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(Arc<Reads<T, L, F>>);

impl<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>
    tonic::server::StreamingService<BatchCommandsRequest> for Batch<T, L, F>
{
    type Response = BatchCommandsResponse;
    type ResponseStream = Pin<Box<dyn Stream<Item = Result<Self::Response, Status>> + Send>>;
    type Future = BoxFuture<'static, Result<tonic::Response<Self::ResponseStream>, Status>>;
    fn call(
        &mut self,
        req: tonic::Request<tonic::Streaming<BatchCommandsRequest>>,
    ) -> Self::Future {
        let mut input = req.into_inner();
        let (tx, rx) = unbounded(WakePolicy::TillReach(GRPC_MSG_NOTIFY_SIZE));
        let storage = self.0.storage.lock().unwrap().clone();
        let extra = self.0.extra.lock().unwrap().clone();
        let listener = self.0.listener;
        let peer = self.0.peer.clone();
        let admission = self.0.admission.clone();
        let builder = BatcherBuilder::new(extra.enable, storage.get_normal_pool_size());
        let mut health =
            HealthFeedbackAttacher::new(extra.store, extra.health, extra.seq, extra.interval);
        let load = extra.load;
        let copr = extra.copr;
        let mut responses = Box::pin(BatchReceiver::new(
            rx,
            GRPC_MSG_MAX_BATCH_SIZE,
            |resp| MeasuredBatchResponse::new(resp, GRPC_MSG_MAX_BATCH_BYTES),
            MeasuredBatchResponse::collect,
        ));
        let mut sender = Some(tx);
        // Poll both directions on this HTTP/2 stream. Drop the last producer on EOF,
        // then let in-flight storage futures finish before closing the response.
        let result = futures::stream::poll_fn(move |cx| {
            for i in 0..8 {
                let Some(tx) = sender.as_ref() else { break };
                match Pin::new(&mut input).poll_next(cx) {
                    Poll::Pending => break,
                    Poll::Ready(None) => {
                        sender.take();
                        break;
                    }
                    Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(e))),
                    Poll::Ready(Some(Ok(mut req))) => {
                        let ids = req.take_request_ids();
                        let requests: Vec<_> = req.take_requests().into();
                        if requests.len() != ids.len() {
                            return Poll::Ready(Some(Err(Status::invalid_argument(
                                "batch length mismatch",
                            ))));
                        }
                        count(listener, &requests);
                        GRPC_REQ_BATCH_COMMANDS_SIZE.observe(requests.len() as f64);
                        let mut batcher =
                            builder.build(storage.get_readpool_queue_per_worker(), ids.len());
                        for (id, request) in ids.into_iter().zip(requests) {
                            handle_batch_commands_request(
                                &mut batcher,
                                &storage,
                                &copr,
                                &peer,
                                &admission,
                                id,
                                request,
                                tx,
                            );
                            if let Some(batch) = batcher.as_mut() {
                                batch.maybe_commit(&storage, tx);
                            }
                        }
                        if let Some(batch) = batcher {
                            batch.commit(&storage, tx);
                        }
                        if i == 7 {
                            cx.waker().wake_by_ref();
                        }
                    }
                }
            }
            responses.as_mut().poll_next(cx).map(|item| {
                item.map(|mut item| {
                    handle_measures_for_batch_commands(&mut item);
                    let mut r = item.batch_resp;
                    GRPC_RESP_BATCH_COMMANDS_SIZE.observe(r.request_ids.len() as f64);
                    r.set_transport_layer_load(load.total_load() as u64);
                    health.attach_if_needed(&mut r);
                    Ok(r)
                })
            })
        });
        let body: Self::ResponseStream = Box::pin(result);
        Box::pin(async move { Ok(tonic::Response::new(body)) })
    }
}


struct CheckLeaderUnary<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
    Arc<Reads<T, L, F>>,
);

impl<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat> UnaryService<CheckLeaderRequest>
    for CheckLeaderUnary<T, L, F>
{
    type Response = CheckLeaderResponse;
    type Future = BoxFuture<'static, Result<tonic::Response<CheckLeaderResponse>, Status>>;

    fn call(&mut self, req: tonic::Request<CheckLeaderRequest>) -> Self::Future {
        let scheduler = self.0.extra.lock().unwrap().check_leader.clone();
        let Some(scheduler) = scheduler else {
            return Box::pin(async { Err(Status::unimplemented("check_leader")) });
        };
        let begin = Instant::now();
        let mut request = req.into_inner();
        let ts = request.get_ts();
        let leaders = request.take_regions().into();
        Box::pin(async move {
            let (cb, resp) = paired_future_callback();
            scheduler
                .schedule(CheckLeaderTask::CheckLeader { leaders, cb })
                .map_err(|e| Status::internal(format!("check_leader schedule: {e}")))?;
            let regions = resp
                .await
                .map_err(|e| Status::internal(format!("check_leader: {e:?}")))?;
            let mut response = CheckLeaderResponse::default();
            response.set_ts(ts);
            response.set_regions(regions);
            GRPC_MSG_HISTOGRAM_STATIC
                .check_leader
                .observe(begin.saturating_elapsed().as_secs_f64());
            Ok(tonic::Response::new(response))
        })
    }
}

struct CoprocessorUnary<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
    Arc<Reads<T, L, F>>,
);

impl<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat> UnaryService<CoprRequest>
    for CoprocessorUnary<T, L, F>
{
    type Response = CoprResponse;
    type Future = BoxFuture<'static, Result<tonic::Response<CoprResponse>, Status>>;

    fn call(&mut self, req: tonic::Request<CoprRequest>) -> Self::Future {
        let begin = Instant::now_coarse();
        let extra = self.0.extra.lock().unwrap().clone();
        let peer = self.0.peer.clone();
        let admission = self.0.admission.clone();
        let future = future_copr(&extra.copr, peer, req.into_inner(), &admission);
        Box::pin(async move {
            let mut resp = future
                .await
                .map_err(|e| Status::internal(format!("coprocessor: {e:?}")))?;
            GRPC_MSG_HISTOGRAM_STATIC
                .coprocessor
                .observe(begin.saturating_elapsed().as_secs_f64());
            Ok(tonic::Response::new(resp.consume()))
        })
    }
}

struct DelegateCoprocessorUnary<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
    Arc<Reads<T, L, F>>,
);

impl<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat> UnaryService<DelegateRequest>
    for DelegateCoprocessorUnary<T, L, F>
{
    type Response = DelegateResponse;
    type Future = BoxFuture<'static, Result<tonic::Response<DelegateResponse>, Status>>;

    fn call(&mut self, req: tonic::Request<DelegateRequest>) -> Self::Future {
        let begin = Instant::now_coarse();
        let copr = self.0.extra.lock().unwrap().copr.clone();
        Box::pin(async move {
            let resp = copr.handle_delegate_request(req.into_inner()).await;
            GRPC_MSG_HISTOGRAM_STATIC
                .delegate_coprocessor
                .observe(begin.saturating_elapsed().as_secs_f64());
            Ok(tonic::Response::new(resp))
        })
    }
}

// Use TiCSE's generated rust-protobuf messages, including transaction metadata.
struct Wire<I, O>(PhantomData<(I, O)>);

impl<I: Message, O: Message> Codec for Wire<I, O> {
    type Encode = O;
    type Decode = I;
    type Encoder = Self;
    type Decoder = Self;
    fn encoder(&mut self) -> Self {
        Self(PhantomData)
    }
    fn decoder(&mut self) -> Self {
        Self(PhantomData)
    }
}

impl<I: Message, O: Message> Decoder for Wire<I, O> {
    type Item = I;
    type Error = Status;
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<I>, Status> {
        let data = src.copy_to_bytes(src.remaining());
        protobuf::parse_from_bytes(&data)
            .map(Some)
            .map_err(|_| Status::invalid_argument("invalid protobuf"))
    }
}

impl<I: Message, O: Message> Encoder for Wire<I, O> {
    type Item = O;
    type Error = Status;
    fn encode(&mut self, msg: O, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        msg.write_to_writer(&mut dst.writer())
            .map_err(|_| Status::internal("encode"))
    }
}

struct Reads<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat> {
    storage: Mutex<Storage<RaftKv, L, F>>,
    admission: TxnProtocolAdmissionConfig,
    peer: String,
    extra: Mutex<Extras<T>>,
    listener: &'static str,
    window: u32,
}

struct Unary<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(Arc<Reads<T, L, F>>);

macro_rules! read_method {
    ($input:ident, $output:ident, $method:ident, $metric:ident, $detail:ident) => {
        impl<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat> UnaryService<$input>
            for Unary<T, L, F>
        {
            type Response = $output;
            type Future = BoxFuture<'static, Result<tonic::Response<$output>, Status>>;
            fn call(&mut self, req: tonic::Request<$input>) -> Self::Future {
                let begin = Instant::now_coarse();
                // Engine is Send, not necessarily Sync. Only construct the future
                // under the per-connection lock. Never hold it over storage I/O.
                let pending = $method(
                    &self.0.storage.lock().unwrap(),
                    req.into_inner(),
                    CallerInfo::Resolved(&self.0.peer),
                    &self.0.admission,
                );
                Box::pin(async move {
                    let resp = pending.await.map_err(|_| Status::internal("read failed"))?;
                    let elapsed = begin.saturating_elapsed();
                    set_total_time!(resp, elapsed, $detail);
                    GRPC_MSG_HISTOGRAM_STATIC
                        .$metric
                        .observe(elapsed.as_secs_f64());
                    Ok(tonic::Response::new(resp))
                })
            }
        }
    };
}

read_method!(GetRequest, GetResponse, future_get, kv_get, has_time_detail);
read_method!(
    MvccGetByKeyRequest,
    MvccGetByKeyResponse,
    future_mvcc_get_by_key,
    mvcc_get_by_key,
    no_time_detail
);

// Match this TiCSE version's get_store_safe_ts implementation.
impl<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat> UnaryService<StoreSafeTsRequest>
    for Unary<T, L, F>
{
    type Response = StoreSafeTsResponse;
    type Future = BoxFuture<'static, Result<tonic::Response<Self::Response>, Status>>;
    fn call(&mut self, _req: tonic::Request<StoreSafeTsRequest>) -> Self::Future {
        Box::pin(async { Ok(tonic::Response::new(StoreSafeTsResponse::default())) })
    }
}

// Answer as the grpcio listener's health service does. That service registers
// only the empty name, and its status comes from this same controller.
impl<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat> UnaryService<HealthCheckRequest>
    for Unary<T, L, F>
{
    type Response = HealthCheckResponse;
    type Future = BoxFuture<'static, Result<tonic::Response<Self::Response>, Status>>;
    fn call(&mut self, req: tonic::Request<HealthCheckRequest>) -> Self::Future {
        let reply = if req.get_ref().get_service().is_empty() {
            let mut resp = HealthCheckResponse::default();
            resp.set_status(self.0.extra.lock().unwrap().health.get_serving_status());
            Ok(tonic::Response::new(resp))
        } else {
            Err(Status::not_found("unknown service"))
        };
        Box::pin(async { reply })
    }
}

impl<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat> UnaryService<SplitRegionRequest>
    for Unary<T, L, F>
{
    type Response = SplitRegionResponse;
    type Future = BoxFuture<'static, Result<tonic::Response<Self::Response>, Status>>;
    fn call(&mut self, req: tonic::Request<SplitRegionRequest>) -> Self::Future {
        let begin = Instant::now_coarse();
        let split = future_split_region(
            &self.0.extra.lock().unwrap().router,
            self.0.peer.clone(),
            req.into_inner(),
        );
        Box::pin(async move {
            let resp = split.await.map_err(|_| {
                GRPC_MSG_FAIL_COUNTER.split_region.inc();
                Status::internal("split region failed")
            })?;
            GRPC_MSG_HISTOGRAM_STATIC
                .split_region
                .observe(begin.saturating_elapsed().as_secs_f64());
            Ok(tonic::Response::new(resp))
        })
    }
}

impl<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>
    UnaryService<UnsafeDestroyRangeRequest> for Unary<T, L, F>
{
    type Response = UnsafeDestroyRangeResponse;
    type Future = BoxFuture<'static, Result<tonic::Response<Self::Response>, Status>>;
    fn call(&mut self, req: tonic::Request<UnsafeDestroyRangeRequest>) -> Self::Future {
        let begin = Instant::now_coarse();
        let storage = self.0.storage.lock().unwrap().clone();
        let destroy = future_unsafe_destroy_range(
            &storage,
            &self.0.extra.lock().unwrap().router,
            req.into_inner(),
        );
        let Some(destroy) = destroy else {
            return Box::pin(async { Err(Status::invalid_argument("")) });
        };
        let (tx, rx) = oneshot::channel();
        // Run on the scheduler pool like the grpcio handler: this reads
        // snapshots, and must finish even if the client goes away.
        storage.get_scheduler().force_spawn(
            async move {
                let _ = tx.send(destroy.await);
            },
            DEFAULT_KEYSPACE_ID,
            0,
        );
        Box::pin(async move {
            let Ok(Ok(resp)) = rx.await else {
                GRPC_MSG_FAIL_COUNTER.unsafe_destroy_range.inc();
                return Err(Status::internal("unsafe destroy range failed"));
            };
            GRPC_MSG_HISTOGRAM_STATIC
                .unsafe_destroy_range
                .observe(begin.saturating_elapsed().as_secs_f64());
            Ok(tonic::Response::new(resp))
        })
    }
}

read_method!(
    BatchGetRequest,
    BatchGetResponse,
    future_batch_get,
    kv_batch_get,
    no_time_detail
);

read_method!(
    MvccGetByStartTsRequest,
    MvccGetByStartTsResponse,
    future_mvcc_get_by_start_ts,
    mvcc_get_by_start_ts,
    no_time_detail
);
read_method!(
    ScanRequest,
    ScanResponse,
    future_scan,
    kv_scan,
    no_time_detail
);
read_method!(
    PrewriteRequest,
    PrewriteResponse,
    future_prewrite,
    kv_prewrite,
    has_time_detail
);
read_method!(
    PessimisticLockRequest,
    PessimisticLockResponse,
    future_acquire_pessimistic_lock,
    kv_pessimistic_lock,
    has_time_detail
);
read_method!(
    PessimisticRollbackRequest,
    PessimisticRollbackResponse,
    future_pessimistic_rollback,
    kv_pessimistic_rollback,
    has_time_detail
);
read_method!(
    CommitRequest,
    CommitResponse,
    future_commit,
    kv_commit,
    has_time_detail
);
read_method!(
    CleanupRequest,
    CleanupResponse,
    future_cleanup,
    kv_cleanup,
    no_time_detail
);
read_method!(
    BatchRollbackRequest,
    BatchRollbackResponse,
    future_batch_rollback,
    kv_batch_rollback,
    has_time_detail
);
read_method!(
    TxnHeartBeatRequest,
    TxnHeartBeatResponse,
    future_txn_heart_beat,
    kv_txn_heart_beat,
    has_time_detail
);
read_method!(
    CheckTxnStatusRequest,
    CheckTxnStatusResponse,
    future_check_txn_status,
    kv_check_txn_status,
    has_time_detail
);
read_method!(
    CheckSecondaryLocksRequest,
    CheckSecondaryLocksResponse,
    future_check_secondary_locks,
    kv_check_secondary_locks,
    has_time_detail
);
read_method!(
    ScanLockRequest,
    ScanLockResponse,
    future_scan_lock,
    kv_scan_lock,
    has_time_detail
);
read_method!(
    ResolveLockRequest,
    ResolveLockResponse,
    future_resolve_lock,
    kv_resolve_lock,
    has_time_detail
);
read_method!(
    DeleteRangeRequest,
    DeleteRangeResponse,
    future_delete_range,
    kv_delete_range,
    no_time_detail
);

async fn dispatch<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
    req: Request<Body>,
    reads: Arc<Reads<T, L, F>>,
) -> Result<Response<BoxBody>, Infallible> {
    let reply = match req.uri().path() {
        "/tikvpb.Tikv/MvccGetByKey" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "mvcc"])
                .inc();
            Grpc::new(Wire::<MvccGetByKeyRequest, MvccGetByKeyResponse>(
                PhantomData,
            ))
            .unary(Unary(reads), req)
            .await
        }
        "/tikvpb.Tikv/GetStoreSafeTS" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "safe_ts"])
                .inc();
            Grpc::new(Wire::<StoreSafeTsRequest, StoreSafeTsResponse>(PhantomData))
                .unary(Unary(reads), req)
                .await
        }
        "/grpc.health.v1.Health/Check" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "health"])
                .inc();
            Grpc::new(Wire::<HealthCheckRequest, HealthCheckResponse>(PhantomData))
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/SplitRegion" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "split_region"])
                .inc();
            Grpc::new(Wire::<SplitRegionRequest, SplitRegionResponse>(PhantomData))
                .max_decoding_message_size(128 * 1024 * 1024)
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/UnsafeDestroyRange" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "destroy_range"])
                .inc();
            Grpc::new(Wire::<UnsafeDestroyRangeRequest, UnsafeDestroyRangeResponse>(PhantomData))
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/BatchCommands" => {
            Grpc::new(Wire::<BatchCommandsRequest, BatchCommandsResponse>(
                PhantomData,
            ))
            .max_decoding_message_size(128 * 1024 * 1024)
            .streaming(Batch(reads), req)
            .await
        }
        "/tikvpb.Tikv/KvGet" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary_get"])
                .inc();
            Grpc::new(Wire::<GetRequest, GetResponse>(PhantomData))
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvBatchGet" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary_batch"])
                .inc();
            Grpc::new(Wire::<BatchGetRequest, BatchGetResponse>(PhantomData))
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/MvccGetByStartTs" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<MvccGetByStartTsRequest, MvccGetByStartTsResponse>(
                PhantomData,
            ))
            .unary(Unary(reads), req)
            .await
        }
        "/tikvpb.Tikv/KvScan" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<ScanRequest, ScanResponse>(PhantomData))
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvPrewrite" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<PrewriteRequest, PrewriteResponse>(PhantomData))
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvPessimisticLock" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<PessimisticLockRequest, PessimisticLockResponse>(
                PhantomData,
            ))
            .unary(Unary(reads), req)
            .await
        }
        "/tikvpb.Tikv/KvPessimisticRollback" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<
                PessimisticRollbackRequest,
                PessimisticRollbackResponse,
            >(PhantomData))
            .unary(Unary(reads), req)
            .await
        }
        "/tikvpb.Tikv/KvCommit" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<CommitRequest, CommitResponse>(PhantomData))
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvCleanup" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<CleanupRequest, CleanupResponse>(PhantomData))
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvBatchRollback" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<BatchRollbackRequest, BatchRollbackResponse>(
                PhantomData,
            ))
            .unary(Unary(reads), req)
            .await
        }
        "/tikvpb.Tikv/KvTxnHeartBeat" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<TxnHeartBeatRequest, TxnHeartBeatResponse>(
                PhantomData,
            ))
            .unary(Unary(reads), req)
            .await
        }
        "/tikvpb.Tikv/KvCheckTxnStatus" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<CheckTxnStatusRequest, CheckTxnStatusResponse>(
                PhantomData,
            ))
            .unary(Unary(reads), req)
            .await
        }
        "/tikvpb.Tikv/KvCheckSecondaryLocks" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<
                CheckSecondaryLocksRequest,
                CheckSecondaryLocksResponse,
            >(PhantomData))
            .unary(Unary(reads), req)
            .await
        }
        "/tikvpb.Tikv/KvScanLock" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<ScanLockRequest, ScanLockResponse>(PhantomData))
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvResolveLock" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<ResolveLockRequest, ResolveLockResponse>(PhantomData))
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvDeleteRange" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<DeleteRangeRequest, DeleteRangeResponse>(PhantomData))
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/Coprocessor" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<CoprRequest, CoprResponse>(PhantomData))
                .unary(CoprocessorUnary(reads), req)
                .await
        }
        "/tikvpb.Tikv/DelegateCoprocessor" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<DelegateRequest, DelegateResponse>(PhantomData))
                .unary(DelegateCoprocessorUnary(reads), req)
                .await
        }
        "/tikvpb.Tikv/CheckLeader" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary"])
                .inc();
            Grpc::new(Wire::<CheckLeaderRequest, CheckLeaderResponse>(
                PhantomData,
            ))
            .unary(CheckLeaderUnary(reads), req)
            .await
        }
        _ => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unsupported"])
                .inc();
            eprintln!("unsupported trial RPC {}", req.uri().path());
            Status::unimplemented("trial").to_http()
        }
    };
    Ok(reply)
}

#[derive(Clone)]
struct Worker {
    go: bool,
    handle: Handle,
    stop: watch::Receiver<bool>,
}

impl<J: Future<Output = ()> + Send + 'static> Executor<J> for Worker {
    fn execute(&self, task: J) {
        let mut stop = self.stop.clone();
        let task = async move {
            if *stop.borrow() {
                return;
            }
            tokio::select! {
                _ = stop.changed() => {},
                () = task => {},
            }
        };
        if self.go {
            let handle = self.handle.clone();
            let mut task = Box::pin(task);
            proc::spawn_io(poll_fn(move |cx| {
                let _guard = handle.enter();
                task.as_mut().poll(cx)
            }));
        } else {
            self.handle.spawn(task);
        }
    }
}

async fn serve<
    T: RaftStoreRouter + 'static,
    L: LockManager,
    F: KvFormat,
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
>(
    stream: IO,
    pool: Worker,
    reads: Arc<Reads<T, L, F>>,
) {
    let mut server = Http::new().with_executor(pool);
    // grpcio also takes its receive window from this setting. Hyper's default is
    // 1 MiB for both.
    server
        .http2_only(true)
        .http2_initial_stream_window_size(reads.window)
        .http2_initial_connection_window_size(reads.window);
    let service = service_fn(move |req| dispatch(req, Arc::clone(&reads)));
    if let Err(e) = server.serve_connection(stream, service).await {
        eprintln!("trial connection closed: {e}");
    }
}

async fn listen<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
    listener: TcpListener,
    pool: Worker,
    storage: Storage<RaftKv, L, F>,
    extra: Extras<T>,
    admission: TxnProtocolAdmissionConfig,
    window: u32,
) {
    loop {
        let (socket, peer) = match listener.accept().await {
            Ok(pair) => pair,
            Err(err) => {
                eprintln!("trial accept failed: {err}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            }
        };
        if let Err(err) = socket.set_nodelay(true) {
            eprintln!("trial TCP_NODELAY failed: {err}");
            continue;
        }
        let reads = Arc::new(Reads {
            storage: Mutex::new(storage.clone()),
            admission: admission.clone(),
            peer: peer.to_string(),
            extra: Mutex::new(extra.clone()),
            listener: if pool.go { "goruntime" } else { "tokio" },
            window,
        });
        let worker = pool.clone();
        pool.execute(async move {
            let current = thread::current();
            let name = current.name().unwrap_or_default();
            assert_eq!(worker.go, name.starts_with("goroutine-worker-"));
            eprintln!("trial accepted {name}");
            if worker.go {
                match socket.into_std().and_then(proc::TcpStream::from_accepted) {
                    Ok(socket) => serve(socket, worker, reads).await,
                    Err(err) => eprintln!("trial socket registration failed: {err}"),
                }
            } else {
                serve(socket, worker, reads).await;
            }
        });
    }
}

/// Own the opt-in loopback listeners and drain their tasks before engine stop.
pub(crate) struct Trial {
    start: Option<oneshot::Sender<()>>,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<thread::JoinHandle<()>>,
}

fn parse_trial_host(raw: Option<&str>) -> io::Result<IpAddr> {
    let value = raw.unwrap_or("127.0.0.1");
    value.parse::<IpAddr>().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "CSE_READ_TRIAL_HOST must be a valid IP address",
        )
    })
}

fn trial_bind_host() -> io::Result<IpAddr> {
    let raw = std::env::var("CSE_READ_TRIAL_HOST").ok();
    parse_trial_host(raw.as_deref())
}

fn parse_worker_count(raw: Option<std::ffi::OsString>, name: &str) -> io::Result<usize> {
    let workers = raw.unwrap_or_else(|| "2".into());
    workers
        .to_str()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|v| *v > 0)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{name} must be positive"),
            )
        })
}

fn build_extras<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
    service: &super::Service<T, L, F>,
) -> Extras<T> {
    Extras {
        router: service.ch.clone(),
        copr: service.copr.clone(),
        enable: service.enable_req_batch,
        store: service.store_id,
        health: service.health_controller.clone(),
        seq: service.health_feedback_seq.clone(),
        interval: service.health_feedback_interval,
        load: service.grpc_thread_load.clone(),
        check_leader: service.check_leader_scheduler.clone(),
    }
}

impl Trial {
    pub(crate) fn prepare<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
        service: &super::Service<T, L, F>,
        window: u32,
    ) -> io::Result<Option<Self>> {
        let Some(raw) = std::env::var_os("CSE_READ_TRIAL_PORT") else {
            return Ok(None);
        };
        let port = raw
            .to_str()
            .and_then(|v| v.parse::<u16>().ok())
            .filter(|v| (1024..65535).contains(v))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "CSE_READ_TRIAL_PORT must be 1024..=65534",
                )
            })?;
        let workers = parse_worker_count(
            std::env::var_os("CSE_READ_TRIAL_THREADS"),
            "CSE_READ_TRIAL_THREADS",
        )?;
        let pool = std::env::var_os("CSE_READ_TRIAL_POOL").unwrap_or_else(|| "both".into());
        let (use_tokio, use_go) = match pool.to_str() {
            Some("both") => (true, true),
            Some("tokio") => (true, false),
            Some("goruntime") => (false, true),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "CSE_READ_TRIAL_POOL must be both, tokio or goruntime",
                ));
            }
        };
        // Reserve the ports before publishing the store as ready.
        let host = trial_bind_host()?;
        let bind = |port| -> io::Result<_> {
            let listener = std::net::TcpListener::bind((host, port))?;
            listener.set_nonblocking(true)?;
            Ok(listener)
        };
        let control = use_tokio.then(|| bind(port)).transpose()?;
        let trial = use_go.then(|| bind(port + 1)).transpose()?;
        let storage = service.storage.clone();
        let admission = service.txn_protocol_admission.clone();
        let extra = build_extras(service);
        let (start, ready) = oneshot::channel();
        let (stop, exit) = oneshot::channel();
        let thread = thread::Builder::new()
            .name("trial-control".into())
            .spawn_wrapper(move || {
                if ready.blocking_recv().is_err() {
                    return;
                }
                if use_go {
                    proc::set_gomaxprocs(workers);
                }
                // The goroutine pool alone needs Tokio only to accept sockets
                // and supply runtime context, which this thread can do.
                let mut rt = if use_tokio {
                    let mut rt = Builder::new_multi_thread();
                    rt.worker_threads(workers).thread_name("trial-tokio");
                    rt
                } else {
                    Builder::new_current_thread()
                };
                let rt = rt.enable_all().build().unwrap();
                rt.block_on(async move {
                    let (cancel, shutdown) = watch::channel(false);
                    let tokio = Worker {
                        go: false,
                        handle: Handle::current(),
                        stop: shutdown,
                    };
                    let go = Worker {
                        go: true,
                        ..tokio.clone()
                    };
                    let mut listeners = vec![];
                    for (socket, worker) in [(control, tokio), (trial, go)] {
                        if let Some(socket) = socket {
                            listeners.push(listen(
                                TcpListener::from_std(socket).unwrap(),
                                worker,
                                storage.clone(),
                                extra.clone(),
                                admission.clone(),
                                window,
                            ));
                        }
                    }
                    eprintln!("trial listening {port} {workers}");
                    tokio::select! {
                        _ = futures::future::join_all(listeners) => {},
                        _ = exit => {},
                    }
                    cancel.send_replace(true);
                    cancel.closed().await;
                });
                eprintln!("trial stopped");
            })?;
        Ok(Some(Self {
            start: Some(start),
            stop: Some(stop),
            thread: Some(thread),
        }))
    }


    /// Reserve the normal store port for a tonic runtime selected by
    /// `CSE_READ_RUNTIME`. Grpcio and all other control services continue on
    /// the internal port managed by `Server`.
    pub(crate) fn prepare_gate<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
        service: &super::Service<T, L, F>,
        runtime: ReadRuntime,
        addr: SocketAddr,
        window: u32,
    ) -> io::Result<Self> {
        if !runtime.is_tonic_gate() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Trial::prepare_gate requires tokio or goruntime",
            ));
        }
        if std::env::var_os("CSE_READ_TRIAL_PORT").is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "CSE_READ_TRIAL_PORT cannot be combined with CSE_READ_RUNTIME",
            ));
        }
        let workers = if std::env::var_os("CSE_READ_RUNTIME_THREADS").is_some() {
            parse_worker_count(
                std::env::var_os("CSE_READ_RUNTIME_THREADS"),
                "CSE_READ_RUNTIME_THREADS",
            )?
        } else {
            parse_worker_count(
                std::env::var_os("CSE_READ_TRIAL_THREADS"),
                "CSE_READ_RUNTIME_THREADS",
            )?
        };
        let listener = std::net::TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let bound = listener.local_addr().unwrap_or(addr);
        let go = runtime.is_go();
        let use_tokio = !go;
        let storage = service.storage.clone();
        let admission = service.txn_protocol_admission.clone();
        let extra = build_extras(service);
        let (start, ready) = oneshot::channel();
        let (stop, exit) = oneshot::channel();
        let thread = thread::Builder::new()
            .name("trial-control".into())
            .spawn_wrapper(move || {
                if ready.blocking_recv().is_err() {
                    return;
                }
                if go {
                    proc::set_gomaxprocs(workers);
                }
                let mut rt = if use_tokio {
                    let mut rt = Builder::new_multi_thread();
                    rt.worker_threads(workers).thread_name("trial-tokio");
                    rt
                } else {
                    Builder::new_current_thread()
                };
                let rt = rt.enable_all().build().unwrap();
                rt.block_on(async move {
                    let (cancel, shutdown) = watch::channel(false);
                    let worker = Worker {
                        go,
                        handle: Handle::current(),
                        stop: shutdown,
                    };
                    let listener = TcpListener::from_std(listener).unwrap();
                    eprintln!(
                        "read runtime gate listening {bound} runtime={} workers={workers}",
                        runtime.as_str()
                    );
                    tokio::select! {
                        () = listen(listener, worker, storage, extra, admission, window) => {},
                        _ = exit => {},
                    }
                    cancel.send_replace(true);
                    cancel.closed().await;
                });
                eprintln!("trial stopped");
            })?;
        Ok(Self {
            start: Some(start),
            stop: Some(stop),
            thread: Some(thread),
        })
    }

    pub(crate) fn start(&mut self) {
        self.start.take().unwrap().send(()).unwrap();
    }
}

impl Drop for Trial {
    fn drop(&mut self) {
        drop(self.start.take());
        drop(self.stop.take());
        self.thread.take().unwrap().join().unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::parse_trial_host;

    #[test]
    fn trial_host_defaults_to_loopback() {
        assert_eq!(parse_trial_host(None).unwrap().to_string(), "127.0.0.1");
    }

    #[test]
    fn trial_host_accepts_wildcard_and_ipv6() {
        assert_eq!(parse_trial_host(Some("0.0.0.0")).unwrap().to_string(), "0.0.0.0");
        assert_eq!(parse_trial_host(Some("::")).unwrap().to_string(), "::");
    }

    #[test]
    fn trial_host_rejects_invalid_value() {
        let err = parse_trial_host(Some("not-an-ip")).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }
}
