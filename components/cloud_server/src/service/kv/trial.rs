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
    net::Ipv4Addr,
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
use kvengine::table::file::defer_local_reads;
use kvproto::{
    kvrpcpb::{
        BatchGetRequest, BatchGetResponse, GetRequest, GetResponse, MvccGetByKeyRequest,
        MvccGetByKeyResponse, SplitRegionRequest, SplitRegionResponse, StoreSafeTsRequest,
        StoreSafeTsResponse, UnsafeDestroyRangeRequest, UnsafeDestroyRangeResponse,
    },
    raft_serverpb::Done,
    tikvpb::{BatchCommandsRequest, BatchCommandsResponse, BatchRaftMessage},
};
use protobuf::Message;
use security::{RpcAcceptor, SecurityManager};
use tidb_goruntime::proc;
use tikv::{
    server::{
        Config,
        config::TxnProtocolAdmissionConfig,
        metrics::{GRPC_MSG_FAIL_COUNTER, GRPC_MSG_HISTOGRAM_STATIC},
    },
    storage::{
        Storage,
        lock_manager::LockManager,
        txn::{SchedulerPool, sched_pool::TaskSpawner},
    },
};
use tikv_util::{
    poll_watch::{Work, watch},
    sys::thread::StdThreadBuildWrapper,
    time::Instant,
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

use self::{
    compress::{pack_response, packing_for, unpack_request},
    conn_task::{ConnTask, Streams},
    forward::Forwarder,
};
use super::{
    BatchReceiver, BatcherBuilder, CallerInfo, Endpoint, GRPC_MSG_MAX_BATCH_BYTES,
    GRPC_MSG_MAX_BATCH_SIZE, GRPC_MSG_NOTIFY_SIZE, GRPC_REQ_BATCH_COMMANDS_SIZE,
    GRPC_RESP_BATCH_COMMANDS_SIZE, HealthController, HealthFeedbackAttacher, MeasuredBatchResponse,
    RaftStoreRouter, ThreadLoadPool, WakePolicy, batch_commands_request, future_batch_get,
    future_get, future_mvcc_get_by_key, future_split_region, future_unsafe_destroy_range,
    handle_batch_commands_request, handle_measures_for_batch_commands, receive_batch_raft,
    unbounded,
};
use crate::{RaftKv, raft_client::trial::RaftTrial};

mod compress;
mod conn_task;
mod dial;
mod forward;

pub(crate) use self::{
    compress::{PackedRequests, Packing},
    dial::Dialer,
};

lazy_static::lazy_static! {
    static ref TRIAL_REQUESTS: prometheus::IntCounterVec = prometheus::register_int_counter_vec!(
        "cse_trial_commands_total", "Local trial RPCs by listener and type", &["listener", "kind"]
    ).unwrap();
}

/// How long a client may take to finish its TLS handshake, as in grpcio.
const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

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

struct Raft<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(Arc<Reads<T, L, F>>);

impl<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>
    tonic::server::ClientStreamingService<BatchRaftMessage> for Raft<T, L, F>
{
    type Response = Done;
    type Future = BoxFuture<'static, Result<tonic::Response<Done>, Status>>;
    fn call(&mut self, req: tonic::Request<tonic::Streaming<BatchRaftMessage>>) -> Self::Future {
        let extra = self.0.extra.lock().unwrap();
        let (router, store) = (extra.router.clone(), extra.store);
        drop(extra);
        let mut input = req.into_inner();
        Box::pin(async move {
            while let Some(batch) = input.message().await? {
                if let Err(e) = receive_batch_raft(&router, store, batch) {
                    error!("dispatch raft msg from the trial to raftstore fail"; "err" => ?e);
                    return Err(Status::unknown(format!("{e:?}")));
                }
            }
            Ok(tonic::Response::new(Done::default()))
        })
    }
}

// Use TiCSE's generated rust-protobuf messages, including transaction metadata.
pub(crate) struct Wire<I, O>(pub(crate) PhantomData<(I, O)>);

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
    cfg: Arc<Config>,
    forwarder: Arc<Forwarder>,
    /// Why the client may not use the store, if it may not.
    refused: Option<String>,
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

async fn dispatch<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
    req: Request<Body>,
    reads: Arc<Reads<T, L, F>>,
) -> Result<Response<BoxBody>, Infallible> {
    if let Some(reason) = &reads.refused {
        return Ok(Status::unauthenticated(reason).to_http());
    }
    let req = match reads.forwarder.forward(req).await {
        Ok(reply) => return Ok(reply),
        Err(req) => req,
    };
    let packing = packing_for(Packing::of_responses(&reads.cfg), req.headers());
    let req = match unpack_request(req) {
        Ok(req) => req,
        Err(status) => return Ok(status.to_http()),
    };
    let reply = match req.uri().path() {
        "/tikvpb.Tikv/MvccGetByKey" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "mvcc"])
                .inc();
            Grpc::new(Wire::<MvccGetByKeyRequest, MvccGetByKeyResponse>(
                PhantomData,
            ))
            .max_decoding_message_size(usize::MAX)
            .unary(Unary(reads), req)
            .await
        }
        "/tikvpb.Tikv/GetStoreSafeTS" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "safe_ts"])
                .inc();
            Grpc::new(Wire::<StoreSafeTsRequest, StoreSafeTsResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/grpc.health.v1.Health/Check" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "health"])
                .inc();
            Grpc::new(Wire::<HealthCheckRequest, HealthCheckResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/SplitRegion" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "split_region"])
                .inc();
            Grpc::new(Wire::<SplitRegionRequest, SplitRegionResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/UnsafeDestroyRange" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "destroy_range"])
                .inc();
            Grpc::new(Wire::<UnsafeDestroyRangeRequest, UnsafeDestroyRangeResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/BatchCommands" => {
            Grpc::new(Wire::<BatchCommandsRequest, BatchCommandsResponse>(
                PhantomData,
            ))
            .max_decoding_message_size(usize::MAX)
            .streaming(Batch(reads), req)
            .await
        }
        "/tikvpb.Tikv/BatchRaft" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "raft_stream"])
                .inc();
            Grpc::new(Wire::<BatchRaftMessage, Done>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .client_streaming(Raft(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvGet" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary_get"])
                .inc();
            Grpc::new(Wire::<GetRequest, GetResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvBatchGet" => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "unary_batch"])
                .inc();
            Grpc::new(Wire::<BatchGetRequest, BatchGetResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        _ => {
            TRIAL_REQUESTS
                .with_label_values(&[reads.listener, "sent_home"])
                .inc();
            reads.forwarder.send_home(req).await
        }
    };
    Ok(match packing {
        Some(packing) => pack_response(reply, packing),
        None => reply,
    })
}

#[derive(Clone)]
pub(crate) struct Worker {
    go: bool,
    handle: Handle,
    stop: watch::Receiver<bool>,
}

impl Worker {
    /// Starts tasks of the store that aren't connections. Unlike connection
    /// tasks they always run to their end.
    fn spawner(&self, work: Work) -> impl Fn(BoxFuture<'static, ()>) + Send + Sync + 'static {
        let (go, handle) = (self.go, self.handle.clone());
        let tasks = TRIAL_REQUESTS
            .with_label_values(&[if go { "goruntime" } else { "tokio" }, work.name()]);
        // Every worker has work for the Raft loop, so it runs wherever it was
        // woken. Other tasks stay beside their creator.
        let shared = work == Work::RaftLoop;
        move |task| {
            tasks.inc();
            let mut task = Box::pin(watch(work, task));
            if go {
                let handle = handle.clone();
                let task = poll_fn(move |cx| {
                    let _guard = handle.enter();
                    task.as_mut().poll(cx)
                });
                if shared {
                    proc::spawn_io_shared(task);
                } else {
                    proc::spawn_io(task);
                }
            } else {
                handle.spawn(task);
            }
        }
    }

    pub(crate) fn is_goruntime(&self) -> bool {
        self.go
    }
}

impl<J: Future<Output = ()> + Send + 'static> Executor<J> for Worker {
    fn execute(&self, task: J) {
        let mut stop = self.stop.clone();
        // Reads record their region for the panic report.
        let task = async move {
            if *stop.borrow() {
                return;
            }
            tokio::select! {
                _ = stop.changed() => {},
                () = task => {},
            }
        };
        let task = watch(Work::Network, tikv_util::init_task_local(task));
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
    reads: Arc<Reads<T, L, F>>,
) {
    let streams = Streams::default();
    let mut server = Http::new().with_executor(streams.clone());
    let cfg = &reads.cfg;
    let window = cfg.grpc_stream_initial_window_size.0 as u32;
    // grpcio also takes its receive window from this setting. Hyper's default is
    // 1 MiB for both.
    server
        .http2_only(true)
        .http2_initial_stream_window_size(window)
        .http2_initial_connection_window_size(window)
        .http2_max_concurrent_streams(cfg.grpc_concurrent_stream as u32)
        .http2_keep_alive_interval(cfg.grpc_keepalive_time.0)
        .http2_keep_alive_timeout(cfg.grpc_keepalive_timeout.0);
    let service = service_fn(move |req| dispatch(req, Arc::clone(&reads)));
    let connection = server.serve_connection(stream, service);
    let connection = async move {
        if let Err(e) = connection.await {
            eprintln!("trial connection closed: {e}");
        }
    };
    ConnTask::new(connection, streams).await;
}

/// Serves a client after its TLS handshake, if the store uses TLS.
async fn admit<
    T: RaftStoreRouter + 'static,
    L: LockManager,
    F: KvFormat,
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
>(
    stream: IO,
    tls: Option<Arc<RpcAcceptor>>,
    mut reads: Reads<T, L, F>,
) {
    let Some(tls) = tls else {
        return serve(stream, Arc::new(reads)).await;
    };
    match tokio::time::timeout(HANDSHAKE_TIMEOUT, tls.accept(stream)).await {
        Ok(Ok((stream, allowed))) => {
            reads.refused = allowed.err();
            serve(stream, Arc::new(reads)).await
        }
        Ok(Err(e)) => warn!("TLS handshake failed"; "peer" => &reads.peer, "err" => %e),
        Err(_) => warn!("TLS handshake timed out"; "peer" => &reads.peer),
    }
}

struct Listener {
    socket: TcpListener,
    worker: Worker,
    tls: Option<Arc<RpcAcceptor>>,
    forwarder: Arc<Forwarder>,
    admission: TxnProtocolAdmissionConfig,
    cfg: Arc<Config>,
}

async fn listen<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
    listener: Listener,
    storage: Storage<RaftKv, L, F>,
    extra: Extras<T>,
) {
    let pool = &listener.worker;
    loop {
        let (socket, peer) = match listener.socket.accept().await {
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
        let tls = listener.tls.clone();
        let reads = Reads {
            storage: Mutex::new(storage.clone()),
            admission: listener.admission.clone(),
            peer: peer.to_string(),
            extra: Mutex::new(extra.clone()),
            listener: if pool.go { "goruntime" } else { "tokio" },
            cfg: listener.cfg.clone(),
            forwarder: listener.forwarder.clone(),
            refused: None,
        };
        let worker = pool.clone();
        pool.execute(async move {
            let current = thread::current();
            let name = current.name().unwrap_or_default();
            assert_eq!(worker.go, name.starts_with("goroutine-worker-"));
            eprintln!("trial accepted {name}");
            if worker.go {
                match socket.into_std().and_then(proc::TcpStream::from_accepted) {
                    Ok(socket) => admit(socket, tls, reads).await,
                    Err(err) => eprintln!("trial socket registration failed: {err}"),
                }
            } else {
                admit(socket, tls, reads).await;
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

impl Trial {
    pub(crate) fn prepare<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
        service: &super::Service<T, L, F>,
        cfg: &Config,
        security: &Arc<SecurityManager>,
        raft: Arc<RaftTrial>,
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
        let workers = std::env::var_os("CSE_READ_TRIAL_THREADS").unwrap_or_else(|| "2".into());
        let workers = workers
            .to_str()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|v| *v > 0)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "CSE_READ_TRIAL_THREADS must be positive",
                )
            })?;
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
        // Which pool takes the rest of a request's path, if any. The other
        // switches move a single part, or keep it on its own threads.
        let path = std::env::var("CSE_PATH_TRIAL");
        let mover = |name: &str| match std::env::var(name).or(path.clone()).as_deref() {
            Err(_) | Ok("off") => Ok(None),
            Ok("tokio") if use_tokio => Ok(Some(false)),
            Ok("goruntime") if use_go => Ok(Some(true)),
            Ok(_) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{name} must name a running pool, tokio or goruntime, or be off"),
            )),
        };
        // In the order they start; they return in the opposite order.
        let pools = [
            ("messages", mover("CSE_RAFT_TRIAL")?),
            ("commands", mover("CSE_SCHED_TRIAL")?),
            ("apply", mover("CSE_APPLY_TRIAL")?),
            ("loop", mover("CSE_LOOP_TRIAL")?),
            ("reads", mover("CSE_READS_TRIAL")?),
        ];
        let defer_reads = std::env::var_os("CSE_DEFER_READS_TRIAL").is_some()
            || mover("CSE_PATH_TRIAL")?.is_some();
        let scheduler = match service.storage.get_scheduler().get_sched_pool() {
            SchedulerPool::Separated(pool) => Some(pool.clone()),
            SchedulerPool::Merged(_) => None,
        };
        let read_pool = service.storage.read_pool().clone();
        let store = service.ch.lodging();
        // Moves one kind of work to a pool, or back to its own threads.
        let send = move |kind: &str, to: Option<Worker>| match kind {
            "messages" => raft.send_with(to),
            "commands" => {
                let wanted = to.is_some();
                let spawner = to.map(|to| Box::new(to.spawner(Work::Command)) as TaskSpawner);
                let moved = scheduler
                    .as_ref()
                    .is_some_and(|pool| pool.lodge_with(spawner));
                assert!(
                    moved || !wanted,
                    "CSE_SCHED_TRIAL needs the scheduler's Tokio pool"
                );
            }
            "apply" => {
                if let Some(store) = &store {
                    store.lodge_apply(to.map(|to| Arc::new(to.spawner(Work::Apply)) as _));
                }
            }
            "loop" => {
                if let Some(store) = &store {
                    store.lodge_raft(to.map(|to| Arc::new(to.spawner(Work::RaftLoop)) as _));
                }
            }
            "reads" => {
                if let Some(pool) = &scheduler {
                    pool.lodge_reads(
                        &read_pool,
                        to.map(|to| Box::new(to.spawner(Work::Read)) as TaskSpawner),
                        workers,
                    );
                }
            }
            _ => unreachable!(),
        };
        // Reserve the ports before publishing the store as ready.
        let bind = |port| -> io::Result<_> {
            let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
            listener.set_nonblocking(true)?;
            Ok(listener)
        };
        let control = use_tokio.then(|| bind(port)).transpose()?;
        let trial = use_go.then(|| bind(port + 1)).transpose()?;
        let tls = security.rpc_acceptor()?.map(Arc::new);
        let (cfg, security) = (Arc::new(cfg.clone()), security.clone());
        let storage = service.storage.clone();
        let admission = service.txn_protocol_admission.clone();
        let extra = Extras {
            router: service.ch.clone(),
            copr: service.copr.clone(),
            enable: service.enable_req_batch,
            store: service.store_id,
            health: service.health_controller.clone(),
            seq: service.health_feedback_seq.clone(),
            interval: service.health_feedback_interval,
            load: service.grpc_thread_load.clone(),
        };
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
                    let worker = tokio.clone();
                    let mut listeners = vec![];
                    for (socket, worker) in [(control, tokio), (trial, go)] {
                        if let Some(socket) = socket {
                            let dialer = Dialer::new(worker.clone(), &security, &cfg);
                            let listener = Listener {
                                socket: TcpListener::from_std(socket).unwrap(),
                                worker,
                                tls: tls.clone(),
                                forwarder: Arc::new(Forwarder::new(dialer, &cfg)),
                                admission: admission.clone(),
                                cfg: cfg.clone(),
                            };
                            listeners.push(listen(listener, storage.clone(), extra.clone()));
                        }
                    }
                    eprintln!("trial listening {port} {workers}");
                    for (kind, pool) in pools {
                        if let Some(go) = pool {
                            let worker = worker.clone();
                            send(kind, Some(Worker { go, ..worker }));
                        }
                    }
                    defer_local_reads(defer_reads);
                    tokio::select! {
                        _ = futures::future::join_all(listeners) => {},
                        _ = exit => {},
                    }
                    defer_local_reads(false);
                    for (kind, _) in pools.iter().rev() {
                        send(kind, None);
                    }
                    drop(worker);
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
