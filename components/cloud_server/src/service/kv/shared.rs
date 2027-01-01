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

//! Serves requests from the socket to the engine on one set of threads.
//!
//! The listener here has the methods that TiDB calls often. The other methods
//! go to the store's grpcio server over a private connection.

use std::{
    convert::Infallible,
    future::Future,
    io::{
        self,
        ErrorKind::{Interrupted, WouldBlock},
    },
    marker::PhantomData,
    net::SocketAddr,
    os::{fd::AsRawFd, unix::net::UnixStream},
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    task::Poll,
    thread,
};

use api_version::{KvFormat, api_v2::DEFAULT_KEYSPACE_ID};
use bytes::{Buf, BufMut};
use futures::{Stream, executor::block_on, future::BoxFuture};
use grpcio_health::proto::{HealthCheckRequest, HealthCheckResponse};
use hyper_util::rt::TokioIo;
use hyper1::{Request, Response, body::Incoming, server::conn::http2, service::service_fn};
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
    future::poll_future_notify,
    poll_watch::{Work, watch, watch_timers},
    sys::thread::StdThreadBuildWrapper,
    task_timer::{set_thread_timers, sleep_until, timeout},
    thread_group::{self, GroupProperties},
    time::Instant,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{oneshot, watch},
};
use tonic::{
    Status,
    body::BoxBody,
    codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder},
    server::{Grpc, UnaryService},
};

use self::{
    compress::{RequestBody, name_encodings, pack_response, packing_for, unpack_request},
    conn_task::{ConnTask, Streams},
    early_reset::SkipEarlyResets,
    forward::Forwarder,
    timer::Timer,
};
#[cfg(feature = "goruntime-trial")]
use super::batch_commands_request;
use super::{
    BatchReceiver, BatcherBuilder, CallerInfo, Endpoint, GRPC_MSG_MAX_BATCH_BYTES,
    GRPC_MSG_MAX_BATCH_SIZE, GRPC_MSG_NOTIFY_SIZE, GRPC_REQ_BATCH_COMMANDS_SIZE,
    GRPC_RESP_BATCH_COMMANDS_SIZE, HealthController, HealthFeedbackAttacher, MeasuredBatchResponse,
    RaftStoreRouter, ThreadLoadPool, WakePolicy, future_batch_get, future_get,
    future_mvcc_get_by_key, future_split_region, future_unsafe_destroy_range,
    handle_batch_commands_request, handle_measures_for_batch_commands, receive_batch_raft,
    unbounded,
};
use crate::{RaftKv, raft_client::shared::RaftRoute};

mod compress;
mod conn_task;
mod dial;
mod early_reset;
mod forward;
mod goroutine;
mod timer;

pub(crate) use self::{
    compress::{PackedRequests, Packing},
    dial::Dialer,
    forward::Home,
};

#[cfg(feature = "goruntime-trial")]
lazy_static::lazy_static! {
    static ref TRIAL_REQUESTS: prometheus::IntCounterVec = prometheus::register_int_counter_vec!(
        "cse_trial_commands_total", "Local trial RPCs by listener and type", &["listener", "kind"]
    ).unwrap();
}

lazy_static::lazy_static! {
    static ref WORKERS: prometheus::IntGauge = prometheus::register_int_gauge!(
        "tikv_shared_worker_count",
        "How many shared workers run. 0 if server.shared-worker-count is 0 or has no effect"
    )
    .unwrap();
    static ref CLOSED_CONNECTIONS: prometheus::IntCounterVec = prometheus::register_int_counter_vec!(
        "tikv_shared_worker_closed_connections_total",
        "Clients' connections that the shared workers closed because of what the client did",
        &["reason"]
    )
    .unwrap();
    static ref UNWATCHED: prometheus::IntGauge = prometheus::register_int_gauge!(
        "tikv_shared_worker_unwatched",
        "How often a shared worker slept while nobody watched the open sockets or was about to"
    )
    .unwrap();
    static ref HANDOVERS: prometheus::IntGaugeVec = prometheus::register_int_gauge_vec!(
        "tikv_shared_worker_handovers",
        "How often it took this long (at most, in nanoseconds) until a woken shared worker watched the open sockets",
        &["ns"]
    )
    .unwrap();
}

/// What grpcio allows and tells its peers, so that no request depends on which
/// store of a cluster has shared workers.
pub(super) const MAX_HEADERS_SIZE: u32 = 8 << 10;
pub(super) const MAX_FRAME_SIZE: u32 = (4 << 20) - 1;

/// The receive window of a connection, the largest that HTTP/2 allows. Only its
/// own window holds a call back: with a smaller one here, a call that nobody
/// reads would stop all others on its connection.
pub(super) const CONNECTION_WINDOW: u32 = (1 << 31) - 1;

/// Names the shared workers in the trial's counters.
const LISTENER: &str = "goruntime";

/// How long a client may take to finish its TLS handshake, and then to send its
/// first frame. grpcio gives it as long for both together.
const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

/// The same as the apply pool's threads and the read pool's by default.
const STACK_SIZE: usize = 10 << 20;

/// Counts what a listener or pool got, for comparisons.
#[cfg_attr(not(feature = "goruntime-trial"), allow(unused_variables))]
fn count_one(listener: &str, kind: &str) {
    #[cfg(feature = "goruntime-trial")]
    TRIAL_REQUESTS.with_label_values(&[listener, kind]).inc();
}

#[cfg(feature = "goruntime-trial")]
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
                    Poll::Ready(Some(Err(e))) => {
                        // As grpcio ends a stream that it can't read.
                        return Poll::Ready(Some(Err(Status::cancelled(e.message()))));
                    }
                    Poll::Ready(Some(Ok(mut req))) => {
                        let ids = req.take_request_ids();
                        let requests: Vec<_> = req.take_requests().into();
                        if requests.len() != ids.len() {
                            return Poll::Ready(Some(Err(Status::invalid_argument(
                                "batch length mismatch",
                            ))));
                        }
                        #[cfg(feature = "goruntime-trial")]
                        count(LISTENER, &requests);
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
                    error!("dispatch raft msg to raftstore fail"; "err" => ?e);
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
            .map_err(|e| Status::internal(format!("Failed to deserialize request message: {e:?}")))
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
                    let resp = pending.await.map_err(|_| {
                        GRPC_MSG_FAIL_COUNTER.$metric.inc();
                        Status::internal("read failed")
                    })?;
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
    req: Request<Incoming>,
    reads: Arc<Reads<T, L, F>>,
) -> Result<Response<BoxBody>, Infallible> {
    if let Some(reason) = &reads.refused {
        return Ok(Status::unauthenticated(reason).into_http());
    }
    let req = req.map(RequestBody::Plain);
    let req = match reads.forwarder.forward(req).await {
        Ok(reply) => return Ok(reply),
        Err(req) => req,
    };
    let packing = packing_for(Packing::of_responses(&reads.cfg), req.headers());
    let req = match unpack_request(req) {
        Ok(req) => req,
        Err(status) => return Ok(status.into_http()),
    };
    let reply = match req.uri().path() {
        "/tikvpb.Tikv/MvccGetByKey" => {
            count_one(LISTENER, "mvcc");
            Grpc::new(Wire::<MvccGetByKeyRequest, MvccGetByKeyResponse>(
                PhantomData,
            ))
            .max_decoding_message_size(usize::MAX)
            .unary(Unary(reads), req)
            .await
        }
        "/tikvpb.Tikv/GetStoreSafeTS" => {
            count_one(LISTENER, "safe_ts");
            Grpc::new(Wire::<StoreSafeTsRequest, StoreSafeTsResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/grpc.health.v1.Health/Check" => {
            count_one(LISTENER, "health");
            Grpc::new(Wire::<HealthCheckRequest, HealthCheckResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/SplitRegion" => {
            count_one(LISTENER, "split_region");
            Grpc::new(Wire::<SplitRegionRequest, SplitRegionResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/UnsafeDestroyRange" => {
            count_one(LISTENER, "destroy_range");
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
            count_one(LISTENER, "raft_stream");
            Grpc::new(Wire::<BatchRaftMessage, Done>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .client_streaming(Raft(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvGet" => {
            count_one(LISTENER, "unary_get");
            Grpc::new(Wire::<GetRequest, GetResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvBatchGet" => {
            count_one(LISTENER, "unary_batch");
            Grpc::new(Wire::<BatchGetRequest, BatchGetResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        _ => {
            count_one(LISTENER, "sent_home");
            reads.forwarder.send_home(req, &reads.peer).await
        }
    };
    let reply = match packing {
        Some(packing) => pack_response(reply, packing),
        None => reply,
    };
    Ok(name_encodings(reply))
}

/// Starts tasks on the shared threads.
#[derive(Clone)]
pub(crate) struct Worker {
    /// Tells tasks whether the store is shutting down.
    store: Option<GroupProperties>,
    stop: watch::Receiver<bool>,
}

impl Worker {
    /// Starts tasks of the store that aren't connections. Unlike connection
    /// tasks they always run to their end.
    fn spawner(&self, work: Work) -> impl Fn(BoxFuture<'static, ()>) + Send + Sync + 'static {
        let worker = self.clone();
        move |task| {
            count_one(LISTENER, work.name());
            if matches!(work, Work::Command | Work::Read) && goroutine::wanted() {
                count_one("goroutine", work.name());
                goroutine::start_request(on_worker(worker.store.clone(), watch(work, task)));
                return;
            }
            // Every worker has work for the Raft loop, so it runs wherever it
            // was woken. Other tasks stay beside their creator.
            worker.start(work == Work::RaftLoop, watch(work, task));
        }
    }

    fn start(&self, anywhere: bool, task: impl Future<Output = ()> + Send + 'static) {
        let task = on_worker(self.store.clone(), task);
        if anywhere {
            proc::spawn_io_shared(task);
        } else {
            proc::spawn_io(task);
        }
    }

    /// Starts a task that ends when the workers stop.
    pub(crate) fn start_connection(
        &self,
        work: Work,
        task: impl Future<Output = ()> + Send + 'static,
    ) {
        self.start(false, self.connection(work, task));
    }

    fn connection(
        &self,
        work: Work,
        task: impl Future<Output = ()> + Send + 'static,
    ) -> impl Future<Output = ()> + Send + 'static {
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
        watch(work, tikv_util::init_task_local(task))
    }
}

/// Readies a thread of the pool before each poll. They belong to no store.
fn on_worker(
    store: Option<GroupProperties>,
    task: impl Future<Output = ()> + Send + 'static,
) -> impl Future<Output = ()> + Send + 'static {
    let mut task = Box::pin(task);
    std::future::poll_fn(move |cx| {
        // A timer or socket of Tokio's that hides in a library then fails.
        debug_assert!(tokio::runtime::Handle::try_current().is_err());
        thread_group::change_properties(&store);
        set_thread_timers(|due| Box::pin(proc::WorkerSleep::until(due)));
        task.as_mut().poll(cx)
    })
}

/// Sets what the shared threads are, before the first one starts. They belong
/// to the process: a second store in it uses them as they are. Fails if
/// something else configured or started them before: apply could then run on
/// too small a stack, or a socket wait for one particular worker.
fn configure_workers() -> io::Result<()> {
    static OURS: OnceLock<bool> = OnceLock::new();
    let ours = *OURS.get_or_init(|| {
        proc::configure_workers(proc::WorkerConfig {
            // One selector for all workers: whichever is idle sees that a socket is
            // ready, and no socket waits for a worker that the system took off its
            // CPU.
            shared_selector: true,
            // They run what the apply pool and the read pool do on their threads.
            stack_size: Some(STACK_SIZE),
            ..Default::default()
        })
        .is_ok()
    });
    if ours {
        return Ok(());
    }
    Err(io::Error::other(
        "the goroutine workers of this process already run with other settings than \
        server.shared-worker-count needs",
    ))
}

/// How often [`report_watch`] reports.
const REPORT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// Reports how the shared workers watch the open sockets. The first count must
/// stay zero: a request then waits until the scheduler's monitor sees it, 10 ms
/// or more.
async fn report_watch() {
    loop {
        sleep_until(std::time::Instant::now() + REPORT_INTERVAL).await;
        UNWATCHED.set(proc::unwatched() as i64);
        for (at_most, count) in proc::selector_handovers() {
            let at_most = at_most.as_nanos().to_string();
            HANDOVERS.with_label_values(&[&at_most]).set(count as i64);
        }
    }
}

/// Runs a read of a client's batch: on a goroutine if requests have their own,
/// and else at once.
pub(crate) fn start_read(read: impl Future<Output = ()> + Send + 'static) {
    if goroutine::wanted() {
        count_one("goroutine", "batched_read");
        let read = watch(Work::Network, tikv_util::init_task_local(read));
        goroutine::start_request(on_worker(thread_group::current_properties(), read));
        return;
    }
    poll_future_notify(read);
}

fn closed_for_cancelled_calls(err: &hyper1::Error) -> bool {
    std::error::Error::source(err)
        .and_then(|err| err.downcast_ref::<h2::Error>())
        .is_some_and(|err| !err.is_remote() && err.reason() == Some(h2::Reason::ENHANCE_YOUR_CALM))
}

/// Gives a listener's connections the limits of the store's grpcio server.
fn configure<E>(server: &mut http2::Builder<E>, cfg: &Config) {
    // grpcio also takes its receive window from this setting. Hyper's default is
    // 1 MiB.
    server
        .timer(Timer)
        .initial_stream_window_size(cfg.grpc_stream_initial_window_size.0 as u32)
        .initial_connection_window_size(CONNECTION_WINDOW)
        .max_concurrent_streams(cfg.grpc_concurrent_stream as u32)
        .max_header_list_size(MAX_HEADERS_SIZE)
        .max_frame_size(MAX_FRAME_SIZE)
        // How many calls that the client already gave up may wait here. Hyper
        // closes the connection at 20, and its other requests fail with it.
        .max_pending_accept_reset_streams(cfg.grpc_concurrent_stream as usize)
        .auto_date_header(false)
        .keep_alive_interval(cfg.grpc_keepalive_time.0)
        .keep_alive_timeout(cfg.grpc_keepalive_timeout.0);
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
    let mut server = http2::Builder::new(streams.clone());
    configure(&mut server, &reads.cfg);
    let peer = reads.peer.clone();
    let service = service_fn(move |req| dispatch(req, Arc::clone(&reads)));
    let stream = SkipEarlyResets::new(stream);
    let greeted = stream.greeted();
    let connection = server.serve_connection(TokioIo::new(stream), service);
    let connection = async move {
        let Some(end) = unless_silent(connection, HANDSHAKE_TIMEOUT, &greeted).await else {
            CLOSED_CONNECTIONS.with_label_values(&["silent"]).inc();
            info!("closed a connection that sent no HTTP/2"; "peer" => peer);
            return;
        };
        if let Err(e) = end {
            if closed_for_cancelled_calls(&e) {
                CLOSED_CONNECTIONS
                    .with_label_values(&["cancelled_calls"])
                    .inc();
                warn!("closed a connection with too many cancelled calls"; "peer" => peer, "err" => %e);
            } else {
                debug!("connection closed"; "peer" => peer, "err" => %e);
            }
        }
    };
    ConnTask::new(connection, streams).await;
}

/// Runs a connection to its end. Gives it up, with `None`, if the client has
/// not begun to speak when the time is over.
async fn unless_silent<C: Future>(
    connection: C,
    limit: std::time::Duration,
    greeted: &AtomicBool,
) -> Option<C::Output> {
    let mut connection = std::pin::pin!(connection);
    match timeout(limit, connection.as_mut()).await {
        Ok(end) => Some(end),
        Err(_) if greeted.load(Ordering::Relaxed) => Some(connection.await),
        Err(_) => None,
    }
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
    match timeout(HANDSHAKE_TIMEOUT, tls.accept(stream)).await {
        Ok(Ok((stream, allowed))) => {
            reads.refused = allowed.err();
            serve(stream, Arc::new(reads)).await
        }
        Ok(Err(e)) => warn!("TLS handshake failed"; "peer" => &reads.peer, "err" => %e),
        Err(_) => warn!("TLS handshake timed out"; "peer" => &reads.peer),
    }
}

/// Names a client as grpcio does.
fn peer_name(peer: SocketAddr) -> String {
    match peer {
        SocketAddr::V4(peer) => format!("ipv4:{peer}"),
        SocketAddr::V6(peer) => format!("ipv6:{peer}"),
    }
}

struct Listener {
    socket: std::net::TcpListener,
    /// Closed to end the listener.
    stop: UnixStream,
    worker: Worker,
    tls: Option<Arc<RpcAcceptor>>,
    forwarder: Arc<Forwarder>,
    admission: TxnProtocolAdmissionConfig,
    cfg: Arc<Config>,
}

impl Listener {
    /// Waits for a client. Returns `None` if the listener is to end.
    fn accept(&self) -> io::Result<Option<(std::net::TcpStream, SocketAddr)>> {
        let mut ready = [self.stop.as_raw_fd(), self.socket.as_raw_fd()].map(|fd| libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        });
        // SAFETY: both descriptors are open, and the array has two entries.
        if unsafe { libc::poll(ready.as_mut_ptr(), 2, -1) } < 0 {
            return Err(io::Error::last_os_error());
        }
        if ready[0].revents != 0 {
            return Ok(None);
        }
        self.socket.accept().map(Some)
    }
}

/// Accepts clients until the listener is to end. This has a thread of its own:
/// the scheduler spreads the sockets that come from outside over its workers.
fn listen<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
    listener: Listener,
    storage: Storage<RaftKv, L, F>,
    extra: Extras<T>,
) {
    loop {
        let (socket, peer) = match listener.accept() {
            Ok(Some(client)) => client,
            Ok(None) => return,
            // The client is already gone, or a signal came.
            Err(err) if matches!(err.kind(), WouldBlock | Interrupted) => continue,
            Err(err) => {
                error!("accept failed"; "err" => %err);
                thread::sleep(std::time::Duration::from_millis(100));
                continue;
            }
        };
        let tls = listener.tls.clone();
        let reads = Reads {
            storage: Mutex::new(storage.clone()),
            admission: listener.admission.clone(),
            peer: peer_name(peer),
            extra: Mutex::new(extra.clone()),
            cfg: listener.cfg.clone(),
            forwarder: listener.forwarder.clone(),
            refused: None,
        };
        listener.worker.start_connection(Work::Network, async move {
            match proc::TcpStream::from_std(socket) {
                Ok(socket) => admit(socket, tls, reads).await,
                Err(err) => warn!("can't use a client's socket"; "peer" => %peer, "err" => %err),
            }
        });
    }
}

/// What runs on the shared threads.
struct Plan {
    workers: usize,
    socket: std::net::TcpListener,
    /// The parts of a request's path, and whether they move to the shared
    /// threads. In the order they start; they return in the opposite order.
    parts: [(&'static str, bool); 5],
    defer_reads: bool,
}

fn bind(addr: SocketAddr) -> io::Result<std::net::TcpListener> {
    let listener = std::net::TcpListener::bind(addr)?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

#[cfg(feature = "goruntime-trial")]
fn invalid(reason: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, reason.into())
}

const PARTS: [(&str, &str); 5] = [
    ("messages", "CSE_RAFT_TRIAL"),
    ("commands", "CSE_SCHED_TRIAL"),
    ("apply", "CSE_APPLY_TRIAL"),
    ("loop", "CSE_LOOP_TRIAL"),
    ("reads", "CSE_READS_TRIAL"),
];

impl Plan {
    fn new(cfg: &Config) -> io::Result<Option<Self>> {
        if cfg.shared_worker_count > 0 {
            let addr = cfg.addr.parse().map_err(io::Error::other)?;
            return Ok(Some(Self {
                workers: cfg.shared_worker_count,
                socket: bind(addr)?,
                parts: PARTS.map(|(part, _)| (part, true)),
                defer_reads: true,
            }));
        }
        #[cfg(feature = "goruntime-trial")]
        return Self::from_env();
        #[cfg(not(feature = "goruntime-trial"))]
        Ok(None)
    }

    /// Runs any mix of parts beside the store's grpcio listener.
    #[cfg(feature = "goruntime-trial")]
    fn from_env() -> io::Result<Option<Self>> {
        use std::env::{var, var_os};

        let Ok(port) = var("CSE_READ_TRIAL_PORT") else {
            return Ok(None);
        };
        let port = port.parse::<u16>().ok();
        let port = port
            .filter(|v| *v >= 1024)
            .ok_or_else(|| invalid("CSE_READ_TRIAL_PORT must be 1024..=65535"))?;
        let workers = var("CSE_READ_TRIAL_THREADS").unwrap_or_else(|_| "2".into());
        let workers = workers.parse().ok().filter(|v| *v > 0);
        let workers = workers.ok_or_else(|| invalid("CSE_READ_TRIAL_THREADS must be positive"))?;
        // Whether the rest of a request's path moves too. The other switches
        // move a single part, or keep it on its own threads.
        let path = var("CSE_PATH_TRIAL");
        let moves = |name: &str| match var(name).or(path.clone()).as_deref() {
            Err(_) | Ok("off") => Ok(false),
            Ok("on") => Ok(true),
            Ok(_) => Err(invalid(format!("{name} must be on or off"))),
        };
        let mut parts = PARTS.map(|(part, _)| (part, false));
        for ((_, wanted), (_, name)) in parts.iter_mut().zip(PARTS) {
            *wanted = moves(name)?;
        }
        Ok(Some(Self {
            workers,
            socket: bind(([127, 0, 0, 1], port).into())?,
            parts,
            defer_reads: var_os("CSE_DEFER_READS_TRIAL").is_some() || moves("CSE_PATH_TRIAL")?,
        }))
    }
}

/// Owns the shared threads. Their tasks end before the engine stops.
pub(crate) struct SharedWorkers {
    addr: Option<SocketAddr>,
    start: Option<mpsc::Sender<()>>,
    stop: Option<UnixStream>,
    thread: Option<thread::JoinHandle<()>>,
}

impl SharedWorkers {
    /// Returns `None` if every pool keeps its own threads.
    pub(crate) fn prepare<T: RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
        service: &super::Service<T, L, F>,
        cfg: &Config,
        security: &Arc<SecurityManager>,
        raft: Arc<RaftRoute>,
        home: Home,
    ) -> io::Result<Option<Self>> {
        // Shows the 0 of a store without shared workers too.
        WORKERS.add(0);
        // Reserves the ports before the store is published as ready.
        let Some(plan) = Plan::new(cfg)? else {
            return Ok(None);
        };
        configure_workers()?;
        let Plan {
            workers,
            socket,
            parts,
            defer_reads,
        } = plan;
        let addr = match cfg.shared_worker_count {
            0 => None,
            _ => Some(socket.local_addr()?),
        };
        let scheduler = match service.storage.get_scheduler().get_sched_pool() {
            SchedulerPool::Separated(pool) => Some(pool.clone()),
            SchedulerPool::Merged(_) => None,
        };
        let read_pool = service.storage.read_pool().clone();
        let store = service.ch.lodging();
        // Moves one part of a request's path to the shared threads, or back.
        let move_part = move |part: &str, to: Option<Worker>| match part {
            "messages" => raft.send_with(to),
            "commands" => {
                let wanted = to.is_some();
                let spawner = to.map(|to| Box::new(to.spawner(Work::Command)) as TaskSpawner);
                let moved = scheduler
                    .as_ref()
                    .is_some_and(|pool| pool.lodge_with(spawner));
                assert!(
                    moved || !wanted,
                    "shared workers need the scheduler's Tokio pool"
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
        let (start, ready) = mpsc::channel();
        let (stop, stopped) = UnixStream::pair()?;
        let store = thread_group::current_properties();
        let thread = thread::Builder::new()
            .name("shared-control".into())
            .spawn_wrapper(move || {
                if ready.recv().is_err() {
                    return;
                }
                thread_group::set_properties(store.clone());
                proc::set_gomaxprocs(workers);
                let (cancel, shutdown) = watch::channel(false);
                let worker = Worker {
                    store,
                    stop: shutdown,
                };
                let dialer = Dialer::new(worker.clone(), Work::Forward, &security, &cfg);
                let listener = Listener {
                    socket,
                    stop: stopped,
                    worker: worker.clone(),
                    tls,
                    forwarder: Arc::new(Forwarder::new(dialer, home, &cfg)),
                    admission,
                    cfg,
                };
                WORKERS.add(workers as i64);
                info!("shared workers started"; "count" => workers);
                if parts.iter().any(|(_, moves)| *moves) {
                    worker.start_connection(Work::Network, watch_timers());
                    worker.start_connection(Work::Network, report_watch());
                }
                for (part, moves) in parts {
                    if moves {
                        move_part(part, Some(worker.clone()));
                    }
                }
                drop(worker);
                defer_local_reads(defer_reads);
                listen(listener, storage, extra);
                defer_local_reads(false);
                for (part, _) in parts.iter().rev() {
                    move_part(part, None);
                }
                cancel.send_replace(true);
                block_on(cancel.closed());
                WORKERS.sub(workers as i64);
                info!("shared workers stopped");
            })?;
        Ok(Some(Self {
            addr,
            start: Some(start),
            stop: Some(stop),
            thread: Some(thread),
        }))
    }

    /// The store's address, if clients connect to the shared workers there.
    pub(crate) fn listening_addr(&self) -> Option<SocketAddr> {
        self.addr
    }

    pub(crate) fn start(&mut self) {
        self.start.take().unwrap().send(()).unwrap();
    }
}

impl Drop for SharedWorkers {
    fn drop(&mut self) {
        drop(self.start.take());
        drop(self.stop.take());
        self.thread.take().unwrap().join().unwrap();
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use tikv_util::poll_watch::in_request_task;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    const LIMIT: Duration = Duration::from_secs(10);

    fn worker() -> (watch::Sender<bool>, Worker) {
        configure_workers().unwrap();
        let (cancel, stop) = watch::channel(false);
        (cancel, Worker { store: None, stop })
    }

    #[test]
    fn test_tasks_have_timers_without_a_tokio_runtime() {
        let (_cancel, worker) = worker();
        let look = |done: mpsc::Sender<_>| async move {
            sleep_until(Instant::now() + Duration::from_millis(10)).await;
            let runtime = tokio::runtime::Handle::try_current().is_ok();
            done.send((in_request_task(), runtime)).unwrap();
        };
        let (done, result) = mpsc::channel();
        for work in [Work::Command, Work::RaftLoop] {
            worker.spawner(work)(Box::pin(look(done.clone())));
            assert_eq!(result.recv_timeout(LIMIT).unwrap(), (true, false));
        }
        worker.start_connection(Work::Network, look(done));
        assert_eq!(result.recv_timeout(LIMIT).unwrap(), (true, false));
    }

    #[test]
    fn test_silent_clients_are_given_up() {
        let (_cancel, worker) = worker();
        let (done, result) = mpsc::channel();
        for greets in [false, true] {
            let done = done.clone();
            worker.start_connection(Work::Network, async move {
                let (mut client, stream) = tokio::io::duplex(1024);
                let mut stream = SkipEarlyResets::new(stream);
                let greeted = stream.greeted();
                // Not yet: the head of the first frame is cut short.
                let mut hello = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04".to_vec();
                if greets {
                    hello.extend_from_slice(&[0; 5]);
                }
                client.write_all(&hello).await.unwrap();
                // It ends after the limit, when the client goes.
                let connection = async {
                    let client = async {
                        timeout(Duration::from_millis(50), std::future::pending::<()>())
                            .await
                            .unwrap_err();
                        drop(client);
                    };
                    let mut got = vec![];
                    let read = stream.read_to_end(&mut got);
                    futures::join!(client, read).1.unwrap();
                };
                let end = unless_silent(connection, Duration::from_millis(5), &greeted).await;
                done.send((greets, end.is_some())).unwrap();
            });
        }
        let mut ends = [(); 2].map(|_| result.recv_timeout(LIMIT).unwrap());
        ends.sort();
        assert_eq!(ends, [(false, false), (true, true)]);
    }

    fn stack_size() -> usize {
        // SAFETY: a thread asks about itself, and frees the attributes it got.
        unsafe {
            #[cfg(target_os = "macos")]
            return libc::pthread_get_stacksize_np(libc::pthread_self());
            #[cfg(not(target_os = "macos"))]
            {
                let mut attr = std::mem::zeroed();
                assert_eq!(libc::pthread_getattr_np(libc::pthread_self(), &mut attr), 0);
                let (mut start, mut size) = (std::ptr::null_mut(), 0);
                assert_eq!(libc::pthread_attr_getstack(&attr, &mut start, &mut size), 0);
                libc::pthread_attr_destroy(&mut attr);
                size
            }
        }
    }

    /// The store must not start on workers that something else configured. In a
    /// process of its own, since the settings belong to the process.
    #[test]
    fn test_workers_with_other_settings_are_refused() {
        const CHILD: &str = "TIKV_TEST_CONFIGURED_WORKERS";
        if std::env::var_os(CHILD).is_some() {
            proc::configure_workers(proc::WorkerConfig::default()).unwrap();
            for _store in 0..2 {
                let err = configure_workers().unwrap_err().to_string();
                assert!(err.contains("server.shared-worker-count"), "{}", err);
            }
            return;
        }
        let name = std::thread::current().name().unwrap().to_owned();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([&name, "--exact", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let printed = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && printed.contains("1 passed"),
            "{:?}",
            output
        );
    }

    /// Apply and reads get the stack that they have on their own threads.
    #[test]
    fn test_stack_size() {
        let (_cancel, worker) = worker();
        let (done, result) = mpsc::channel();
        for work in [Work::Apply, Work::Read] {
            let done = done.clone();
            worker.spawner(work)(Box::pin(async move { done.send(stack_size()).unwrap() }));
            let size = result.recv_timeout(LIMIT).unwrap();
            assert!(size >= STACK_SIZE, "{:?} has {} bytes", work.name(), size);
        }
    }

    /// A task that holds its thread must not keep other clients waiting while
    /// another worker is idle.
    #[test]
    fn test_held_worker_does_not_hide_messages() {
        const HOLD: Duration = Duration::from_secs(1);
        let (_cancel, worker) = worker();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let echo = |hold: Duration| {
            let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            client.set_nodelay(true).unwrap();
            client.set_read_timeout(Some(LIMIT)).unwrap();
            let (socket, _) = listener.accept().unwrap();
            let mut socket = proc::TcpStream::from_std(socket).unwrap();
            worker.start_connection(Work::Network, async move {
                while let Ok(byte) = socket.read_u8().await {
                    socket.write_u8(byte).await.unwrap();
                    thread::sleep(hold);
                }
            });
            client
        };
        let ping = |mut client: &std::net::TcpStream| {
            use std::io::{Read, Write};
            let sent = Instant::now();
            client.write_all(&[1]).unwrap();
            client.read_exact(&mut [0]).unwrap();
            sent.elapsed()
        };
        let holder = echo(HOLD);
        let others: Vec<_> = (0..8).map(|_| echo(Duration::ZERO)).collect();
        for _ in 0..3 {
            // Lets the workers go to sleep.
            thread::sleep(Duration::from_millis(50));
            ping(&holder);
            for other in &others {
                let noticed = ping(other);
                assert!(noticed < HOLD / 2, "noticed after {:?}", noticed);
            }
            thread::sleep(HOLD);
        }
    }
}
