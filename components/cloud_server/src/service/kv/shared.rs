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
    io,
    marker::PhantomData,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex, mpsc::RecvTimeoutError},
    task::Poll,
    thread,
};

use api_version::{KvFormat, api_v2::DEFAULT_KEYSPACE_ID};
use bytes::{Buf, BufMut};
use futures::{Stream, future::BoxFuture};
use grpcio_health::proto::{HealthCheckRequest, HealthCheckResponse};
use hyper::{Body, Request, Response, server::conn::Http, service::service_fn};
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
#[cfg(feature = "goruntime-trial")]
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
#[cfg(feature = "goruntime-trial")]
use tikv_util::task_timer::set_thread_timers;
use tikv_util::{
    future::poll_future_notify,
    poll_watch::{Work, watch, watch_timers},
    sys::thread::{StdThreadBuildWrapper, ThreadBuildWrapper},
    task_timer::timeout,
    thread_group::{self, GroupProperties},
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
mod forward;
#[cfg(feature = "goruntime-trial")]
mod goroutine;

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

/// How long a client may take to finish its TLS handshake, as in grpcio.
const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

/// The same as the apply pool's threads and the read pool's by default.
const STACK_SIZE: usize = 10 << 20;

/// After so many tasks, a worker that still has work looks for network messages
/// and timers. Idle workers wait for them, but reads can keep all workers busy.
/// As a read gives up its thread after about 0.3 ms, a message is noticed
/// within about 5 ms. With Tokio's 61, the few messages that a snapshot can
/// need took up to 50 ms in all. See `tikv_shared_worker_timer_delay_seconds`.
const EVENT_INTERVAL: u32 = 16;

fn worker_threads(count: usize) -> Builder {
    let mut threads = Builder::new_multi_thread();
    threads
        .worker_threads(count)
        .thread_name("shared-worker")
        .thread_stack_size(STACK_SIZE)
        .event_interval(EVENT_INTERVAL)
        // Needs `keep_watching`.
        .wake_for_queued_work_only();
    threads
}

/// How often [`keep_watching`] wakes a worker: the longest that a message waits
/// for a held worker if another one is idle.
const WATCH_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);

/// Makes sure that a worker waits for network messages and timers while another
/// one is held, until the result is dropped.
///
/// One idle worker waits for them, and the others sleep. If a single task
/// becomes ready, that worker runs it and wakes no other. Should the task hold
/// its thread, then nobody waits for messages, however many workers are idle,
/// and clients give up their connections. An idle worker that is woken takes
/// over the waiting.
fn keep_watching(workers: Handle) -> std::sync::mpsc::Sender<()> {
    let (stop, stopped) = std::sync::mpsc::channel();
    thread::Builder::new()
        .name("shared-watch".into())
        .spawn_wrapper(move || {
            while let Err(RecvTimeoutError::Timeout) = stopped.recv_timeout(WATCH_INTERVAL) {
                workers.spawn(async {});
            }
        })
        .unwrap();
    stop
}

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
        #[cfg(feature = "goruntime-trial")]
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
            count_one(reads.listener, "mvcc");
            Grpc::new(Wire::<MvccGetByKeyRequest, MvccGetByKeyResponse>(
                PhantomData,
            ))
            .max_decoding_message_size(usize::MAX)
            .unary(Unary(reads), req)
            .await
        }
        "/tikvpb.Tikv/GetStoreSafeTS" => {
            count_one(reads.listener, "safe_ts");
            Grpc::new(Wire::<StoreSafeTsRequest, StoreSafeTsResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/grpc.health.v1.Health/Check" => {
            count_one(reads.listener, "health");
            Grpc::new(Wire::<HealthCheckRequest, HealthCheckResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/SplitRegion" => {
            count_one(reads.listener, "split_region");
            Grpc::new(Wire::<SplitRegionRequest, SplitRegionResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/UnsafeDestroyRange" => {
            count_one(reads.listener, "destroy_range");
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
            count_one(reads.listener, "raft_stream");
            Grpc::new(Wire::<BatchRaftMessage, Done>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .client_streaming(Raft(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvGet" => {
            count_one(reads.listener, "unary_get");
            Grpc::new(Wire::<GetRequest, GetResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        "/tikvpb.Tikv/KvBatchGet" => {
            count_one(reads.listener, "unary_batch");
            Grpc::new(Wire::<BatchGetRequest, BatchGetResponse>(PhantomData))
                .max_decoding_message_size(usize::MAX)
                .unary(Unary(reads), req)
                .await
        }
        _ => {
            count_one(reads.listener, "sent_home");
            reads.forwarder.send_home(req, &reads.peer).await
        }
    };
    Ok(match packing {
        Some(packing) => pack_response(reply, packing),
        None => reply,
    })
}

/// Starts tasks on the shared threads.
#[derive(Clone)]
pub(crate) struct Worker {
    go: bool,
    /// Tells tasks whether the store is shutting down.
    #[cfg_attr(not(feature = "goruntime-trial"), allow(dead_code))]
    store: Option<GroupProperties>,
    handle: Handle,
    stop: watch::Receiver<bool>,
}

impl Worker {
    /// Starts tasks of the store that aren't connections. Unlike connection
    /// tasks they always run to their end.
    fn spawner(&self, work: Work) -> impl Fn(BoxFuture<'static, ()>) + Send + Sync + 'static {
        let worker = self.clone();
        move |task| {
            count_one(worker.name(), work.name());
            #[cfg(feature = "goruntime-trial")]
            if worker.go && matches!(work, Work::Command | Work::Read) && goroutine::wanted() {
                count_one("goroutine", work.name());
                goroutine::start_request(on_worker(worker.store.clone(), watch(work, task)));
                return;
            }
            // Every worker has work for the Raft loop, so it runs wherever it
            // was woken. Other tasks stay beside their creator.
            worker.start(work == Work::RaftLoop, watch(work, task));
        }
    }

    #[cfg_attr(not(feature = "goruntime-trial"), allow(unused_variables))]
    fn start(&self, anywhere: bool, task: impl Future<Output = ()> + Send + 'static) {
        #[cfg(feature = "goruntime-trial")]
        if self.go {
            let task = on_worker(self.store.clone(), task);
            if anywhere {
                proc::spawn_io_shared(task);
            } else {
                proc::spawn_io(task);
            }
            return;
        }
        self.handle.spawn(task);
    }

    /// Starts a task that ends when the workers stop.
    pub(crate) fn start_connection(
        &self,
        work: Work,
        task: impl Future<Output = ()> + Send + 'static,
    ) {
        self.start(false, self.connection(work, task));
    }

    /// The same for a client's connection. Its requests start beside it.
    fn start_client(&self, task: impl Future<Output = ()> + Send + 'static) {
        let task = self.connection(Work::Network, task);
        #[cfg(feature = "goruntime-trial")]
        if self.go && goroutine::wanted() {
            count_one("goroutine", "connection");
            goroutine::start_connection(on_worker(self.store.clone(), task));
            return;
        }
        self.start(false, task);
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
        // The HTTP/2 library sets Tokio timers for its keepalive.
        #[cfg(feature = "goruntime-trial")]
        let task = {
            let context = self.go.then(|| self.handle.clone());
            let mut task = Box::pin(task);
            std::future::poll_fn(move |cx| {
                let _context = context.as_ref().map(Handle::enter);
                task.as_mut().poll(cx)
            })
        };
        watch(work, tikv_util::init_task_local(task))
    }

    pub(crate) fn is_goruntime(&self) -> bool {
        self.go
    }

    fn name(&self) -> &'static str {
        if self.go { "goruntime" } else { "tokio" }
    }
}

/// Readies a thread of the goroutine pool before each poll. They belong to no
/// store and to no Tokio runtime.
#[cfg(feature = "goruntime-trial")]
fn on_worker(
    store: Option<GroupProperties>,
    task: impl Future<Output = ()> + Send + 'static,
) -> impl Future<Output = ()> + Send + 'static {
    let mut task = Box::pin(task);
    std::future::poll_fn(move |cx| {
        thread_group::change_properties(&store);
        set_thread_timers(|due| Box::pin(proc::WorkerSleep::until(due)));
        task.as_mut().poll(cx)
    })
}

/// Runs a read of a client's batch: beside its connection if that is a
/// goroutine, and else at once.
pub(crate) fn start_read(read: impl Future<Output = ()> + Send + 'static) {
    #[cfg(feature = "goruntime-trial")]
    if goroutine::is_current() {
        count_one("goroutine", "batched_read");
        let read = watch(Work::Network, tikv_util::init_task_local(read));
        goroutine::start_request(on_worker(thread_group::current_properties(), read));
        return;
    }
    poll_future_notify(read);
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
            debug!("connection closed"; "err" => %e);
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
                error!("accept failed"; "err" => %err);
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            }
        };
        if let Err(err) = socket.set_nodelay(true) {
            warn!("can't set TCP_NODELAY"; "peer" => %peer, "err" => %err);
            continue;
        }
        let tls = listener.tls.clone();
        let reads = Reads {
            storage: Mutex::new(storage.clone()),
            admission: listener.admission.clone(),
            peer: peer_name(peer),
            extra: Mutex::new(extra.clone()),
            listener: pool.name(),
            cfg: listener.cfg.clone(),
            forwarder: listener.forwarder.clone(),
            refused: None,
        };
        #[cfg(feature = "goruntime-trial")]
        if pool.go {
            pool.start_client(async move {
                match socket.into_std().and_then(proc::TcpStream::from_std) {
                    Ok(socket) => admit(socket, tls, reads).await,
                    Err(err) => error!("socket registration failed"; "err" => %err),
                }
            });
            continue;
        }
        pool.start_client(admit(socket, tls, reads));
    }
}

/// What runs on the shared threads.
struct Plan {
    workers: usize,
    /// Sockets, and whether the goroutine pool serves them.
    listeners: Vec<(std::net::TcpListener, bool)>,
    /// Where each part of a request's path runs. `None` is a pool of its own.
    /// In the order they start; they return in the opposite order.
    parts: [(&'static str, Option<bool>); 5],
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
            #[cfg(feature = "goruntime-trial")]
            let go = std::env::var("CSE_SHARED_RUNTIME").is_ok_and(|name| name == "goruntime");
            #[cfg(not(feature = "goruntime-trial"))]
            let go = false;
            let addr = cfg.addr.parse().map_err(io::Error::other)?;
            return Ok(Some(Self {
                workers: cfg.shared_worker_count,
                listeners: vec![(bind(addr)?, go)],
                parts: PARTS.map(|(part, _)| (part, Some(go))),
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
            .filter(|v| (1024..65535).contains(v))
            .ok_or_else(|| invalid("CSE_READ_TRIAL_PORT must be 1024..=65534"))?;
        let workers = var("CSE_READ_TRIAL_THREADS").unwrap_or_else(|_| "2".into());
        let workers = workers.parse().ok().filter(|v| *v > 0);
        let workers = workers.ok_or_else(|| invalid("CSE_READ_TRIAL_THREADS must be positive"))?;
        let pool = var("CSE_READ_TRIAL_POOL").unwrap_or_else(|_| "both".into());
        let (use_tokio, use_go) = match pool.as_str() {
            "both" => (true, true),
            "tokio" => (true, false),
            "goruntime" => (false, true),
            _ => {
                return Err(invalid(
                    "CSE_READ_TRIAL_POOL must be both, tokio or goruntime",
                ));
            }
        };
        // Which pool takes the rest of a request's path, if any. The other
        // switches move a single part, or keep it on its own threads.
        let path = var("CSE_PATH_TRIAL");
        let mover = |name: &str| match var(name).or(path.clone()).as_deref() {
            Err(_) | Ok("off") => Ok(None),
            Ok("tokio") if use_tokio => Ok(Some(false)),
            Ok("goruntime") if use_go => Ok(Some(true)),
            Ok(_) => Err(invalid(format!(
                "{name} must name a running pool, tokio or goruntime, or be off"
            ))),
        };
        let mut parts = PARTS.map(|(part, _)| (part, None));
        for ((_, to), (_, name)) in parts.iter_mut().zip(PARTS) {
            *to = mover(name)?;
        }
        let mut listeners = vec![];
        for (wanted, port, go) in [(use_tokio, port, false), (use_go, port + 1, true)] {
            if wanted {
                listeners.push((bind(([127, 0, 0, 1], port).into())?, go));
            }
        }
        Ok(Some(Self {
            workers,
            listeners,
            parts,
            defer_reads: var_os("CSE_DEFER_READS_TRIAL").is_some()
                || mover("CSE_PATH_TRIAL")?.is_some(),
        }))
    }
}

/// Owns the shared threads. Their tasks end before the engine stops.
pub(crate) struct SharedWorkers {
    addr: Option<SocketAddr>,
    start: Option<oneshot::Sender<()>>,
    stop: Option<oneshot::Sender<()>>,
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
        // Reserves the ports before the store is published as ready.
        let Some(plan) = Plan::new(cfg)? else {
            return Ok(None);
        };
        let Plan {
            workers,
            listeners: sockets,
            parts,
            defer_reads,
        } = plan;
        let addr = match cfg.shared_worker_count {
            0 => None,
            _ => Some(sockets[0].0.local_addr()?),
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
        let (start, ready) = oneshot::channel();
        let (stop, exit) = oneshot::channel();
        let store = thread_group::current_properties();
        let thread = thread::Builder::new()
            .name("shared-control".into())
            .spawn_wrapper(move || {
                if ready.blocking_recv().is_err() {
                    return;
                }
                thread_group::set_properties(store.clone());
                #[cfg(feature = "goruntime-trial")]
                if sockets.iter().any(|(_, go)| *go) {
                    proc::set_gomaxprocs(workers);
                }
                // The goroutine pool alone needs Tokio only to accept sockets
                // and supply runtime context, which this thread can do.
                let mut rt = if sockets.iter().any(|(_, go)| !go) {
                    worker_threads(workers)
                } else {
                    Builder::new_current_thread()
                };
                let props = store.clone();
                let enter = move || thread_group::set_properties(props.clone());
                rt.with_sys_and_custom_hooks(enter, || {});
                let rt = rt.enable_all().build().unwrap();
                // The goroutine pool has a monitor thread that does this.
                let _watch = sockets
                    .iter()
                    .any(|(_, go)| !go)
                    .then(|| keep_watching(rt.handle().clone()));
                rt.block_on(async move {
                    let (cancel, shutdown) = watch::channel(false);
                    let worker = |go| Worker {
                        go,
                        store: store.clone(),
                        handle: Handle::current(),
                        stop: shutdown.clone(),
                    };
                    let mut listeners = vec![];
                    for (socket, go) in sockets {
                        let worker = worker(go);
                        let dialer = Dialer::new(worker.clone(), Work::Forward, &security, &cfg);
                        let listener = Listener {
                            socket: TcpListener::from_std(socket).unwrap(),
                            worker,
                            tls: tls.clone(),
                            forwarder: Arc::new(Forwarder::new(dialer, home.clone(), &cfg)),
                            admission: admission.clone(),
                            cfg: cfg.clone(),
                        };
                        listeners.push(listen(listener, storage.clone(), extra.clone()));
                    }
                    info!("shared workers started"; "count" => workers);
                    if let Some(go) = parts.iter().find_map(|(_, to)| *to) {
                        worker(go).start_connection(Work::Network, watch_timers());
                    }
                    for (part, to) in parts {
                        if let Some(go) = to {
                            move_part(part, Some(worker(go)));
                        }
                    }
                    defer_local_reads(defer_reads);
                    tokio::select! {
                        _ = futures::future::join_all(listeners) => {},
                        _ = exit => {},
                    }
                    defer_local_reads(false);
                    for (part, _) in parts.iter().rev() {
                        move_part(part, None);
                    }
                    drop(shutdown);
                    cancel.send_replace(true);
                    cancel.closed().await;
                });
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
    use std::{
        net::UdpSocket,
        sync::atomic::{AtomicU32, Ordering},
    };

    use super::*;

    #[cfg(feature = "goruntime-trial")]
    #[test]
    fn test_only_connections_have_a_tokio_context() {
        use tikv_util::{poll_watch::in_request_task, task_timer::sleep_until};

        let rt = Builder::new_current_thread().enable_all().build().unwrap();
        let (_cancel, stop) = watch::channel(false);
        let worker = Worker {
            go: true,
            store: None,
            handle: rt.handle().clone(),
            stop,
        };
        let look = |done: std::sync::mpsc::Sender<_>| async move {
            // Nothing drives the Tokio runtime, so a Tokio timer would never fire.
            sleep_until(std::time::Instant::now() + WATCH_INTERVAL).await;
            done.send((in_request_task(), Handle::try_current().is_ok()))
                .unwrap();
        };
        let limit = std::time::Duration::from_secs(10);
        let (done, result) = std::sync::mpsc::channel();
        for work in [Work::Command, Work::RaftLoop] {
            worker.spawner(work)(Box::pin(look(done.clone())));
            assert_eq!(result.recv_timeout(limit).unwrap(), (true, false));
        }
        worker.start_connection(Work::Network, look(done));
        assert_eq!(result.recv_timeout(limit).unwrap(), (true, true));
    }

    #[test]
    fn test_busy_workers_look_for_messages() {
        const BUSY_TASKS: u32 = 4;
        let rt = worker_threads(1).enable_all().build().unwrap();
        let runs = Arc::new(AtomicU32::new(0));
        for _ in 0..BUSY_TASKS {
            let runs = runs.clone();
            // Always ready, like a long read.
            rt.spawn(futures::future::poll_fn::<(), _>(move |cx| {
                runs.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(std::time::Duration::from_micros(100));
                cx.waker().wake_by_ref();
                Poll::Pending
            }));
        }
        let receiver = UdpSocket::bind("127.0.0.1:0").unwrap();
        receiver.set_nonblocking(true).unwrap();
        let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
        sender.connect(receiver.local_addr().unwrap()).unwrap();
        let (seen, received) = std::sync::mpsc::channel();
        let runs_seen = runs.clone();
        rt.spawn(async move {
            let receiver = tokio::net::UdpSocket::from_std(receiver).unwrap();
            while receiver.recv(&mut [0]).await.is_ok() {
                seen.send(runs_seen.load(Ordering::SeqCst)).unwrap();
            }
        });
        // The new runtime may take longer to begin with the tasks.
        sender.send(&[1]).unwrap();
        received.recv().unwrap();
        let mut longest = 0;
        for _ in 0..50 {
            sender.send(&[1]).unwrap();
            let sent = runs.load(Ordering::SeqCst);
            longest = longest.max(received.recv().unwrap().saturating_sub(sent));
        }
        // The message's task then waits for its place among the others.
        let limit = EVENT_INTERVAL + 2 * BUSY_TASKS;
        assert!(longest <= limit, "noticed after {} runs", longest);
        rt.shutdown_background();
    }

    /// With [`keep_watching`], a message waits for a held worker only for a
    /// moment if another worker is idle.
    #[test]
    fn test_idle_worker_waits_for_messages_beside_held_ones() {
        use std::time::{Duration, Instant};

        const HOLD: Duration = Duration::from_millis(200);
        for held in 1..=3 {
            let rt = worker_threads(4).enable_all().build().unwrap();
            let _watch = keep_watching(rt.handle().clone());
            let receiver = UdpSocket::bind("127.0.0.1:0").unwrap();
            receiver.set_nonblocking(true).unwrap();
            let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
            sender.connect(receiver.local_addr().unwrap()).unwrap();
            let (seen, received) = std::sync::mpsc::channel();
            rt.spawn(async move {
                let receiver = tokio::net::UdpSocket::from_std(receiver).unwrap();
                while receiver.recv(&mut [0]).await.is_ok() {
                    seen.send(()).unwrap();
                }
            });
            let mut late = 0;
            for _ in 0..5 {
                // The worker that waits for messages goes to sleep last, so it is
                // the first one to be woken for a task.
                std::thread::sleep(Duration::from_millis(20));
                sender.send(&[1]).unwrap();
                received.recv().unwrap();
                std::thread::sleep(Duration::from_millis(5));

                let (holding, holds) = std::sync::mpsc::channel();
                for _ in 0..held {
                    let holding = holding.clone();
                    rt.spawn(async move {
                        holding.send(()).unwrap();
                        std::thread::sleep(HOLD);
                    });
                }
                (0..held).for_each(|_| holds.recv().unwrap());
                let sent = Instant::now();
                sender.send(&[1]).unwrap();
                received.recv().unwrap();
                late += usize::from(sent.elapsed() > HOLD / 4);
                std::thread::sleep(HOLD);
            }
            // A slow machine may delay one.
            assert!(late <= 1, "{} of 5 late, {} workers held", late, held);
            rt.shutdown_background();
        }
    }

    #[test]
    fn test_held_worker_does_not_hide_messages() {
        use std::time::{Duration, Instant};

        const HOLD: Duration = Duration::from_secs(1);
        let rt = worker_threads(2).enable_all().build().unwrap();
        let _watch = keep_watching(rt.handle().clone());
        let pair = || {
            let receiver = UdpSocket::bind("127.0.0.1:0").unwrap();
            receiver.set_nonblocking(true).unwrap();
            let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
            sender.connect(receiver.local_addr().unwrap()).unwrap();
            (sender, receiver)
        };
        let (hold, held) = pair();
        let (sender, receiver) = pair();
        let (holding, holds) = std::sync::mpsc::channel();
        rt.spawn(async move {
            let held = tokio::net::UdpSocket::from_std(held).unwrap();
            while held.recv(&mut [0]).await.is_ok() {
                holding.send(()).unwrap();
                std::thread::sleep(HOLD);
            }
        });
        let (seen, received) = std::sync::mpsc::channel();
        rt.spawn(async move {
            let receiver = tokio::net::UdpSocket::from_std(receiver).unwrap();
            while receiver.recv(&mut [0]).await.is_ok() {
                seen.send(()).unwrap();
            }
        });
        for _ in 0..3 {
            // Both workers sleep, one of them for network messages.
            std::thread::sleep(Duration::from_millis(50));
            hold.send(&[1]).unwrap();
            holds.recv().unwrap();
            let sent = Instant::now();
            sender.send(&[1]).unwrap();
            received.recv().unwrap();
            let noticed = sent.elapsed();
            assert!(noticed < HOLD / 2, "noticed after {:?}", noticed);
            std::thread::sleep(HOLD);
        }
        rt.shutdown_background();
    }
}
