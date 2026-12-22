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

//! Local-only comparison of reads and BatchCommands on two HTTP/2 executors.
//! The normal grpcio listener remains responsible for cluster setup and other
//! TiKV work.

use std::{
    convert::Infallible,
    future::{Future, poll_fn},
    io,
    marker::PhantomData,
    net::IpAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
    thread,
};

use api_version::KvFormat;
use bytes::{Buf, BufMut};
use futures::{Stream, future::BoxFuture};
use hyper::{Body, Request, Response, rt::Executor, server::conn::Http, service::service_fn};
use kvproto::{
    kvrpcpb::{
        BatchGetRequest, BatchGetResponse, GetRequest, GetResponse, MvccGetByKeyRequest,
        MvccGetByKeyResponse, SplitRegionRequest, SplitRegionResponse, StoreSafeTsRequest,
        StoreSafeTsResponse,
    },
    tikvpb::{BatchCommandsRequest, BatchCommandsResponse},
};
use protobuf::Message;
use tidb_goruntime::proc;
use tikv::{
    server::{config::TxnProtocolAdmissionConfig, metrics::GRPC_MSG_HISTOGRAM_STATIC},
    storage::{Storage, lock_manager::LockManager},
};
use tikv_util::{sys::thread::StdThreadBuildWrapper, time::Instant};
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
    ThreadLoadPool, WakePolicy, batch_commands_request, future_batch_get, future_get,
    future_mvcc_get_by_key, handle_batch_commands_request, handle_measures_for_batch_commands,
    unbounded,
};
use crate::RaftKv;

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
struct Extras {
    copr: Endpoint<RaftKv>,
    enable: bool,
    store: u64,
    health: HealthController,
    seq: Arc<std::sync::atomic::AtomicU64>,
    interval: Option<std::time::Duration>,
    load: Arc<ThreadLoadPool>,
    split_region: Arc<SplitRegionFn>,
}

type SplitRegionFn = dyn Fn(SplitRegionRequest, String) -> BoxFuture<'static, Result<SplitRegionResponse, Status>>
    + Send
    + Sync;

struct Batch<L: LockManager, F: KvFormat>(Arc<Reads<L, F>>);

impl<L: LockManager, F: KvFormat> tonic::server::StreamingService<BatchCommandsRequest>
    for Batch<L, F>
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

// Minimal gRPC health-check service. The TiDB client-go region cache probes
// `/grpc.health.v1.Health/Check` on each store address; returning UNIMPLEMENTED
// makes it mark every store unreachable and fail bootstrap with
// "Region is unavailable". Reply SERVING with a two-byte protobuf payload.
struct HealthCodec;
struct HealthReq;
struct HealthResp;

impl Codec for HealthCodec {
    type Encode = HealthResp;
    type Decode = HealthReq;
    type Encoder = HealthCodec;
    type Decoder = HealthCodec;

    fn encoder(&mut self) -> Self::Encoder {
        HealthCodec
    }

    fn decoder(&mut self) -> Self::Decoder {
        HealthCodec
    }
}

impl Encoder for HealthCodec {
    type Item = HealthResp;
    type Error = Status;

    fn encode(&mut self, _msg: HealthResp, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        // HealthCheckResponse { status: SERVING (1) } => field 1 varint 1.
        dst.put_slice(&[0x08, 0x01]);
        Ok(())
    }
}

impl Decoder for HealthCodec {
    type Item = HealthReq;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<HealthReq>, Status> {
        let _ = src.copy_to_bytes(src.remaining());
        Ok(Some(HealthReq))
    }
}

struct SplitUnary<L: LockManager, F: KvFormat>(Arc<Reads<L, F>>);

impl<L: LockManager, F: KvFormat> UnaryService<SplitRegionRequest> for SplitUnary<L, F> {
    type Response = SplitRegionResponse;
    type Future = BoxFuture<'static, Result<tonic::Response<SplitRegionResponse>, Status>>;

    fn call(&mut self, req: tonic::Request<SplitRegionRequest>) -> Self::Future {
        let f = {
            let extra = self.0.extra.lock().unwrap();
            let split_region = extra.split_region.clone();
            split_region.as_ref()(req.into_inner(), self.0.peer.clone())
        };
        Box::pin(async move { f.await.map(tonic::Response::new) })
    }
}

struct HealthUnary;

impl UnaryService<HealthReq> for HealthUnary {
    type Response = HealthResp;
    type Future = BoxFuture<'static, Result<tonic::Response<HealthResp>, Status>>;

    fn call(&mut self, _req: tonic::Request<HealthReq>) -> Self::Future {
        Box::pin(async { Ok(tonic::Response::new(HealthResp)) })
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

struct Reads<L: LockManager, F: KvFormat> {
    storage: Mutex<Storage<RaftKv, L, F>>,
    admission: TxnProtocolAdmissionConfig,
    peer: String,
    extra: Mutex<Extras>,
    listener: &'static str,
}

struct Unary<L: LockManager, F: KvFormat>(Arc<Reads<L, F>>);

macro_rules! read_method {
    ($input:ident, $output:ident, $method:ident, $metric:ident, $detail:ident) => {
        impl<L: LockManager, F: KvFormat> UnaryService<$input> for Unary<L, F> {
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
impl<L: LockManager, F: KvFormat> UnaryService<StoreSafeTsRequest> for Unary<L, F> {
    type Response = StoreSafeTsResponse;
    type Future = BoxFuture<'static, Result<tonic::Response<Self::Response>, Status>>;
    fn call(&mut self, _req: tonic::Request<StoreSafeTsRequest>) -> Self::Future {
        Box::pin(async { Ok(tonic::Response::new(StoreSafeTsResponse::default())) })
    }
}

read_method!(
    BatchGetRequest,
    BatchGetResponse,
    future_batch_get,
    kv_batch_get,
    no_time_detail
);

async fn dispatch<L: LockManager, F: KvFormat>(
    req: Request<Body>,
    reads: Arc<Reads<L, F>>,
) -> Result<Response<BoxBody>, Infallible> {
    let reply = match req.uri().path() {
        "/grpc.health.v1.Health/Check" => {
            Grpc::new(HealthCodec).unary(HealthUnary, req).await
        }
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
        "/tikvpb.Tikv/SplitRegion" => {
            Grpc::new(Wire::<SplitRegionRequest, SplitRegionResponse>(PhantomData))
                .unary(SplitUnary(reads), req)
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

async fn serve<L: LockManager, F: KvFormat, IO: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    stream: IO,
    pool: Worker,
    reads: Arc<Reads<L, F>>,
) {
    let mut server = Http::new().with_executor(pool);
    server.http2_only(true);
    let service = service_fn(move |req| dispatch(req, Arc::clone(&reads)));
    if let Err(e) = server.serve_connection(stream, service).await {
        eprintln!("trial connection closed: {e}");
    }
}

async fn listen<L: LockManager, F: KvFormat>(
    listener: TcpListener,
    pool: Worker,
    storage: Storage<RaftKv, L, F>,
    extra: Extras,
    admission: TxnProtocolAdmissionConfig,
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

impl Trial {
    pub(crate) fn prepare<T: super::RaftStoreRouter + 'static, L: LockManager, F: KvFormat>(
        service: &super::Service<T, L, F>,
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
        // Reserve both ports before publishing the store as ready.
        let host = trial_bind_host()?;
        let bind = |port| -> io::Result<_> {
            let listener = std::net::TcpListener::bind((host, port))?;
            listener.set_nonblocking(true)?;
            Ok(listener)
        };
        let control = bind(port)?;
        let trial = bind(port + 1)?;
        let storage = service.storage.clone();
        let admission = service.txn_protocol_admission.clone();
        // RaftStoreRouter is Send + Clone but not necessarily Sync; keep the
        // router behind a mutex so the callback object can stay Send + Sync.
        let ch = Arc::new(Mutex::new(service.ch.clone()));
        let split_region: Arc<SplitRegionFn> = Arc::new(move |req, peer| {
            let fut = {
                let guard = ch.lock().unwrap();
                super::split_region_future(&*guard, req, peer)
            };
            Box::pin(async move { fut.await.map_err(|e| Status::internal(format!("split region: {e:?}"))) })
        });
        let extra = Extras {
            copr: service.copr.clone(),
            enable: service.enable_req_batch,
            store: service.store_id,
            health: service.health_controller.clone(),
            seq: service.health_feedback_seq.clone(),
            interval: service.health_feedback_interval,
            load: service.grpc_thread_load.clone(),
            split_region,
        };
        let (start, ready) = oneshot::channel();
        let (stop, exit) = oneshot::channel();
        let thread = thread::Builder::new()
            .name("trial-control".into())
            .spawn_wrapper(move || {
                if ready.blocking_recv().is_err() {
                    return;
                }
                proc::set_gomaxprocs(workers);
                let rt = Builder::new_multi_thread()
                    .worker_threads(workers)
                    .thread_name("trial-tokio")
                    .enable_all()
                    .build()
                    .unwrap();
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
                    let a = TcpListener::from_std(control).unwrap();
                    let b = TcpListener::from_std(trial).unwrap();
                    eprintln!("trial listening {host}:{port} {workers}");
                    tokio::select! {
                        () = listen(a,tokio,storage.clone(),extra.clone(),admission.clone()) => {},
                        () = listen(b,go,storage,extra,admission) => {},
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
