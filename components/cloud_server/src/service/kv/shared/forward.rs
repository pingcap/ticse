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

//! Passes a request to the store named by its metadata, for a client that
//! can't reach that store itself. Also passes the methods that this listener
//! doesn't have to the same store's grpcio server.
//!
//! The request and its response pass through as they are, so this needs no
//! code for each method.

use std::{
    collections::HashMap,
    future::poll_fn,
    io,
    net::{Ipv4Addr, TcpListener, TcpStream},
    os::fd::IntoRawFd,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use http_body_util::BodyExt;
use http1::{
    Request, Response, Uri,
    header::{CONTENT_TYPE, HeaderName, HeaderValue, TE},
};
use hyper1::client::conn::http2::SendRequest;
use prometheus::{
    IntCounter, IntCounterVec, IntGauge, IntGaugeVec, register_int_counter_vec,
    register_int_gauge_vec,
};
use tikv::server::{
    Config, FORWARD_METADATA_KEY, KEYSPACE_ID_METADATA_KEY, metrics::GRPC_PROXY_MSG_COUNTER_VEC,
};
use tikv_util::{rpc_peer::CLIENT_PEER_METADATA_KEY, task_timer::timeout};
use tonic::{Status, body::BoxBody};

use super::{compress::RequestBody, dial::Dialer};

lazy_static::lazy_static! {
    static ref REQUESTS: IntCounterVec = register_int_counter_vec!(
        "tikv_shared_worker_forward_total",
        "Requests that the shared workers' listener passed on, by who answers them",
        &["type", "to"]
    )
    .unwrap();
    static ref BYTES: IntCounterVec = register_int_counter_vec!(
        "tikv_shared_worker_forward_bytes_total",
        "Bytes of requests and responses that passed through the shared workers' listener",
        &["type", "to", "direction"]
    )
    .unwrap();
    static ref UNREAD: IntGaugeVec = register_int_gauge_vec!(
        "tikv_shared_worker_forward_unread",
        "Requests and responses whose reader has not asked for more. Each one holds at most \
        server.grpc-stream-initial-window-size bytes in the shared workers' listener",
        &["direction"]
    )
    .unwrap();
}

/// How long a request waits for a connection.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// The methods that can be forwarded, with their names in metrics. The other
/// methods are answered by the store that receives them.
fn metric_name(path: &str) -> Option<&'static str> {
    Some(match path.strip_prefix("/tikvpb.Tikv/")? {
        "BatchCommands" => "batch_commands",
        "Coprocessor" => "coprocessor",
        "KvBatchGet" => "kv_batch_get",
        "KvBatchRollback" => "kv_batch_rollback",
        "KvCheckSecondaryLocks" => "kv_check_secondary_locks",
        "KvCheckTxnStatus" => "kv_check_txn_status",
        "KvCleanup" => "kv_cleanup",
        "KvCommit" => "kv_commit",
        "KvDeleteRange" => "kv_delete_range",
        "KvGet" => "kv_get",
        "KvPessimisticLock" => "kv_pessimistic_lock",
        "KVPessimisticRollback" => "kv_pessimistic_rollback",
        "KvPrewrite" => "kv_prewrite",
        "KvResolveLock" => "kv_resolve_lock",
        "KvScan" => "kv_scan",
        "KvScanLock" => "kv_scan_lock",
        "KvTxnHeartBeat" => "kv_txn_heart_beat",
        "MvccGetByKey" => "mvcc_get_by_key",
        "MvccGetByStartTs" => "mvcc_get_by_start_ts",
        "ReadIndex" => "read_index",
        "SplitRegion" => "split_region",
        _ => return None,
    })
}

/// Names a request in metrics. The client chooses the path, so an unknown one
/// gets no name of its own.
fn type_name(path: &str) -> &'static str {
    metric_name(path).unwrap_or_else(|| match path.split('/').nth(1) {
        Some("tikvpb.Tikv") => "tikv_other",
        Some("cdcpb.ChangeData") => "cdc",
        Some("import_sstpb.ImportSST") => "import",
        Some("backup.Backup") => "backup",
        Some("deadlock.Deadlock") => "deadlock",
        Some("diagnosticspb.Diagnostics") => "diagnostics",
        Some("resource_usage_agent.ResourceMeteringPubSub") => "resource_metering",
        _ => "other",
    })
}

/// The store's own grpcio server, for methods that only it has.
#[derive(Clone)]
pub(crate) enum Home {
    /// It listens at this address.
    #[cfg_attr(not(feature = "goruntime-trial"), allow(dead_code))]
    Address(String),
    /// It has no address, and only this process can connect to it.
    Inside(Arc<Mutex<Option<grpcio::Server>>>),
}

impl Home {
    async fn connect(&self, dialer: &Dialer) -> io::Result<SendRequest<Counted<RequestBody>>> {
        let server = match self {
            Home::Address(addr) => return dialer.connect(addr).await,
            Home::Inside(server) => server,
        };
        let (here, there) = socket_pair()?;
        there.set_nonblocking(true)?;
        {
            let server = server.lock().unwrap();
            let server = server.as_ref().ok_or(io::ErrorKind::NotConnected)?;
            // SAFETY: the socket is connected, and nothing else has it.
            unsafe { server.add_insecure_channel_from_fd(there.into_raw_fd()) };
        }
        dialer.connect_inside(here).await
    }
}

/// Connects two sockets of this process. They are TCP because the scheduler
/// has no other ones.
fn socket_pair() -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let here = TcpStream::connect(listener.local_addr()?)?;
    loop {
        // Another process may have connected first.
        let (there, peer) = listener.accept()?;
        if peer == here.local_addr()? {
            there.set_nodelay(true)?;
            return Ok((here, there));
        }
    }
}

/// Whether a header belongs to the request itself. The others are for this
/// store, above all the one that names the target.
fn passes(name: &HeaderName) -> bool {
    name == CONTENT_TYPE
        || name == TE
        || name.as_str().starts_with("grpc-")
        || name == KEYSPACE_ID_METADATA_KEY
}

/// Holds a connection, or the turn to open it.
type Link = Arc<tokio::sync::Mutex<Option<SendRequest<Counted<RequestBody>>>>>;

#[derive(Default)]
struct Links {
    links: Vec<Link>,
    next: usize,
}

impl Links {
    /// Takes turns, and adds a link until there are `max`.
    fn pick(&mut self, max: usize) -> Link {
        if self.next == self.links.len() && self.next < max {
            self.links.push(Link::default());
        } else if self.next == self.links.len() {
            self.next = 0;
        }
        self.next += 1;
        self.links[self.next - 1].clone()
    }
}

/// Whether a body waits for its reader.
struct Unread {
    count: IntGauge,
    counted: bool,
}

impl Unread {
    fn set(&mut self, unread: bool) {
        match (self.counted, unread) {
            (false, true) => self.count.inc(),
            (true, false) => self.count.dec(),
            _ => {}
        }
        self.counted = unread;
    }
}

impl Drop for Unread {
    fn drop(&mut self) {
        self.set(false);
    }
}

/// A body that counts its bytes, and itself while nobody reads it.
#[pin_project::pin_project]
pub(crate) struct Counted<B> {
    #[pin]
    body: B,
    bytes: IntCounter,
    unread: Unread,
}

impl<B> Counted<B> {
    fn new(body: B, bytes: IntCounter, unread: IntGauge) -> Self {
        let mut unread = Unread {
            count: unread,
            counted: false,
        };
        unread.set(true);
        Self {
            body,
            bytes,
            unread,
        }
    }
}

impl<B: Body<Data = Bytes>> Body for Counted<B> {
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, B::Error>>> {
        let this = self.project();
        let frame = this.body.poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &frame {
            if let Some(data) = frame.data_ref() {
                this.bytes.inc_by(data.len() as u64);
            }
        }
        // Nothing is left in it while it is pending or after its end.
        this.unread.set(matches!(frame, Poll::Ready(Some(Ok(_)))));
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

/// Forwards the requests of one listener.
pub(super) struct Forwarder {
    dialer: Dialer,
    max_connections: usize,
    home: Home,
    /// Links to other stores by address, and the ones to `home` under "".
    stores: Mutex<HashMap<String, Links>>,
}

impl Forwarder {
    pub(super) fn new(dialer: Dialer, home: Home, cfg: &Config) -> Self {
        Self {
            dialer,
            max_connections: cfg.forward_max_connections_per_address,
            home,
            stores: Mutex::default(),
        }
    }

    /// Forwards a request that names another store. Gives the request back if
    /// this store is to answer it.
    pub(super) async fn forward(
        &self,
        mut req: Request<RequestBody>,
    ) -> Result<Response<BoxBody>, Request<RequestBody>> {
        let target = match req.headers().get(FORWARD_METADATA_KEY).map(|v| v.to_str()) {
            Some(Ok(target)) if !target.is_empty() => target.to_owned(),
            _ => return Err(req),
        };
        let Some(name) = metric_name(req.uri().path()) else {
            return Err(req);
        };
        let headers = std::mem::take(req.headers_mut());
        *req.headers_mut() = headers
            .iter()
            .filter(|(name, _)| passes(name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        let reply = self.send(Some(&target), req).await;
        GRPC_PROXY_MSG_COUNTER_VEC
            .with_label_values(&[name, if reply.is_ok() { "success" } else { "fail" }])
            .inc();
        Ok(reply.unwrap_or_else(|e| {
            debug!("forward kv rpc failed"; "request" => name, "target" => &target, "err" => %e);
            unavailable(&target, e)
        }))
    }

    /// Lets the store's grpcio server answer a request of this client.
    pub(super) async fn send_home(
        &self,
        mut req: Request<RequestBody>,
        peer: &str,
    ) -> Response<BoxBody> {
        let headers = req.headers_mut();
        headers.remove(FORWARD_METADATA_KEY);
        // Replaces what the client may claim.
        match HeaderValue::from_str(peer) {
            Ok(peer) => headers.insert(CLIENT_PEER_METADATA_KEY, peer),
            Err(_) => headers.remove(CLIENT_PEER_METADATA_KEY),
        };
        self.send(None, req)
            .await
            .unwrap_or_else(|e| unavailable("this store's other services", e))
    }

    /// Sends a request to another store, or to `home`.
    async fn send(
        &self,
        target: Option<&str>,
        req: Request<RequestBody>,
    ) -> io::Result<Response<BoxBody>> {
        let to = if target.is_some() { "store" } else { "home" };
        let kind = type_name(req.uri().path());
        REQUESTS.with_label_values(&[kind, to]).inc();
        let received = BYTES.with_label_values(&[kind, to, "request"]);
        let sent = BYTES.with_label_values(&[kind, to, "response"]);
        let unread = |direction| UNREAD.with_label_values(&[direction]);

        let path = req.uri().path_and_query().map_or("/", |path| path.as_str());
        let uri = match target {
            Some(target) => Uri::builder()
                .scheme(self.dialer.scheme())
                .authority(target),
            None => Uri::builder().scheme("http").authority("localhost"),
        };
        let uri = uri.path_and_query(path).build().map_err(io::Error::other)?;
        let (mut head, body) = req.into_parts();
        head.uri = uri;
        let req = Request::from_parts(head, Counted::new(body, received, unread("request")));

        let link = {
            let mut stores = self.stores.lock().unwrap();
            let links = stores
                .entry(target.unwrap_or_default().to_owned())
                .or_default();
            links.pick(self.max_connections)
        };
        let connect = async {
            let mut link = link.lock().await;
            if let Some(requests) = &mut *link {
                if poll_fn(|cx| requests.poll_ready(cx)).await.is_ok() {
                    return Ok(link);
                }
            }
            *link = None;
            *link = Some(match target {
                Some(target) => self.dialer.connect(target).await?,
                None => self.home.connect(&self.dialer).await?,
            });
            Ok::<_, io::Error>(link)
        };
        let reply = timeout(CONNECT_TIMEOUT, connect)
            .await??
            .as_mut()
            .unwrap()
            .send_request(req);
        let reply = reply.await.map_err(io::Error::other)?;
        Ok(reply.map(|body| {
            Counted::new(body, sent, unread("response"))
                .map_err(|e| Status::from_error(Box::new(e)))
                .boxed_unsync()
        }))
    }
}

fn unavailable(target: &str, err: io::Error) -> Response<BoxBody> {
    Status::unavailable(format!("can't forward to {target}: {err}")).into_http()
}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, sync::mpsc, time::Instant};

    use futures::{SinkExt, StreamExt, TryFutureExt, executor::block_on};
    use grpcio::{
        CallOption, ChannelBuilder, ClientStreamingSink, DuplexSink, EnvBuilder, MetadataBuilder,
        RequestStream, RpcContext, RpcStatusCode, ServerBuilder, ServerStreamingSink, UnarySink,
        WriteFlags,
    };
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper1::{server::conn::http2, service::service_fn};
    use kvproto::{
        coprocessor::{Request as CoprRequest, Response as CoprResponse},
        kvrpcpb::{RawGetRequest, RawGetResponse},
        raft_serverpb::Done,
        tikvpb::{
            BatchCommandsRequest, BatchCommandsResponse, BatchRaftMessage, Tikv, TikvClient,
            create_tikv,
        },
    };
    use security::SecurityManager;
    use tikv_util::{poll_watch::Work, rpc_peer::client_peer};
    use tokio::sync::watch;

    use super::*;
    use crate::service::shared::{Worker, configure, configure_workers};

    const PEER: &str = "ipv4:192.0.2.1:7";

    /// How long the server holds a request that it doesn't read.
    const UNREAD_TIME: Duration = Duration::from_secs(20);

    /// Tells the test what reaches the grpcio server.
    #[derive(Clone)]
    struct Service {
        /// How a call without an answer ended.
        ended: mpsc::Sender<&'static str>,
    }

    impl Tikv for Service {
        /// Returns the key and the client's name, or without a key waits for
        /// the deadline.
        fn raw_get(
            &mut self,
            ctx: RpcContext<'_>,
            mut req: RawGetRequest,
            sink: UnarySink<RawGetResponse>,
        ) {
            let mut resp = RawGetResponse::default();
            resp.set_error(client_peer(&ctx));
            if !req.get_key().is_empty() {
                resp.set_value(req.take_key());
                return ctx.spawn(sink.success(resp).unwrap_or_else(|_| ()));
            }
            let (deadline, ended) = (ctx.deadline(), self.ended.clone());
            std::thread::spawn(move || {
                let begin = Instant::now();
                while !deadline.exceeded() {
                    if begin.elapsed() > Duration::from_secs(20) {
                        return ended.send("no deadline").unwrap();
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                ended.send("deadline").unwrap();
                // A dropped call ends as cancelled, if the client hears of that
                // before its own timer ends.
                std::thread::sleep(Duration::from_secs(1));
                drop(sink);
            });
        }

        /// Answers each message until the client is gone.
        fn batch_commands(
            &mut self,
            ctx: RpcContext<'_>,
            mut requests: RequestStream<BatchCommandsRequest>,
            mut sink: DuplexSink<BatchCommandsResponse>,
        ) {
            let ended = self.ended.clone();
            ctx.spawn(async move {
                let end = loop {
                    match requests.next().await {
                        Some(Ok(_)) => {}
                        Some(Err(_)) => break "cancelled",
                        None => break "closed",
                    }
                    let resp = (BatchCommandsResponse::default(), WriteFlags::default());
                    if sink.send(resp).await.is_err() {
                        break "cancelled";
                    }
                };
                // The server learns of a cancellation as an early end, or here.
                let end = if end == "closed" && sink.close().await.is_err() {
                    "cancelled"
                } else {
                    end
                };
                ended.send(end).unwrap();
            });
        }

        /// Answers without an end, as fast as the client reads.
        fn coprocessor_stream(
            &mut self,
            ctx: RpcContext<'_>,
            _: CoprRequest,
            mut sink: ServerStreamingSink<CoprResponse>,
        ) {
            ctx.spawn(async move {
                let mut resp = CoprResponse::default();
                resp.set_data(vec![7; 256 << 10]);
                let sent = |resp: &CoprResponse| (resp.clone(), WriteFlags::default());
                while sink.send(sent(&resp)).await.is_ok() {}
            });
        }

        /// Reads nothing until the client is gone.
        fn batch_raft(
            &mut self,
            ctx: RpcContext<'_>,
            requests: RequestStream<BatchRaftMessage>,
            sink: ClientStreamingSink<Done>,
        ) {
            let ended = self.ended.clone();
            std::thread::spawn(move || {
                // The test's client ends within this time.
                let _ = ended.send("holding");
                std::thread::sleep(UNREAD_TIME);
                drop((requests, sink));
            });
            drop(ctx);
        }
    }

    /// Runs a client against a listener that has no methods of its own, in
    /// front of a grpcio server without an address.
    fn with_client(test: impl FnOnce(TikvClient, mpsc::Receiver<&'static str>)) {
        let (ended, ends) = mpsc::channel();
        let env = Arc::new(EnvBuilder::new().cq_count(1).build());
        let args = ChannelBuilder::new(env.clone())
            .max_receive_message_len(-1)
            .max_send_message_len(-1)
            .build_args();
        let mut server = ServerBuilder::new(env.clone())
            .channel_args(args)
            .register_service(create_tikv(Service { ended }))
            .build()
            .unwrap();
        server.start();
        let server = Arc::new(Mutex::new(Some(server)));

        let rt = tokio::runtime::Runtime::new().unwrap();
        configure_workers().unwrap();
        let (_stop, stopped) = watch::channel(false);
        let worker = Worker {
            store: None,
            stop: stopped,
        };
        let cfg = Config::default();
        let security = SecurityManager::new(&Default::default()).unwrap();
        let dialer = Dialer::new(worker, Work::Forward, &security, &cfg);
        let forwarder = Arc::new(Forwarder::new(dialer, Home::Inside(server.clone()), &cfg));
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        rt.spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let forwarder = forwarder.clone();
                let service = service_fn(move |req: Request<_>| {
                    let forwarder = forwarder.clone();
                    let req = req.map(RequestBody::Plain);
                    async move { Ok::<_, Infallible>(forwarder.send_home(req, PEER).await) }
                });
                let mut server = http2::Builder::new(TokioExecutor::new());
                configure(&mut server, &Config::default());
                tokio::spawn(server.serve_connection(TokioIo::new(socket), service));
            }
        });
        let channel = ChannelBuilder::new(env)
            .max_receive_message_len(-1)
            .max_send_message_len(-1)
            .connect(&addr);
        test(TikvClient::new(channel), ends);
        drop(rt);
        drop(server.lock().unwrap().take());
    }

    fn end(ends: &mpsc::Receiver<&'static str>) -> &'static str {
        ends.recv_timeout(Duration::from_secs(30)).unwrap()
    }

    #[test]
    fn test_deadline_passes_through() {
        with_client(|tikv, ends| {
            let begin = Instant::now();
            let option = CallOption::default().timeout(Duration::from_secs(1));
            match tikv.raw_get_opt(&RawGetRequest::default(), option) {
                Err(grpcio::Error::RpcFailure(status)) => {
                    assert_eq!(status.code(), RpcStatusCode::DEADLINE_EXCEEDED)
                }
                other => panic!("{:?}", other),
            }
            assert_eq!(end(&ends), "deadline");
            assert!(begin.elapsed() < Duration::from_secs(10));
        });
    }

    #[test]
    fn test_cancellation_passes_through() {
        with_client(|tikv, ends| {
            for cancel in [true, false] {
                let (mut sender, mut receiver) = tikv.batch_commands().unwrap();
                for _ in 0..3 {
                    let req = (BatchCommandsRequest::default(), WriteFlags::default());
                    block_on(sender.send(req)).unwrap();
                    block_on(receiver.next()).unwrap().unwrap();
                }
                ends.recv_timeout(Duration::from_millis(200)).unwrap_err();
                if cancel {
                    receiver.cancel();
                    assert_eq!(end(&ends), "cancelled");
                } else {
                    block_on(sender.close()).unwrap();
                    assert!(block_on(receiver.next()).is_none());
                    assert_eq!(end(&ends), "closed");
                }
            }
        });
    }

    #[test]
    fn test_large_messages_pass_through() {
        with_client(|tikv, _ends| {
            // Beyond the default limit of both gRPC libraries, 4 MiB.
            let mut req = RawGetRequest::default();
            req.set_key((0..20 << 20).map(|i| (i % 251) as u8).collect());
            assert!(tikv.raw_get(&req).unwrap().get_value() == req.get_key());
        });
    }

    #[test]
    fn test_client_address_passes_through() {
        with_client(|tikv, _ends| {
            let mut req = RawGetRequest::default();
            req.set_key(b"key".to_vec());
            assert_eq!(tikv.raw_get(&req).unwrap().get_error(), PEER);
            // A client can't claim another address.
            let mut claim = MetadataBuilder::new();
            claim
                .add_str(CLIENT_PEER_METADATA_KEY, "ipv4:192.0.2.9:9")
                .unwrap();
            let option = CallOption::default().headers(claim.build());
            let resp = tikv.raw_get_opt(&req, option).unwrap();
            assert_eq!(resp.get_error(), PEER);
        });
    }

    /// Other calls on the same connections must have their answers in their
    /// usual time while `held` calls wait for a reader.
    fn check_others_answered(tikv: &TikvClient, direction: &str, held: usize) {
        let unread = UNREAD.with_label_values(&[direction]);
        let begin = Instant::now();
        while unread.get() < held as i64 {
            assert!(
                begin.elapsed() < Duration::from_secs(10),
                "{}",
                unread.get()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        // Lets the rest of the held calls' data arrive.
        std::thread::sleep(Duration::from_millis(500));
        let mut req = RawGetRequest::default();
        req.set_key(vec![b'k'; 64 << 10]);
        for _ in 0..4 * held {
            let option = CallOption::default().timeout(Duration::from_secs(5));
            let begin = Instant::now();
            let resp = tikv.raw_get_opt(&req, option).unwrap();
            assert!(resp.get_value() == req.get_key());
            assert!(
                begin.elapsed() < Duration::from_secs(1),
                "{:?}",
                begin.elapsed()
            );
        }
        assert!(unread.get() >= held as i64);
    }

    fn wait_all_read(direction: &str) {
        let begin = Instant::now();
        while UNREAD.with_label_values(&[direction]).get() > 0 {
            assert!(begin.elapsed() < Duration::from_secs(30));
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// A client that stops reading an answer holds only that answer back.
    #[test]
    fn test_unread_answers_hold_no_other_call() {
        with_client(|tikv, _ends| {
            // Two for each connection to the grpcio server: more than the window
            // of a call.
            let held = 2 * Config::default().forward_max_connections_per_address;
            let answers: Vec<_> = (0..held)
                .map(|_| tikv.coprocessor_stream(&Default::default()).unwrap())
                .collect();
            check_others_answered(&tikv, "response", held);
            drop(answers);
            wait_all_read("response");
        });
    }

    /// Neither does a request that the store doesn't read.
    #[test]
    fn test_unread_requests_hold_no_other_call() {
        with_client(|tikv, ends| {
            // More than the window of a call.
            let calls: Vec<_> = (0..2)
                .map(|_| {
                    let (mut sender, answer) = tikv.batch_raft().unwrap();
                    assert_eq!(end(&ends), "holding");
                    let sending = std::thread::spawn(move || {
                        let mut messages = BatchRaftMessage::default();
                        messages.mut_msgs().push(Default::default());
                        messages.mut_msgs()[0].set_extra_msg(Default::default());
                        messages.mut_msgs()[0].set_start_key(vec![7; 256 << 10]);
                        let sent = |m: &BatchRaftMessage| (m.clone(), WriteFlags::default());
                        while block_on(sender.send(sent(&messages))).is_ok() {}
                    });
                    (answer, sending)
                })
                .collect();
            check_others_answered(&tikv, "request", calls.len());
            for (answer, sending) in calls {
                drop(answer);
                sending.join().unwrap();
            }
            wait_all_read("request");
        });
    }

    #[test]
    fn test_links_take_turns() {
        let mut links = Links::default();
        let first: Vec<_> = (0..3).map(|_| links.pick(3)).collect();
        assert_eq!(links.links.len(), 3);
        for _ in 0..2 {
            for link in &first {
                assert!(Arc::ptr_eq(link, &links.pick(3)));
            }
        }
        assert_eq!(links.links.len(), 3);
    }

    #[test]
    fn test_headers_of_this_store_stay_here() {
        for (name, expected) in [
            ("content-type", true),
            ("te", true),
            ("grpc-timeout", true),
            ("grpc-encoding", true),
            ("tikv-keyspace-id", true),
            ("tikv-forwarded-host", false),
            ("user-agent", false),
            ("authorization", false),
        ] {
            assert_eq!(passes(&HeaderName::from_static(name)), expected, "{name}");
        }
    }

    #[test]
    fn test_metric_names_follow_the_methods() {
        assert_eq!(metric_name("/tikvpb.Tikv/KvGet"), Some("kv_get"));
        assert_eq!(metric_name("/tikvpb.Tikv/BatchRaft"), None);
        assert_eq!(metric_name("/grpc.health.v1.Health/Check"), None);
    }
}
