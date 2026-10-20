// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::{
    any::Any,
    cell::RefCell,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use cpu_time::ThreadTime;
use futures::{FutureExt, StreamExt, channel::mpsc, future::BoxFuture};
use grpcio::RpcContext as GrpcContext;
use kvproto::tikvpb::TikvClient;
use pin_project::pin_project;
use rand::{RngCore, thread_rng};
use tikv::{read_pool::ReadPoolHandle, server::Config};
use tikv_util::{
    config::{Tracker, VersionTrack},
    yatp_pool::{
        self, DefaultTicker, FuturePool, KeyspaceFairnessRecorder, KeyspaceMetrics,
        KeyspaceQueuePolicy, KeyspaceTaskObserver, TaskMetadata, YatpKeyspaceFairQueue,
        YatpPoolBuilder, create_keyspace_metrics,
    },
};
use tracker::TrackedFuture;
use yatp::{Remote, queue::Extras, task::future::TaskCell};

thread_local! {
    // Each worker handling fair RPCs owns one service, shared by all RPC
    // methods on that worker. Type erasure accommodates KvService's generics.
    static WORKER_SERVICE: RefCell<Option<Box<dyn Any>>> = const { RefCell::new(None) };
}

/// RPC CPU accounting on either independent workers or the read pool's queue.
pub(super) struct FairRpcPool {
    executor: FairRpcExecutor,
    queue: Arc<YatpKeyspaceFairQueue>,
    metrics: Arc<KeyspaceMetrics>,
    initialize_worker_service: Arc<dyn Fn() + Send + Sync>,
}

enum FairRpcExecutor {
    Independent(FuturePool),
    ReadPool(Remote<TaskCell>),
}

fn worker_service_initializer<S: Clone + Send + 'static>(
    service: &S,
) -> Arc<dyn Fn() + Send + Sync> {
    // Only first use on a worker clones the service; dispatch reuses its TLS.
    let service = Mutex::new(service.clone());
    Arc::new(move || {
        WORKER_SERVICE.with(|slot| {
            let mut slot = slot.borrow_mut();
            if slot.is_none() {
                *slot = Some(Box::new(service.lock().unwrap().clone()));
            }
        });
    })
}

impl FairRpcPool {
    /// Clone the service once per worker and release it when the worker stops.
    pub fn new<S: Clone + Send + 'static>(threads: usize, service: &S) -> Self {
        let threads = threads.max(1);
        let metrics = create_keyspace_metrics("grpc-fair");
        let initialize_worker_service = worker_service_initializer(service);
        let on_start = initialize_worker_service.clone();
        let (pool, queue) = YatpPoolBuilder::new(DefaultTicker)
            .name_prefix("grpc-fair")
            .thread_count(threads, threads, threads)
            .after_start(move || on_start())
            .before_stop(|| {
                WORKER_SERVICE.with(|slot| {
                    slot.borrow_mut().take();
                });
            })
            .keyspace_queue_policy(KeyspaceQueuePolicy::Fifo)
            .keyspace_metrics(Some(metrics.clone()))
            .build_keyspace_fair_pool(None);
        Self {
            executor: FairRpcExecutor::Independent(FuturePool::from_pool(
                pool,
                "grpc-fair",
                threads,
                usize::MAX,
            )),
            queue,
            metrics,
            initialize_worker_service,
        }
    }

    /// Share existing workers and virtual time without read-task admission.
    /// RPC decoding and response tasks must still progress when read admission
    /// is exhausted. They retain RPC CPU accounting and their normal multilevel
    /// scheduling, rather than receiving a fixed high-priority queue level.
    pub fn with_read_pool<S: Clone + Send + 'static>(
        read_pool: ReadPoolHandle,
        service: &S,
    ) -> Self {
        let ReadPoolHandle::Yatp {
            remote,
            keyspace_fair_queue: Some(queue),
            ..
        } = read_pool
        else {
            panic!("RPC fairness requires a unified YATP keyspace-fair read pool");
        };
        Self {
            executor: FairRpcExecutor::ReadPool(remote),
            queue,
            metrics: create_keyspace_metrics("grpc-fair"),
            initialize_worker_service: worker_service_initializer(service),
        }
    }

    pub fn spawn<F>(&self, keyspace_id: u32, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.spawn_with_task_id(keyspace_id, thread_rng().next_u64(), future);
    }

    fn spawn_with_task_id<F>(&self, keyspace_id: u32, task_id: u64, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let trace = RpcTaskTrace {
            request: grpcio::diagnostics::Request::current(),
            task_id,
            keyspace_id,
        };
        self.queue.maintain_queue_if_needed();
        self.metrics.clear_inactive_keyspace_metrics_if_needed();
        let metrics = KeyspaceTaskObserver::new(self.metrics.get_keyspace_metrics(keyspace_id));
        let recorder = KeyspaceFairnessRecorder::new(
            keyspace_id,
            self.queue.get_fairness_recorder(),
            false,
            0,
            Duration::ZERO,
        );
        // IDs group accumulated task time in the read pool's multilevel queue.
        // Distinct futures must not all share 0 or the keyspace ID.
        let mut extras = Extras::new_multilevel(task_id, None);
        yatp_pool::set_task_meta(
            &mut extras,
            &TaskMetadata {
                keyspace_id,
                fair_cpu_admission: None,
            },
        );
        let future = FairRpcFuture {
            future,
            recorder,
            metrics,
            trace,
        };
        trace.record("rpc_fair_enqueued", 0);
        match &self.executor {
            FairRpcExecutor::Independent(pool) => {
                pool.spawn_with_extras(future, extras).unwrap();
            }
            FairRpcExecutor::ReadPool(remote) => {
                remote.spawn(TaskCell::new(
                    tikv_util::init_task_local(TrackedFuture::new(future)),
                    extras,
                ));
            }
        }
    }
}

#[pin_project]
struct FairRpcFuture<F> {
    #[pin]
    future: F,
    recorder: KeyspaceFairnessRecorder,
    metrics: KeyspaceTaskObserver,
    trace: RpcTaskTrace,
}

#[derive(Clone, Copy)]
struct RpcTaskTrace {
    request: grpcio::diagnostics::Request,
    task_id: u64,
    keyspace_id: u32,
}

impl RpcTaskTrace {
    fn record(self, event: &'static str, value2: u64) {
        grpcio::diagnostics::record(grpcio::diagnostics::Event {
            call: self.request.call,
            request: self.request.request,
            operation: self.task_id,
            value: u64::from(self.keyspace_id),
            value2,
            ..grpcio::diagnostics::Event::new(event)
        });
    }
}

// Observe readiness before forwarding the original executor's notification.
// This wrapper neither polls nor reschedules the delegate.
struct RpcTraceWake {
    parent: Waker,
    trace: RpcTaskTrace,
}

impl Wake for RpcTraceWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.trace.record("rpc_fair_wake", 0);
        self.parent.wake_by_ref();
    }
}

impl<F: Future> Future for FairRpcFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let _diagnostic_scope = this.trace.request.enter();
        this.trace.record("rpc_fair_poll_begin", 0);
        let cpu_start = ThreadTime::now();
        let wall_start = Instant::now();
        this.metrics.on_poll_start();
        this.recorder.precharge();
        let traced_waker = grpcio::diagnostics::enabled().then(|| {
            Waker::from(Arc::new(RpcTraceWake {
                parent: cx.waker().clone(),
                trace: *this.trace,
            }))
        });
        let result = match &traced_waker {
            Some(waker) => this.future.poll(&mut Context::from_waker(waker)),
            None => this.future.poll(cx),
        };
        let cpu_time = cpu_start.elapsed();
        let wall_time = wall_start.elapsed();
        this.recorder.observe_poll(cpu_time, wall_time);
        this.metrics
            .on_poll_end(cpu_time, wall_time, result.is_ready());
        this.trace
            .record("rpc_fair_poll_end", u64::from(result.is_ready()));
        result
    }
}

/// The owned subset of gRPC context needed after moving a handler to YATP.
#[derive(Clone)]
pub(super) struct FairRpcContext {
    diagnostic_call: u64,
    peer: String,
    forward_address: String,
    keyspace_id: u32,
    response_keyspace_id: u32,
    pool: Arc<FairRpcPool>,
    response_grpc: Option<GrpcExecutor>,
}

impl FairRpcContext {
    /// Tenant used to schedule request decoding, before the payload is decoded.
    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    pub fn new(
        ctx: &GrpcContext<'_>,
        peer: &str,
        keyspace_id: u32,
        pool: Arc<FairRpcPool>,
        response_use_fairness_pool: bool,
    ) -> Self {
        Self {
            diagnostic_call: ctx.diagnostic_id(),
            peer: peer.to_owned(),
            forward_address: tikv::server::get_target_address(ctx).to_owned(),
            keyspace_id,
            response_keyspace_id: keyspace_id,
            pool,
            response_grpc: (!response_use_fairness_pool).then(|| GrpcExecutor::new(ctx)),
        }
    }

    pub fn spawn<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let _scope = grpcio::diagnostics::Request {
            call: self.diagnostic_call,
            request: 0,
        }
        .enter();
        match &self.response_grpc {
            Some(executor) => executor.spawn(future),
            None => self.pool.spawn(self.response_keyspace_id, future),
        }
    }

    pub fn spawn_request<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let _scope = grpcio::diagnostics::Request {
            call: self.diagnostic_call,
            request: 0,
        }
        .enter();
        self.pool.spawn(self.keyspace_id, future);
    }

    /// Prepare asynchronously before borrowing this worker's reusable service.
    /// The synchronous handler releases the TLS borrow before response polling.
    pub fn dispatch<S: 'static, P: Send + 'static>(
        self,
        prepare: impl Future<Output = P> + Send + 'static,
        handler: impl FnOnce(&mut S, Self, P) + Send + 'static,
    ) {
        let _scope = grpcio::diagnostics::Request {
            call: self.diagnostic_call,
            request: 0,
        }
        .enter();
        let pool = self.pool.clone();
        pool.spawn(self.keyspace_id, async move {
            let prepared = prepare.await;
            (self.pool.initialize_worker_service)();
            WORKER_SERVICE.with(|slot| {
                let mut service = slot.borrow_mut();
                let service = service
                    .as_mut()
                    .and_then(|service| service.downcast_mut::<S>())
                    .expect("gRPC fairness worker service is initialized with the handler's type");
                handler(service, self, prepared);
            });
        });
    }
}

/// Latest decoded BatchCommands tenant shared by request and response tasks.
/// Zero means no message has been decoded; other values encode the ID plus one
/// so a decoded keyspace ID of zero remains distinguishable from that state.
#[derive(Default)]
pub(super) struct BatchKeyspace(AtomicU64);

impl BatchKeyspace {
    /// Publish the current message's tenant for subsequent response polls.
    pub fn set(&self, keyspace_id: u32) {
        self.0.store(u64::from(keyspace_id) + 1, Ordering::Release);
    }

    /// Latest decoded tenant, or none before the stream's first message.
    pub fn get(&self) -> Option<u32> {
        let encoded = self.0.load(Ordering::Acquire);
        (encoded != 0).then(|| (encoded - 1) as u32)
    }
}

/// Routes an existing BatchCommands stream's tasks at poll boundaries.
/// The pool is initialized lazily, including when an existing stream enables
/// fairness after starting with both switches off.
pub(super) struct BatchRpcContext {
    diagnostic_call: u64,
    config: Arc<VersionTrack<Config>>,
    pool: Arc<dyn Fn() -> Arc<FairRpcPool> + Send + Sync>,
    request_keyspace: Arc<dyn Fn() -> Option<u32> + Send + Sync>,
    response_keyspace: Arc<BatchKeyspace>,
    grpc: GrpcExecutor,
}

impl BatchRpcContext {
    /// Retain the stream's CQ for cache misses and online disable transitions.
    pub fn new(
        ctx: &GrpcContext<'_>,
        config: Arc<VersionTrack<Config>>,
        pool: Arc<dyn Fn() -> Arc<FairRpcPool> + Send + Sync>,
        request_keyspace: Arc<dyn Fn() -> Option<u32> + Send + Sync>,
        response_keyspace: Arc<BatchKeyspace>,
    ) -> Self {
        Self {
            diagnostic_call: ctx.diagnostic_id(),
            config,
            pool,
            request_keyspace,
            response_keyspace,
            grpc: GrpcExecutor::new(ctx),
        }
    }

    fn spawn(self: &Arc<Self>, future: impl Future<Output = ()> + Send + 'static) {
        self.spawn_task(
            BatchRpcTaskKind::Response,
            future.boxed(),
            thread_rng().next_u64(),
        );
    }

    fn spawn_request(self: &Arc<Self>, future: impl Future<Output = ()> + Send + 'static) {
        self.spawn_task(
            BatchRpcTaskKind::Request,
            future.boxed(),
            thread_rng().next_u64(),
        );
    }

    fn keyspace(&self, kind: BatchRpcTaskKind, enabled: bool) -> Option<u32> {
        if !enabled {
            return None;
        }
        match kind {
            BatchRpcTaskKind::Request => (self.request_keyspace)(),
            BatchRpcTaskKind::Response => self.response_keyspace.get(),
        }
    }

    fn spawn_task(
        self: &Arc<Self>,
        kind: BatchRpcTaskKind,
        future: BoxFuture<'static, ()>,
        task_id: u64,
    ) {
        let _scope = grpcio::diagnostics::Request {
            call: self.diagnostic_call,
            request: 0,
        }
        .enter();
        let tracker = self
            .config
            .clone()
            .tracker("grpc-serde-batch-task".to_owned());
        let enabled = kind.enabled(&self.config.value());
        let keyspace = self.keyspace(kind, enabled);
        let task = BatchRpcTask {
            context: self.clone(),
            future: Some(future),
            tracker,
            kind,
            enabled,
            keyspace,
            task_id,
        };
        match keyspace {
            Some(id) => (self.pool)().spawn_with_task_id(id, task_id, task),
            None => self.grpc.spawn(task),
        }
    }
}

#[derive(Clone, Copy)]
enum BatchRpcTaskKind {
    Request,
    Response,
}

impl BatchRpcTaskKind {
    fn enabled(self, config: &Config) -> bool {
        match self {
            Self::Request => config.grpc_request_use_fairness_pool,
            Self::Response => config.grpc_response_use_fairness_pool,
        }
    }
}

/// Moves the pinned delegate between executors without closing its stream.
/// Only one wrapper owns the delegate, so migration cannot poll it
/// concurrently.
struct BatchRpcTask {
    context: Arc<BatchRpcContext>,
    future: Option<BoxFuture<'static, ()>>,
    tracker: Tracker<Config>,
    kind: BatchRpcTaskKind,
    enabled: bool,
    keyspace: Option<u32>,
    // Preserve multilevel elapsed-time identity across online executor moves.
    task_id: u64,
}

impl Future for BatchRpcTask {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let _scope = grpcio::diagnostics::Request {
            call: this.context.diagnostic_call,
            request: 0,
        }
        .enter();
        if let Some(config) = this.tracker.any_new() {
            this.enabled = this.kind.enabled(&config);
        }
        let keyspace = this.context.keyspace(this.kind, this.enabled);
        if keyspace != this.keyspace {
            let future = this
                .future
                .take()
                .expect("BatchCommands task owns its delegate");
            this.context.spawn_task(this.kind, future, this.task_id);
            return Poll::Ready(());
        }
        this.future
            .as_mut()
            .expect("BatchCommands task owns its delegate")
            .as_mut()
            .poll(cx)
    }
}

// RpcContext cannot leave its CQ. The owned sender relays tasks back to it,
// including BatchCommands tasks whose fairness switch was disabled online.
#[derive(Clone)]
struct GrpcExecutor(mpsc::UnboundedSender<BoxFuture<'static, ()>>);

impl GrpcExecutor {
    fn new(ctx: &GrpcContext<'_>) -> Self {
        let (tx, rx) = mpsc::unbounded::<BoxFuture<'static, ()>>();
        ctx.spawn(async move {
            rx.for_each_concurrent(None, |future| future).await;
        });
        Self(tx)
    }

    fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) {
        // CQ shutdown cancels the task just as grpcio's executor does.
        let _ = self.0.unbounded_send(future.boxed());
    }
}

/// Selects the executor for the handler's asynchronous response work too.
pub(super) enum RpcContext<'a> {
    Grpc(GrpcContext<'a>),
    GrpcFairResponse(GrpcContext<'a>, FairRpcContext),
    Fair(FairRpcContext),
    Batch(GrpcContext<'a>, Arc<BatchRpcContext>),
}

impl RpcContext<'_> {
    /// Process-local call identity, preserved across the selected RPC executor.
    pub fn diagnostic_id(&self) -> u64 {
        match self {
            Self::Grpc(ctx) | Self::GrpcFairResponse(ctx, _) | Self::Batch(ctx, _) => {
                ctx.diagnostic_id()
            }
            Self::Fair(ctx) => ctx.diagnostic_call,
        }
    }

    /// Client-assigned stream identity used by the diagnostic TiDB image.
    pub fn diagnostic_stream_id(&self) -> u64 {
        let ctx = match self {
            Self::Grpc(ctx) | Self::GrpcFairResponse(ctx, _) | Self::Batch(ctx, _) => ctx,
            Self::Fair(_) => return 0,
        };
        ctx.request_headers()
            .iter()
            .find(|(key, _)| *key == "x-cq-trace-stream")
            .and_then(|(_, value)| std::str::from_utf8(value).ok())
            .and_then(|value| value.parse().ok())
            .unwrap_or(0)
    }
    /// Response fairness uses the decoded request's tenant rather than the
    /// peer cache used to dispatch decoding.
    pub fn with_response_keyspace(self, keyspace_id: u32, pool: Arc<FairRpcPool>) -> Self {
        match self {
            Self::Grpc(ctx) => {
                // The owned response executor does not use the peer address.
                let response = FairRpcContext::new(&ctx, "", keyspace_id, pool, true);
                Self::GrpcFairResponse(ctx, response)
            }
            Self::GrpcFairResponse(ctx, mut response) => {
                response.response_keyspace_id = keyspace_id;
                Self::GrpcFairResponse(ctx, response)
            }
            Self::Fair(mut ctx) => {
                ctx.response_keyspace_id = keyspace_id;
                Self::Fair(ctx)
            }
            Self::Batch(..) => unreachable!("BatchCommands routes its response tenant dynamically"),
        }
    }

    pub fn peer(&self) -> String {
        match self {
            Self::Grpc(ctx) | Self::GrpcFairResponse(ctx, _) | Self::Batch(ctx, _) => ctx.peer(),
            Self::Fair(ctx) => ctx.peer.clone(),
        }
    }

    pub fn forward_address(&self) -> &str {
        match self {
            Self::Grpc(ctx) | Self::GrpcFairResponse(ctx, _) | Self::Batch(ctx, _) => {
                tikv::server::get_target_address(ctx)
            }
            Self::Fair(ctx) => &ctx.forward_address,
        }
    }

    pub fn spawn<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        match self {
            Self::Grpc(ctx) => ctx.spawn(future),
            Self::GrpcFairResponse(_, ctx) => ctx.spawn(future),
            Self::Fair(ctx) => ctx.spawn(future),
            Self::Batch(_, ctx) => ctx.spawn(future),
        }
    }

    pub fn spawn_request<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        match self {
            Self::Grpc(ctx) | Self::GrpcFairResponse(ctx, _) => ctx.spawn(future),
            Self::Fair(ctx) => ctx.spawn_request(future),
            Self::Batch(_, ctx) => ctx.spawn_request(future),
        }
    }

    pub fn forward_executor(&self) -> ForwardExecutor {
        let ctx = match self {
            Self::Grpc(_) => None,
            Self::Batch(..) => None,
            Self::GrpcFairResponse(_, ctx) | Self::Fair(ctx) => Some(ctx.clone()),
        };
        ForwardExecutor {
            ctx,
            batch: match self {
                Self::Batch(_, ctx) => Some(ctx.clone()),
                _ => None,
            },
            request: false,
        }
    }

    pub fn forward_request_executor(&self) -> ForwardExecutor {
        let ctx = match self {
            Self::Fair(ctx) => Some(ctx.clone()),
            Self::Grpc(_) | Self::GrpcFairResponse(..) | Self::Batch(..) => None,
        };
        ForwardExecutor {
            ctx,
            batch: match self {
                Self::Batch(_, ctx) => Some(ctx.clone()),
                _ => None,
            },
            request: true,
        }
    }

    pub fn fair_context(&self) -> Option<FairRpcContext> {
        match self {
            Self::Grpc(_) | Self::Batch(..) => None,
            Self::GrpcFairResponse(_, ctx) | Self::Fair(ctx) => {
                ctx.response_grpc.is_none().then(|| ctx.clone())
            }
        }
    }
}

/// Keeps forwarded response serialization on the selected executor.
pub(super) struct ForwardExecutor {
    ctx: Option<FairRpcContext>,
    batch: Option<Arc<BatchRpcContext>>,
    request: bool,
}

impl ForwardExecutor {
    pub fn spawn<F>(&self, client: &TikvClient, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        if let Some(ctx) = &self.batch {
            if self.request {
                ctx.spawn_request(future);
            } else {
                ctx.spawn(future);
            }
            return;
        }
        match &self.ctx {
            Some(ctx) if self.request => ctx.spawn_request(future),
            Some(ctx) => ctx.spawn(future),
            None => client.spawn(future),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::mpsc as std_mpsc, time::Duration};

    use futures::channel::oneshot;

    use super::*;

    #[test]
    fn test_fair_rpc_preserves_call_identity_across_wakeup() {
        let original = grpcio::diagnostics::Request::current();
        let pool = FairRpcPool::new(1, &());
        let (observed, observations) = std_mpsc::channel();
        let (resume, suspended) = oneshot::channel();
        {
            let _scope = grpcio::diagnostics::Request {
                call: 11,
                request: 22,
            }
            .enter();
            pool.spawn(3, async move {
                observed
                    .send(grpcio::diagnostics::Request::current())
                    .unwrap();
                suspended.await.unwrap();
                observed
                    .send(grpcio::diagnostics::Request::current())
                    .unwrap();
            });
        }
        let before = observations.recv_timeout(Duration::from_secs(5)).unwrap();
        resume.send(()).unwrap();
        let after = observations.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!((before.call, before.request), (11, 22));
        assert_eq!((after.call, after.request), (11, 22));
        let restored = grpcio::diagnostics::Request::current();
        assert_eq!(
            (restored.call, restored.request),
            (original.call, original.request)
        );
    }

    #[test]
    fn test_diagnostic_waker_forwards_each_notification() {
        struct Parent(AtomicU64);
        impl Wake for Parent {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let parent = Arc::new(Parent(AtomicU64::new(0)));
        let waker = Waker::from(Arc::new(RpcTraceWake {
            parent: Waker::from(parent.clone()),
            trace: RpcTaskTrace {
                request: grpcio::diagnostics::Request {
                    call: 11,
                    request: 22,
                },
                task_id: 33,
                keyspace_id: 44,
            },
        }));
        waker.wake_by_ref();
        waker.wake();
        assert_eq!(parent.0.load(Ordering::Relaxed), 2);
    }
}
