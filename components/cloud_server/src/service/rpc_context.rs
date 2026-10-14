// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

use std::{
    any::Any,
    cell::RefCell,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use cpu_time::ThreadTime;
use futures::{
    FutureExt, StreamExt,
    channel::{mpsc, oneshot},
    future::{BoxFuture, Shared},
};
use grpcio::RpcContext as GrpcContext;
use kvproto::tikvpb::TikvClient;
use pin_project::pin_project;
use tikv_util::yatp_pool::{
    self, DefaultTicker, FuturePool, KeyspaceFairnessRecorder, KeyspaceMetrics,
    KeyspaceQueuePolicy, KeyspaceTaskObserver, TaskMetadata, YatpKeyspaceFairQueue,
    YatpPoolBuilder, create_keyspace_metrics,
};
use yatp::queue::Extras;

thread_local! {
    // Each dedicated gRPC fairness worker owns one service, shared by all RPC
    // methods on that worker. Type erasure accommodates KvService's generics.
    static WORKER_SERVICE: RefCell<Option<Box<dyn Any>>> = const { RefCell::new(None) };
}

/// An independent CPU-fair queue for RPC decoding and response tasks.
pub(super) struct FairRpcPool {
    pool: FuturePool,
    queue: Arc<YatpKeyspaceFairQueue>,
    metrics: Arc<KeyspaceMetrics>,
}

impl FairRpcPool {
    /// Clone the service once per worker and release it when the worker stops.
    pub fn new<S: Clone + Send + 'static>(threads: usize, service: &S) -> Self {
        let threads = threads.max(1);
        let metrics = create_keyspace_metrics("grpc-fair");
        // Only worker initialization uses this lock; request dispatch uses TLS.
        let service = Mutex::new(service.clone());
        let (pool, queue) = YatpPoolBuilder::new(DefaultTicker)
            .name_prefix("grpc-fair")
            .thread_count(threads, threads, threads)
            .after_start(move || {
                let service = service.lock().unwrap().clone();
                WORKER_SERVICE.with(|slot| *slot.borrow_mut() = Some(Box::new(service)));
            })
            .before_stop(|| {
                WORKER_SERVICE.with(|slot| {
                    slot.borrow_mut().take();
                });
            })
            .keyspace_queue_policy(KeyspaceQueuePolicy::Fifo)
            .keyspace_metrics(Some(metrics.clone()))
            .build_keyspace_fair_pool(None);
        Self {
            pool: FuturePool::from_pool(pool, "grpc-fair", threads, usize::MAX),
            queue,
            metrics,
        }
    }

    pub fn spawn<F>(&self, keyspace_id: u32, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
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
        let mut extras = Extras::new_multilevel(0, None);
        yatp_pool::set_task_meta(
            &mut extras,
            &TaskMetadata {
                keyspace_id,
                fair_cpu_admission: None,
            },
        );
        // This experimental pool has no task-count admission limit.
        self.pool
            .spawn_with_extras(
                FairRpcFuture {
                    future,
                    recorder,
                    metrics,
                },
                extras,
            )
            .unwrap();
    }
}

#[pin_project]
struct FairRpcFuture<F> {
    #[pin]
    future: F,
    recorder: KeyspaceFairnessRecorder,
    metrics: KeyspaceTaskObserver,
}

impl<F: Future> Future for FairRpcFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let cpu_start = ThreadTime::now();
        let wall_start = Instant::now();
        this.metrics.on_poll_start();
        this.recorder.precharge();
        let result = this.future.poll(cx);
        let cpu_time = cpu_start.elapsed();
        let wall_time = wall_start.elapsed();
        this.recorder.observe_poll(cpu_time, wall_time);
        this.metrics
            .on_poll_end(cpu_time, wall_time, result.is_ready());
        result
    }
}

/// The owned subset of gRPC context needed after moving a handler to YATP.
#[derive(Clone)]
pub(super) struct FairRpcContext {
    peer: String,
    forward_address: String,
    keyspace_id: u32,
    response_keyspace_id: u32,
    pool: Arc<FairRpcPool>,
    response_grpc: Option<GrpcExecutor>,
    response_deferred: Option<DeferredResponse>,
}

impl FairRpcContext {
    pub fn new(
        ctx: &GrpcContext<'_>,
        peer: &str,
        keyspace_id: u32,
        pool: Arc<FairRpcPool>,
        response_use_fairness_pool: bool,
    ) -> Self {
        Self {
            peer: peer.to_owned(),
            forward_address: tikv::server::get_target_address(ctx).to_owned(),
            keyspace_id,
            response_keyspace_id: keyspace_id,
            pool,
            response_grpc: (!response_use_fairness_pool).then(|| GrpcExecutor::new(ctx)),
            response_deferred: None,
        }
    }

    pub fn spawn<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        if let Some(response) = &self.response_deferred {
            response.spawn(self.pool.clone(), future);
            return;
        }
        match &self.response_grpc {
            Some(executor) => executor.spawn(future),
            None => self.pool.spawn(self.response_keyspace_id, future),
        }
    }

    pub fn spawn_request<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.pool.spawn(self.keyspace_id, future);
    }

    /// Run the synchronous handler with this worker's reusable service.
    /// The TLS borrow ends before any asynchronous response task is polled.
    pub fn dispatch<S: 'static>(self, handler: impl FnOnce(&mut S, Self) + Send + 'static) {
        let pool = self.pool.clone();
        pool.spawn(self.keyspace_id, async move {
            WORKER_SERVICE.with(|slot| {
                let mut service = slot.borrow_mut();
                let service = service
                    .as_mut()
                    .and_then(|service| service.downcast_mut::<S>())
                    .expect("gRPC fairness worker service is initialized with the handler's type");
                handler(service, self);
            });
        });
    }
}

/// Waits for the first BatchCommands message to identify the response tenant.
/// An empty or malformed stream falls back to its original gRPC executor.
#[derive(Clone)]
pub(super) struct DeferredResponse {
    keyspace: Shared<BoxFuture<'static, Result<u32, oneshot::Canceled>>>,
    grpc: GrpcExecutor,
}

impl DeferredResponse {
    pub fn new(ctx: &GrpcContext<'_>, keyspace: oneshot::Receiver<u32>) -> Self {
        Self {
            keyspace: keyspace.boxed().shared(),
            grpc: GrpcExecutor::new(ctx),
        }
    }

    fn spawn(&self, pool: Arc<FairRpcPool>, future: impl Future<Output = ()> + Send + 'static) {
        let keyspace = self.keyspace.clone();
        self.grpc.spawn(async move {
            match keyspace.await {
                Ok(keyspace_id) => pool.spawn(keyspace_id, future),
                Err(_) => future.await,
            }
        });
    }
}

// RpcContext cannot leave its CQ. Its owned response sender relays tasks back
// to that CQ when request decoding runs on YATP but response fairness is off.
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
}

impl RpcContext<'_> {
    /// Response fairness uses the decoded request's tenant rather than the
    /// peer cache used to dispatch decoding.
    pub fn with_response_keyspace(self, keyspace_id: u32, pool: Arc<FairRpcPool>) -> Self {
        self.configure_response(keyspace_id, pool, None)
    }

    /// BatchCommands sets its response tenant after decoding the first batch.
    pub fn with_deferred_response(
        self,
        response: DeferredResponse,
        pool: Arc<FairRpcPool>,
    ) -> Self {
        self.configure_response(0, pool, Some(response))
    }

    fn configure_response(
        self,
        keyspace_id: u32,
        pool: Arc<FairRpcPool>,
        deferred: Option<DeferredResponse>,
    ) -> Self {
        match self {
            Self::Grpc(ctx) => {
                // The owned response executor does not use the peer address.
                let mut response = FairRpcContext::new(&ctx, "", keyspace_id, pool, true);
                response.response_deferred = deferred;
                Self::GrpcFairResponse(ctx, response)
            }
            Self::GrpcFairResponse(ctx, mut response) => {
                response.response_keyspace_id = keyspace_id;
                response.response_deferred = deferred;
                Self::GrpcFairResponse(ctx, response)
            }
            Self::Fair(mut ctx) => {
                ctx.response_keyspace_id = keyspace_id;
                ctx.response_deferred = deferred;
                Self::Fair(ctx)
            }
        }
    }

    pub fn peer(&self) -> String {
        match self {
            Self::Grpc(ctx) | Self::GrpcFairResponse(ctx, _) => ctx.peer(),
            Self::Fair(ctx) => ctx.peer.clone(),
        }
    }

    pub fn forward_address(&self) -> &str {
        match self {
            Self::Grpc(ctx) | Self::GrpcFairResponse(ctx, _) => {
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
        }
    }

    pub fn spawn_request<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        match self {
            Self::Grpc(ctx) | Self::GrpcFairResponse(ctx, _) => ctx.spawn(future),
            Self::Fair(ctx) => ctx.spawn_request(future),
        }
    }

    pub fn forward_executor(&self) -> ForwardExecutor {
        let ctx = match self {
            Self::Grpc(_) => None,
            Self::GrpcFairResponse(_, ctx) | Self::Fair(ctx) => Some(ctx.clone()),
        };
        ForwardExecutor {
            ctx,
            request: false,
        }
    }

    pub fn forward_request_executor(&self) -> ForwardExecutor {
        let ctx = match self {
            Self::Fair(ctx) => Some(ctx.clone()),
            Self::Grpc(_) | Self::GrpcFairResponse(..) => None,
        };
        ForwardExecutor { ctx, request: true }
    }

    pub fn fair_context(&self) -> Option<FairRpcContext> {
        match self {
            Self::Grpc(_) => None,
            Self::GrpcFairResponse(_, ctx) | Self::Fair(ctx) => {
                ctx.response_grpc.is_none().then(|| ctx.clone())
            }
        }
    }
}

/// Keeps forwarded response serialization on the selected executor.
pub(super) struct ForwardExecutor {
    ctx: Option<FairRpcContext>,
    request: bool,
}

impl ForwardExecutor {
    pub fn spawn<F>(&self, client: &TikvClient, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        match &self.ctx {
            Some(ctx) if self.request => ctx.spawn_request(future),
            Some(ctx) => ctx.spawn(future),
            None => client.spawn(future),
        }
    }
}
