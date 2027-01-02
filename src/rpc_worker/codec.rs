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

//! Codec admission, ownership, inline/worker dispatch, and stream result
//! merging.

use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use cpu_time::ThreadTime;
use futures::{
    FutureExt,
    channel::oneshot,
    future,
    stream::{self, Stream, StreamExt},
};
use futures_util::future::Either;
use kvproto::kvrpcpb::CommandPri;
use parking_lot::RwLock;
use resource_metering::ResourceMeteringTag;
use smallvec::SmallVec;
use tikv_util::{
    semaphore::{ResizableSemaphore, SemaphorePermit},
    yatp_pool::{KeyspaceInnerMetricsHandle, KeyspaceMetrics, KeyspaceMetricsKeyResolver},
};
use tokio::sync::{Semaphore, mpsc};

use super::pool::{
    RpcTaskType, RpcWorkerError, RpcWorkerPool, RpcWorkerPoolInner, get_keyspace_metrics,
};
use crate::{
    read_pool::{ReadPoolHandle, ReadPoolTaskPollCpuRecorder},
    server::{
        config::RpcWorkerRuntimeConfig, metrics::RPC_WORKER_HEAVY_CODEC_OFFLOAD_SKIPPED_COUNTER_VEC,
    },
};

// Accumulated inline codec bytes between cooperative scheduling checks.
const CODEC_CHECKPOINT_BYTES: usize = 256 * 1024;

/// Attribution carried from a request to its offloaded codec task.
#[derive(Clone)]
pub struct CodecTaskMetering {
    /// The originating request's resource metering tag.
    pub resource_tag: ResourceMeteringTag,
    /// The originating read-pool task's CPU recorder, if the task records its
    /// poll CPU. A worker adds the codec's thread CPU time to it before
    /// returning the result. The recorder combines it with the request's own
    /// poll CPU, including when the request times out during decoding.
    pub cpu_recorder: Option<Arc<dyn ReadPoolTaskPollCpuRecorder>>,
}

/// A shared semaphore that applies online limit changes during acquisition.
///
/// Clones share both the desired limit and the applied semaphore capacity.
/// Acquisitions check the desired limit on entry and after obtaining a permit.
/// Shrinking leaves existing holders alive, as described by
/// [`ResizableSemaphore`].
#[derive(Debug, Clone)]
struct CodecSemaphore {
    // Desired capacity from the online configuration.
    limit: Arc<AtomicUsize>,
    // Live permits, including holders retired by a limit decrease.
    in_use: Arc<AtomicUsize>,
    // Acquisition attempts in the async wait path, excluding permit holders.
    waiting: Arc<AtomicUsize>,
    // Each gate is held until the next gate or the shared permit is acquired.
    fair_gates: SmallVec<[Arc<Semaphore>; 2]>,
    // Capacity most recently applied by an acquisition attempt.
    semaphore: ResizableSemaphore,
}

impl CodecSemaphore {
    /// Initializes capacity from the shared setting, with a minimum of one
    /// permit.
    fn new(limit: Arc<AtomicUsize>) -> Self {
        let semaphore = ResizableSemaphore::new(limit.load(Ordering::Relaxed).max(1));
        Self {
            limit,
            in_use: Arc::new(AtomicUsize::new(0)),
            waiting: Arc::new(AtomicUsize::new(0)),
            fair_gates: SmallVec::new(),
            semaphore,
        }
    }

    /// Creates a child that shares this handle's concurrency limit and
    /// counters.
    ///
    /// Each child gets a distinct capacity-one gate. At most one request from
    /// that child can wait for the parent's first gate, or for the shared
    /// semaphore when the parent has no gates. Cloning a child shares its gate.
    ///
    /// This provides approximate round-robin admission among children of the
    /// same parent. The shared semaphore queues permits and wakes waiters
    /// separately. A new request can take a permit before a notified waiter
    /// resumes. This is less likely when most active children are already
    /// represented in the queue. A forwarded wake can also make an existing
    /// waiter rejoin at the back of the queue.
    fn new_fair_child(&self) -> Self {
        let mut child = self.clone();
        child.fair_gates.insert(0, Arc::new(Semaphore::new(1)));
        child
    }

    /// Applies the observed limit and acquires an owned, occupancy-counted
    /// permit. The wait duration covers both gate and shared permit acquisition
    /// when either enters the waiting path. Call
    /// [`Self::waiting`] and [`Self::in_use`] before acquisition to sample
    /// the counts seen by the incoming attempt.
    #[inline]
    async fn acquire(&self) -> (CodecSemaphorePermit, Option<Duration>) {
        self.ensure_limit();
        let mut gate_permit = None;
        let mut remaining_gates = self.fair_gates.as_slice();
        while let Some((gate, rest)) = remaining_gates.split_first() {
            let Ok(permit) = gate.try_acquire() else {
                break;
            };
            // Replacing the current permit releases the previous gate.
            gate_permit = Some(permit);
            remaining_gates = rest;
        }
        let immediate = if remaining_gates.is_empty() {
            self.semaphore.try_acquire()
        } else {
            None
        };
        let (permit, wait) = match immediate {
            Some(permit) => (permit, None),
            None => {
                self.waiting.fetch_add(1, Ordering::Release);
                // Release the waiting count on acquisition or cancellation,
                // including when a select branch drops this pending future.
                defer!({
                    self.waiting.fetch_sub(1, Ordering::Release);
                });
                // Avoid reading the clock on uncontended acquisitions.
                let start = Instant::now();
                fail::fail_point!("rpc_worker_codec_semaphore_waiting");
                for gate in remaining_gates {
                    // AcquireError only occurs on close, and fairness gates stay
                    // open by design. Skip a closed gate because execution still
                    // requires a shared permit.
                    gate_permit = gate.acquire().await.ok();
                }
                let permit = self.semaphore.acquire().await;
                (permit, Some(start.elapsed()))
            }
        };
        // A waiter may acquire capacity after an online change, even if no new
        // acquisition has entered to apply the updated limit.
        self.ensure_limit();
        self.in_use.fetch_add(1, Ordering::Release);
        // Keep the gate permit local to acquire(). Release it once the shared
        // permit is accounted for so the next waiter can proceed while the
        // caller runs its codec.
        drop(gate_permit);
        (
            CodecSemaphorePermit {
                _permit: permit,
                in_use: self.in_use.clone(),
            },
            wait,
        )
    }

    /// Returns the number of acquisitions in the async wait path. Acquisition
    /// completion or cancellation removes the waiter from this count.
    #[inline]
    fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }

    /// Returns an approximate count of live permits, including holders retired
    /// by a limit decrease. This excludes acquisitions still waiting for a
    /// permit and is not atomic with semaphore acquisition or release.
    #[inline]
    fn in_use(&self) -> usize {
        self.in_use.load(Ordering::Acquire)
    }

    #[inline]
    fn ensure_limit(&self) {
        let limit = self.limit.load(Ordering::Relaxed).max(1);
        if limit != self.semaphore.limit() {
            self.semaphore.set_limit(limit);
        }
    }
}

/// Keeps occupancy accounting tied to the owned permit, including cancellation.
/// Counts all live holders even when resizing retires their permit IDs.
struct CodecSemaphorePermit {
    _permit: SemaphorePermit,
    in_use: Arc<AtomicUsize>,
}

static_assertions::assert_not_impl_any!(CodecSemaphorePermit: Clone);

impl Drop for CodecSemaphorePermit {
    fn drop(&mut self) {
        self.in_use.fetch_sub(1, Ordering::Release);
        // The owned semaphore permit is released by field destruction.
    }
}

const KEYSPACE_SLOT_COUNT: usize = 4096;

/// Shares backlog capacity and an execution admission gate across a
/// keyspace's codec offloads.
/// The last strong reference unregisters this generation from the registry.
struct KeyspaceContext {
    registry: KeyspaceContextRegistry,
    id: u32,
    heavy_codec_limiter: CodecSemaphore,
    heavy_codec_backlog_limiter: CodecSemaphore,
}
// Context clones must share the same allocation for Weak lookup and cleanup.
static_assertions::assert_not_impl_any!(KeyspaceContext: Clone);

impl Drop for KeyspaceContext {
    fn drop(&mut self) {
        let mut w = self.registry.slot(self.id).write();
        // Strong count is already zero, so a concurrent get may have replaced
        // this Weak with a new context. Compare addresses under the write lock
        // to avoid removing that replacement; upgrading this Weak cannot work.
        if matches!(w.get(&self.id), Some(ctx) if std::ptr::eq(ctx.as_ptr(), self)) {
            w.remove(&self.id);
        }
    }
}

/// Shares live contexts without retaining idle keyspaces.
/// Contexts own a registry handle for cleanup; Weak entries break the back
/// edge.
#[derive(Clone)]
pub(super) struct KeyspaceContextRegistry {
    cfg: RpcWorkerRuntimeConfig,
    heavy_codec_limiter: CodecSemaphore,
    registry: Arc<[RwLock<HashMap<u32, Weak<KeyspaceContext>>>; KEYSPACE_SLOT_COUNT]>,
}

impl KeyspaceContextRegistry {
    pub(super) fn new(cfg: RpcWorkerRuntimeConfig) -> Self {
        Self {
            heavy_codec_limiter: CodecSemaphore::new(cfg.heavy_codec_max_concurrency.clone()),
            cfg,
            registry: Arc::new(std::array::from_fn(|_| RwLock::new(HashMap::new()))),
        }
    }

    /// Reuses the live context or creates one when no stream or pending offload
    /// retains it. Streams keep the context until input EOF. Pending offloads
    /// keep it until they acquire a shared execution permit.
    fn get(&self, keyspace_id: u32) -> Arc<KeyspaceContext> {
        let slot = self.slot(keyspace_id);
        let ctx = slot.read().get(&keyspace_id).and_then(Weak::upgrade);

        if let Some(ctx) = ctx {
            return ctx;
        }

        let mut m = slot.write();
        // Another caller may have installed a live context while we changed
        // locks. Recheck before replacing the entry.
        let ctx = m.get(&keyspace_id).and_then(Weak::upgrade);
        if let Some(ctx) = ctx {
            return ctx;
        }

        let ctx = Arc::new(KeyspaceContext {
            id: keyspace_id,
            registry: self.clone(),
            // Each keyspace gets a gate that admits at most one waiter to the
            // shared execution semaphore. This keeps a busy keyspace from
            // filling the shared wait queue while preserving a global limit.
            heavy_codec_limiter: self.heavy_codec_limiter.new_fair_child(),
            heavy_codec_backlog_limiter: CodecSemaphore::new(
                self.cfg.heavy_codec_backlog_limit_per_keyspace.clone(),
            ),
        });
        m.insert(keyspace_id, Arc::downgrade(&ctx));
        ctx
    }

    fn slot(&self, keyspace_id: u32) -> &RwLock<HashMap<u32, Weak<KeyspaceContext>>> {
        let slot_index = (keyspace_id % KEYSPACE_SLOT_COUNT as u32) as usize;
        &self.registry[slot_index]
    }
}

/// Separates caller-side offload estimation from synchronous codec execution.
///
/// Only estimation uses the strategy instance. Workers invoke the associated
/// codec function without moving or cloning that instance.
pub trait CodecMethod<I, O> {
    /// Consumes one input and returns its output and actual processed bytes.
    /// Stream dispatch uses the byte count to checkpoint inline execution.
    fn codec(item: I) -> (O, usize);
    /// Returns whether this input should run on a worker. Implementations can
    /// combine size estimates with the current offload settings.
    fn estimate_offload(&self, item: &I) -> bool;
}

/// Delivers one dispatch result or multiple stream results.
type CodecCollector<O> = Either<
    oneshot::Sender<Result<(O, usize), RpcWorkerError>>,
    mpsc::UnboundedSender<Result<(O, usize), RpcWorkerError>>,
>;

/// Owns an offload's input, execution admission, and optional result sender.
/// Dropping unconsumed work reports cancellation through that sender.
struct CodecGuard<I, O> {
    codec_type: RpcTaskType,
    // Remains Some through all async waits; taken only for synchronous execution.
    input: Option<I>,
    limiter: CodecSemaphore,
    collector: Option<CodecCollector<O>>,
    metrics: Option<Arc<KeyspaceInnerMetricsHandle>>,
}

impl<I, O> CodecGuard<I, O> {
    #[inline]
    fn new(
        codec_type: RpcTaskType,
        input: I,
        limiter: CodecSemaphore,
        collector: Option<CodecCollector<O>>,
        metrics: Option<Arc<KeyspaceInnerMetricsHandle>>,
    ) -> Self {
        Self {
            codec_type,
            input: Some(input),
            limiter,
            collector,
            metrics,
        }
    }

    /// Returns whether a result collector is attached.
    #[inline]
    fn has_collector(&self) -> bool {
        self.collector.is_some()
    }

    /// Attaches a oneshot collector and returns its receiver.
    /// Dropping the receiver cancels queued work and execution-permit waits.
    #[inline]
    fn attach_oneshot_collector(
        &mut self,
    ) -> oneshot::Receiver<Result<(O, usize), RpcWorkerError>> {
        let (tx, rx) = oneshot::channel();
        self.collector = Some(Either::Left(tx));
        rx
    }

    /// Disables channel delivery and drop-time cancellation replies so `codec`
    /// returns its result directly. The input remains owned by this guard.
    #[inline]
    fn remove_collector(&mut self) {
        self.collector.take();
    }

    /// Acquires shared execution capacity, then runs the synchronous codec.
    /// Returns `Some(result)` without a sender; otherwise sends the result and
    /// returns `None`. The execution permit is held through result delivery.
    ///
    /// `waited_permit_duration` carries any completed async permit wait from
    /// earlier admission. `None` means no earlier acquisition had to wait.
    ///
    /// With a collector, receiver closure takes precedence over acquiring an
    /// execution permit when both branches are ready. A polled wait exits on
    /// closure and releases the backlog slot. A codec already running
    /// completes.
    async fn codec(
        mut self,
        waited_permit_duration: Option<Duration>,
        f: impl FnOnce(I) -> (O, usize),
    ) -> Result<Option<(O, usize)>, RpcWorkerError> {
        if self.input.is_none() {
            return Err(RpcWorkerError::Internal(
                "codec has already been performed".to_string(),
            ));
        };

        let (_permit, wait) = match self.collector.as_mut() {
            Some(collector) => {
                let closed = match collector {
                    Either::Left(tx) => Either::Left(tx.cancellation()),
                    Either::Right(tx) => Either::Right(tx.closed()),
                };
                tokio::select! {
                    biased;
                    _ = closed => return Err(RpcWorkerError::Cancelled("result channel closed".to_string())),
                    acquired = self.limiter.acquire() => acquired,
                }
            }
            None => self.limiter.acquire().await,
        };

        // Record one sample for both completed permit waits. Successful
        // try_acquire calls and time queued on the worker pool are excluded.
        let wait = match (waited_permit_duration, wait) {
            (Some(waited), Some(execution_wait)) => Some(waited + execution_wait),
            (waited, execution_wait) => waited.or(execution_wait),
        };
        if let (Some(d), Some(metrics)) = (wait, self.metrics.as_ref()) {
            metrics.observe_rpc_worker_heavy_codec_permit_wait_duration(d);
        }
        // The input check precedes the wait, which cannot mutate this owned
        // guard. No await separates consuming the input from delivering its result.
        // Integration tests pause inside the execution permit to verify that
        // decoding and encoding share the same concurrency limit.
        #[cfg(feature = "failpoints")]
        match self.codec_type {
            RpcTaskType::ServerDecode => fail::fail_point!("rpc_worker_heavy_codec_before_decode"),
            RpcTaskType::ServerEncode => fail::fail_point!("rpc_worker_heavy_codec_before_encode"),
            _ => {}
        }
        let result = f(self.input.take().unwrap());
        if let Some(metrics) = self.metrics.as_ref() {
            metrics.observe_rpc_worker_heavy_codec_bytes(self.codec_type.metric_type(), result.1);
        }

        let Some(tx) = self.collector.take() else {
            return Ok(Some(result));
        };

        let delivery_failed = match tx {
            Either::Left(tx) => tx.send(Ok(result)).is_err(),
            Either::Right(tx) => tx.send(Ok(result)).is_err(),
        };
        if delivery_failed {
            Err(RpcWorkerError::Cancelled(
                "result channel closed".to_string(),
            ))
        } else {
            Ok(None)
        }
    }
}

impl<I, O> Drop for CodecGuard<I, O> {
    fn drop(&mut self) {
        // Only queued or waiting work is cancellable by dropping its future.
        // Execution and result delivery are synchronous once input is consumed.
        if let (Some(_), Some(tx)) = (self.input.take(), self.collector.take()) {
            // The receiver may already be gone; cancellation needs no reply.
            let error = Err(RpcWorkerError::Cancelled(
                "worker codec dropped without sending result".to_string(),
            ));
            match tx {
                Either::Left(tx) => {
                    let _ = tx.send(error);
                }
                Either::Right(tx) => {
                    let _ = tx.send(error);
                }
            }
        }
    }
}

type StreamCodecReceiver<O> = mpsc::UnboundedReceiver<Result<(O, usize), RpcWorkerError>>;

/// Lazily opens the worker result channel for one stream.
struct StreamCodecContext<O> {
    // The producer takes its sender at EOF; admitted workers retain their clones.
    collector: Option<mpsc::UnboundedSender<Result<(O, usize), RpcWorkerError>>>,
    receiver_tx: Option<oneshot::Sender<StreamCodecReceiver<O>>>,
}

impl<O> StreamCodecContext<O> {
    fn new() -> (Self, oneshot::Receiver<StreamCodecReceiver<O>>) {
        let (tx, rx) = oneshot::channel();
        (
            Self {
                collector: None,
                receiver_tx: Some(tx),
            },
            rx,
        )
    }

    fn clone_collector(&mut self) -> mpsc::UnboundedSender<Result<(O, usize), RpcWorkerError>> {
        let receiver_tx = &mut self.receiver_tx;
        self.collector
            .get_or_insert_with(|| {
                let (tx, rx) = mpsc::unbounded_channel();
                let _ = receiver_tx.take().unwrap().send(rx);
                tx
            })
            .clone()
    }
}

/// Adaptive codec dispatch that does not keep the read-pool queue alive.
///
/// Clones share the keyspace registry, metrics, and weak submission handle.
/// Once all strong [`RpcWorkerPoolHandle`](super::RpcWorkerPoolHandle)s
/// disappear, offloads fall back to inline execution. Underlying executor
/// shutdown is controlled separately by the read-pool owner and is not detected
/// by Weak upgrade.
pub struct CodecHandle<P: RpcWorkerPool = ReadPoolHandle> {
    inner: Weak<RpcWorkerPoolInner<P>>,
    registry: KeyspaceContextRegistry,
    metrics: Option<Arc<KeyspaceMetrics>>,
    // Captures only the active-set classifier, never the queue or read-pool handle.
    metrics_key_resolver: KeyspaceMetricsKeyResolver,
    // Shared by clones to emit at most one diagnostic on failed upgrade.
    closed: Arc<AtomicBool>,
}

impl<P: RpcWorkerPool> Clone for CodecHandle<P> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            registry: self.registry.clone(),
            metrics: self.metrics.clone(),
            metrics_key_resolver: self.metrics_key_resolver.clone(),
            closed: self.closed.clone(),
        }
    }
}

impl<P: RpcWorkerPool> CodecHandle<P> {
    pub(super) fn new(
        inner: Weak<RpcWorkerPoolInner<P>>,
        registry: KeyspaceContextRegistry,
        metrics: Option<Arc<KeyspaceMetrics>>,
        metrics_key_resolver: KeyspaceMetricsKeyResolver,
        closed: Arc<AtomicBool>,
    ) -> Self {
        Self {
            inner,
            registry,
            metrics,
            metrics_key_resolver,
            closed,
        }
    }

    /// Runs a synchronous codec on the caller if the keyspace can acquire
    /// shared execution capacity immediately. An uncharged body cannot wait.
    pub(crate) fn try_run_inline<T>(
        &self,
        keyspace_id: u32,
        codec: impl FnOnce() -> T,
    ) -> Option<T> {
        let ctx = self.registry.get(keyspace_id);
        let (_permit, _) = ctx.heavy_codec_limiter.acquire().now_or_never()?;
        Some(codec())
    }

    /// Runs a codec over stream inputs and returns outputs with processed
    /// bytes.
    ///
    /// Each input is checked for offload eligibility. Only streams with a
    /// keyspace can offload to a worker. Only inline codec bytes count toward
    /// cooperative checkpoints on the stream's polling task.
    ///
    /// Offloads acquire a backlog slot shared by all offloads in the keyspace
    /// before submission. When all slots are held, input polling pauses while
    /// completed results can still be received. A slot covers queued work and
    /// the wait for a shared execution permit, ending before codec execution.
    /// Online limit decreases do not cancel existing work. Results use an
    /// unbounded channel and can be delivered out of input order. The first
    /// eligible offload opens the channel.
    /// If submission is rejected, the polling task waits for execution capacity
    /// and returns the codec result directly. The pool handle is released
    /// before this wait.
    ///
    /// At input EOF, the producer releases its keyspace context and sender.
    /// Output then drains until every worker sender is dropped. Dropping
    /// output closes the receiver, allowing polled workers to stop before
    /// codec execution or cancel their execution-permit wait. A running
    /// synchronous codec is not interrupted.
    ///
    /// Constructing the stream does not consume input. Estimation, inline work,
    /// and worker submission happen as the returned stream is polled.
    ///
    /// This accepts only codec task types. An invalid task type
    /// yields one error and ends without polling input. Worker cancellation and
    /// dispatch errors are yielded as items; errors do not end this stream by
    /// themselves.
    pub fn codec_stream<C, I, O>(
        &self,
        keyspace_id: Option<u32>,
        codec_type: RpcTaskType,
        stream: impl Stream<Item = I> + Send + 'static,
        codec: C,
    ) -> impl Stream<Item = Result<(O, usize), RpcWorkerError>> + Send + 'static
    where
        C: CodecMethod<I, O> + Send + 'static,
        I: Send + 'static,
        O: Send + 'static,
    {
        if !codec_type.is_codec_task_type() {
            let err =
                RpcWorkerError::Internal(format!("invalid RPC codec task type {codec_type:?}"));
            return Either::Left(stream::once(future::ready(Err(err))));
        }

        let (stream_ctx, receiver) = StreamCodecContext::new();
        let mut stream_ctx = Some(stream_ctx);
        // Keep the context alive for the stream's input lifetime so single-call
        // offloads can reuse its limiters even if the stream only runs inline.
        let mut keyspace_ctx = keyspace_id.map(|id| self.registry.get(id));
        let mut processed_bytes = 0usize;
        let handle = self.clone();
        let inline = stream
            .map(Some)
            .chain(stream::once(future::ready(None)))
            .then(move |object| {
                let Some(input) = object else {
                    // The closure outlives input EOF, so release its context
                    // and sender explicitly. Workers retain their own senders.
                    drop(stream_ctx.take());
                    drop(keyspace_ctx.take());
                    #[cfg(feature = "failpoints")]
                    if codec_type == RpcTaskType::ServerDecode {
                        fail::fail_point!("rpc_worker_decode_stream_input_eof");
                    }
                    return Either::Left(future::ready(None));
                };

                let fut = handle.dispatch_codec_impl(
                    keyspace_id,
                    codec_type,
                    None,
                    None,
                    stream_ctx.as_mut(),
                    input,
                    &codec,
                );

                Either::Right(async move {
                    match fut.await {
                        Ok(result) => result.map(Ok),
                        Err(err) => Some(Err(err)),
                    }
                })
            })
            // Worker submission yields None; only inline work reaches the byte
            // window. Update it outside the async block to retain it across items.
            .then(move |result| {
                let size = match result.as_ref() {
                    Some(Ok((_, size))) => *size,
                    _ => 0,
                };
                let checkpoint = codec_check_reschedule(&mut processed_bytes, size);
                async move {
                    checkpoint.await;
                    result
                }
            });
        // If input reaches EOF without an offload, dropping the context closes
        // the handoff and ends this branch without opening a result channel.
        let results = stream::once(receiver)
            .filter_map(|receiver| {
                future::ready(
                    receiver
                        .ok()
                        .map(|mut receiver| stream::poll_fn(move |cx| receiver.poll_recv(cx))),
                )
            })
            .flatten()
            .map(Some);
        // Filter submission placeholders only after select, giving worker
        // results a polling opportunity between consecutive submissions.
        Either::Right(Box::pin(
            stream::select(inline, results).filter_map(future::ready),
        ))
    }

    /// Dispatches one input inline or to a low-priority RPC worker.
    ///
    /// Validates `codec_type` and estimates offload before returning. A missing
    /// keyspace ID selects inline execution. Polling the future performs
    /// inline work or acquires per-keyspace backlog capacity before
    /// submitting and awaiting a worker. Backlog capacity
    /// is shared with stream offloads and released after global execution
    /// capacity is acquired, before running the codec. If the strong pool state
    /// has been released, the caller waits for the same execution capacity and
    /// runs the selected offload inline.
    ///
    /// This accepts only codec task types. The future owns its
    /// input and weak dispatch state, borrowing neither this handle nor
    /// `codec`. Dropping it closes the oneshot receiver so queued workers and
    /// workers waiting for execution capacity can cancel before running.
    ///
    /// A worker attaches the metering tag while it runs the codec and adds the
    /// codec's CPU time to the metering CPU recorder, if any. Inline and
    /// fallback execution run in the caller's polls, which the caller's own
    /// accounting already covers.
    pub fn dispatch_codec<C, I, O>(
        &self,
        keyspace_id: Option<u32>,
        codec_type: RpcTaskType,
        task_id: Option<u64>,
        metering: Option<CodecTaskMetering>,
        input: I,
        codec: C,
    ) -> impl Future<Output = Result<(O, usize), RpcWorkerError>> + Send + 'static
    where
        C: CodecMethod<I, O> + Send + 'static,
        I: Send + 'static,
        O: Send + 'static,
    {
        let fut = self.dispatch_codec_impl(
            keyspace_id,
            codec_type,
            task_id,
            metering,
            None,
            input,
            &codec,
        );
        async move {
            // No collector was supplied, so successful execution must return its
            // result directly. Treat a violated internal contract as an error.
            fut.await?.ok_or_else(|| {
                RpcWorkerError::Internal("codec completed without producing a result".into())
            })
        }
    }

    /// Validates the task type and estimates offload before returning a future.
    ///
    /// Inline execution returns `Some((output, bytes))` when polled. Both
    /// offload modes acquire per-keyspace backlog capacity before
    /// submission and shared execution capacity before running the codec.
    /// Backlog capacity is released after execution admission, before codec
    /// execution.
    ///
    /// With a stream collector, accepted offloads return `None` and workers
    /// send results through the collector. Rejected submissions run on the
    /// caller after acquiring shared execution capacity and return `Some`
    /// directly. Accepted work dropped before execution sends cancellation
    /// through the collector. Single-call dispatch uses a oneshot collector,
    /// falls back on rejection, and awaits the result when accepted.
    /// Weak upgrade failure runs inline after acquiring shared execution
    /// capacity and returns `Some` directly in both modes.
    fn dispatch_codec_impl<C, I, O>(
        &self,
        keyspace_id: Option<u32>,
        codec_type: RpcTaskType,
        task_id: Option<u64>,
        metering: Option<CodecTaskMetering>,
        stream_ctx: Option<&mut StreamCodecContext<O>>,
        input: I,
        codec: &C,
    ) -> impl Future<Output = Result<Option<(O, usize)>, RpcWorkerError>> + Send + 'static
    where
        C: CodecMethod<I, O> + Send + 'static,
        I: Send + 'static,
        O: Send + 'static,
    {
        let is_codec_task = codec_type.is_codec_task_type();
        let offload_eligible = is_codec_task && codec.estimate_offload(&input);
        if !offload_eligible || keyspace_id.is_none() {
            return Either::Left(async move {
                if !is_codec_task {
                    return Err(RpcWorkerError::Internal(format!(
                        "invalid RPC codec task type {codec_type:?}"
                    )));
                }
                if offload_eligible {
                    RPC_WORKER_HEAVY_CODEC_OFFLOAD_SKIPPED_COUNTER_VEC
                        .with_label_values(&[codec_type.metric_type().label(), "no_keyspace"])
                        .inc();
                }
                Ok(Some(C::codec(input)))
            });
        }

        let keyspace_id = keyspace_id.unwrap();
        let keyspace_ctx = self.registry.get(keyspace_id);
        let codec = CodecGuard::new(
            codec_type,
            input,
            keyspace_ctx.heavy_codec_limiter.clone(),
            stream_ctx.map(|ctx| Either::Right(ctx.clone_collector())),
            get_keyspace_metrics(
                keyspace_id,
                self.metrics.as_ref(),
                self.metrics_key_resolver.clone(),
            )
            .map(|mut h| h.get()),
        );
        Either::Right(self.spawn_codec::<_, _, C>(keyspace_ctx, task_id, metering, codec))
    }

    /// Acquires keyspace backlog capacity before upgrading the pool handle.
    /// Stream work returns `None` after submission. Single-call work attaches
    /// a oneshot collector and awaits the worker's reply. If the pool has
    /// expired, or rejects submission, waits for execution capacity and
    /// returns the inline result directly.
    /// The strong pool reference is held only for submission.
    fn spawn_codec<I, O, C>(
        &self,
        ctx: Arc<KeyspaceContext>,
        task_id: Option<u64>,
        metering: Option<CodecTaskMetering>,
        mut guard: CodecGuard<I, O>,
    ) -> impl Future<Output = Result<Option<(O, usize)>, RpcWorkerError>> + Send + 'static
    where
        I: Send + 'static,
        O: Send + 'static,
        C: CodecMethod<I, O> + Send + 'static,
    {
        let keyspace_id = ctx.id;
        let this = self.clone();
        async move {
            // A permit owns only the semaphore. Keep the context alive too, so work
            // pending after stream EOF still shares the same registry entry.
            let (permit, waited_permit_duration) = {
                // Record offload entry before waiting; later cancellation or submission
                // failure leaves the entry and backlog sample recorded.
                if let Some(metrics) = guard.metrics.as_ref() {
                    // Backlog permit holders and waiters both count toward this
                    // keyspace's backlog. The counters are sampled separately.
                    let limiter = &ctx.heavy_codec_backlog_limiter;
                    let backlog = limiter.waiting() + limiter.in_use();
                    metrics.observe_rpc_worker_heavy_codec_entry(backlog);
                }
                ctx.heavy_codec_backlog_limiter.acquire().await
            };
            let permit = (ctx, permit);
            // Only the worker receives metering. Fallback uses the caller's
            // own tag and CPU accounting.
            let run_codec = move |guard: CodecGuard<I, O>, metering: Option<CodecTaskMetering>| async move {
                guard
                    .codec(waited_permit_duration, move |input| {
                        // Shared execution capacity has been acquired. Release the
                        // keyspace backlog permit and context before running the codec.
                        drop(permit);
                        let Some(CodecTaskMetering {
                            resource_tag,
                            cpu_recorder,
                        }) = metering
                        else {
                            return C::codec(input);
                        };
                        // Detach before the result is delivered to the caller.
                        let _tag_guard = resource_tag.attach();
                        let Some(cpu_recorder) = cpu_recorder else {
                            return C::codec(input);
                        };
                        let timer = ThreadTime::now();
                        let result = C::codec(input);
                        cpu_recorder.observe_poll_cpu_time(timer.elapsed());
                        result
                    })
                    .await
            };

            let Some(pool) = this.upgrade() else {
                RPC_WORKER_HEAVY_CODEC_OFFLOAD_SKIPPED_COUNTER_VEC
                    .with_label_values(&[
                        guard.codec_type.metric_type().label(),
                        "pool_unavailable",
                    ])
                    .inc();
                // Return the result directly because the caller runs the codec
                // after waiting for shared execution capacity.
                guard.remove_collector();
                return run_codec(guard, None).await;
            };

            let codec_type = guard.codec_type;
            let sync_result = (!guard.has_collector()).then(|| guard.attach_oneshot_collector());

            let (fut_tx, fut_rx) = oneshot::channel();
            // Transfer the codec future only after the pool accepts the task.
            let submitted = pool.spawn(
                keyspace_id,
                codec_type,
                CommandPri::Low,
                task_id,
                async move {
                    if let Ok(f) = fut_rx.await {
                        let _ = f.await;
                    }
                },
            );
            // The caller may run on this pool. Release the strong handle before
            // waiting for execution capacity or a result to avoid retaining its
            // own task queue across the wait.
            drop(pool);
            if submitted.is_err() {
                RPC_WORKER_HEAVY_CODEC_OFFLOAD_SKIPPED_COUNTER_VEC
                    .with_label_values(&[guard.codec_type.metric_type().label(), "spawn_fail"])
                    .inc();
                // Return the result directly because the caller runs the codec
                // after waiting for shared execution capacity.
                guard.remove_collector();
                return run_codec(guard, None).await;
            }
            // If an accepted worker was already dropped, send returns the
            // future. Dropping it releases the guard and reports cancellation.
            let _ = fut_tx.send(run_codec(guard, metering));
            match sync_result {
                Some(rx) => rx
                    .await
                    .map_err(|err| RpcWorkerError::Cancelled(err.to_string()))?
                    .map(Some),
                None => Ok(None),
            }
        }
    }

    /// Acquires a strong pool reference for submission and logs expiration once
    /// across clones of this handle.
    fn upgrade(&self) -> Option<Arc<RpcWorkerPoolInner<P>>> {
        self.inner.upgrade().or_else(|| {
            if !self.closed.load(Ordering::Acquire) && !self.closed.swap(true, Ordering::Release) {
                warn!("RPC worker pool has been closed, but a codec handle was still used.");
            }
            None
        })
    }
}

/// Adds actual inline codec bytes to the current checkpoint window.
///
/// Returns true at the threshold and resets the whole window, including any
/// overshoot. Saturation prevents input byte counts from wrapping the counter.
#[inline]
fn account_codec_bytes(processed_bytes: &mut usize, new_processed_bytes: usize) -> bool {
    *processed_bytes = processed_bytes.saturating_add(new_processed_bytes);
    if *processed_bytes < CODEC_CHECKPOINT_BYTES {
        return false;
    }
    *processed_bytes = 0;
    true
}

/// Updates the caller's byte window immediately and returns a checkpoint future
/// that borrows no state. The scheduling check runs when that future is polled.
#[inline]
pub fn codec_check_reschedule(
    processed_bytes: &mut usize,
    new_processed_bytes: usize,
) -> impl Future<Output = ()> + Send + 'static {
    let should_check_reschedule = account_codec_bytes(processed_bytes, new_processed_bytes);
    async move {
        if should_check_reschedule {
            tikv_util::cooperative_checkpoint().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::Cell,
        collections::VecDeque,
        panic::AssertUnwindSafe,
        pin::Pin,
        sync::mpsc,
        task::{Context, Poll},
        thread,
    };

    use futures::{
        FutureExt,
        executor::LocalPool,
        future::BoxFuture,
        task::{ArcWake, LocalSpawnExt, noop_waker_ref, waker_ref},
    };
    use parking_lot::{Condvar, Mutex};
    use tikv_util::{
        task_reschedule::PollRescheduleContextGuard,
        yatp_pool::{KeyspaceMetricsKey, RpcTaskMetricType, create_keyspace_metrics},
    };
    use tokio::sync::mpsc::{error::TryRecvError, unbounded_channel};

    use super::*;
    use crate::{rpc_worker::RpcWorkerPoolHandle, server::config::RpcWorkerConfig};

    impl KeyspaceContextRegistry {
        fn is_empty(&self) -> bool {
            self.registry.iter().all(|slot| slot.read().is_empty())
        }
    }

    struct DropSpy(Arc<AtomicUsize>);

    impl Drop for DropSpy {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct CodecGuardMetrics {
        pool_name: String,
        handle: Arc<KeyspaceInnerMetricsHandle>,
    }

    impl CodecGuardMetrics {
        fn new() -> Self {
            // Separate labels keep these tests independent when run in parallel.
            static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
            let pool_name = format!(
                "test-codec-guard-{}",
                NEXT_ID.fetch_add(1, Ordering::Relaxed)
            );
            let handle = create_keyspace_metrics(&pool_name, |_| None)
                .get_keyspace_metrics(KeyspaceMetricsKey::Keyspace(42));
            Self { pool_name, handle }
        }

        fn samples(&self, name: &str, task: Option<RpcTaskMetricType>) -> (u64, f64) {
            prometheus::gather()
                .into_iter()
                .find(|family| family.get_name() == name)
                .and_then(|family| {
                    family.get_metric().iter().find_map(|metric| {
                        let matches = |key: &str, value: &str| {
                            metric
                                .get_label()
                                .iter()
                                .any(|label| label.get_name() == key && label.get_value() == value)
                        };
                        (matches("name", &self.pool_name)
                            && matches("keyspace_id", "42")
                            && task.is_none_or(|task| matches("type", task.label())))
                        .then(|| {
                            let histogram = metric.get_histogram();
                            (histogram.get_sample_count(), histogram.get_sample_sum())
                        })
                    })
                })
                .unwrap_or_default()
        }

        fn assert_waits(&self, count: u64) {
            assert_eq!(
                self.samples(
                    "tikv_rpc_worker_heavy_codec_permit_wait_duration_seconds",
                    None
                )
                .0,
                count,
                "{}: completed permit waits",
                self.pool_name,
            );
        }

        fn assert_bytes(&self, task: RpcTaskMetricType, count: u64, bytes: f64) {
            assert_eq!(
                self.samples("tikv_rpc_worker_heavy_codec_bytes", Some(task)),
                (count, bytes),
                "{}: {} bytes",
                self.pool_name,
                task.label(),
            );
        }

        fn assert_untouched(&self) {
            self.assert_waits(0);
            for task in [
                RpcTaskMetricType::ServerDecode,
                RpcTaskMetricType::ServerEncode,
            ] {
                self.assert_bytes(task, 0, 0.0);
            }
        }

        fn assert_processed(&self, task: RpcTaskMetricType, bytes: usize, waits: u64) {
            self.assert_waits(waits);
            for kind in [
                RpcTaskMetricType::ServerDecode,
                RpcTaskMetricType::ServerEncode,
            ] {
                let (count, sum) = if kind == task {
                    (1, bytes as f64)
                } else {
                    (0, 0.0)
                };
                self.assert_bytes(kind, count, sum);
            }
        }
    }

    #[test]
    fn test_codec_guard_returns_result_without_a_collector() {
        for (task, metric) in [
            (RpcTaskType::ServerDecode, RpcTaskMetricType::ServerDecode),
            (RpcTaskType::ServerEncode, RpcTaskMetricType::ServerEncode),
        ] {
            for bytes in [0, 8] {
                let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
                let metrics = CodecGuardMetrics::new();
                let guard = CodecGuard::new(
                    task,
                    7,
                    semaphore.clone(),
                    None,
                    Some(metrics.handle.clone()),
                );
                assert!(!guard.has_collector());
                let result = guard
                    .codec(None, |input| {
                        assert_eq!(semaphore.in_use(), 1);
                        metrics.assert_untouched();
                        (input * 2, bytes)
                    })
                    .now_or_never()
                    .unwrap()
                    .unwrap();
                assert_eq!(result, Some((14, bytes)));
                assert_eq!(semaphore.in_use(), 0);
                assert_eq!(semaphore.waiting(), 0);
                metrics.assert_processed(metric, bytes, 0);
            }
        }
    }

    #[test]
    fn test_codec_guard_delivers_oneshot_result() {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let mut guard =
            CodecGuard::new(RpcTaskType::ServerDecode, 7, semaphore.clone(), None, None);
        assert!(!guard.has_collector());
        let rx = guard.attach_oneshot_collector();
        assert!(guard.has_collector());
        assert!(
            guard
                .codec(None, |input| (input * 2, 8))
                .now_or_never()
                .unwrap()
                .unwrap()
                .is_none()
        );
        assert_eq!(rx.now_or_never().unwrap().unwrap().unwrap(), (14, 8));
        assert_eq!(semaphore.in_use(), 0);
    }

    #[test]
    fn test_codec_guard_cancels_when_oneshot_receiver_closes() {
        for occupied in [false, true] {
            let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
            let held = occupied.then(|| semaphore.acquire().now_or_never().unwrap().0);
            let (tx, rx) = oneshot::channel();
            let guard = CodecGuard::<_, usize>::new(
                RpcTaskType::ServerEncode,
                7,
                semaphore.clone(),
                Some(Either::Left(tx)),
                None,
            );
            let mut work = Box::pin(guard.codec(None, |_| panic!("cancelled codec executed")));
            if occupied {
                assert!(work.as_mut().now_or_never().is_none());
                assert_eq!(semaphore.waiting(), 1);
            }
            drop(rx);
            drop(held);
            assert!(matches!(
                work.as_mut().now_or_never().unwrap(),
                Err(RpcWorkerError::Cancelled(_))
            ));
            assert_eq!(semaphore.waiting(), 0);
            assert_eq!(semaphore.in_use(), 0);
        }
    }

    #[test]
    fn test_codec_guard_drop_reports_oneshot_cancellation() {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let (tx, rx) = oneshot::channel();
        let guard = CodecGuard::<_, usize>::new(
            RpcTaskType::ServerDecode,
            7,
            semaphore,
            Some(Either::Left(tx)),
            None,
        );
        drop(guard);
        assert!(matches!(
            rx.now_or_never().unwrap().unwrap(),
            Err(RpcWorkerError::Cancelled(_))
        ));
    }

    #[test]
    fn test_codec_guard_sends_one_result_to_its_collector() {
        for (task, metric) in [
            (RpcTaskType::ServerDecode, RpcTaskMetricType::ServerDecode),
            (RpcTaskType::ServerEncode, RpcTaskMetricType::ServerEncode),
        ] {
            for bytes in [0, 8] {
                let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
                let metrics = CodecGuardMetrics::new();
                let (tx, mut rx) = unbounded_channel();
                let guard = CodecGuard::new(
                    task,
                    7,
                    semaphore.clone(),
                    Some(Either::Right(tx)),
                    Some(metrics.handle.clone()),
                );
                assert!(guard.has_collector());
                let result = guard
                    .codec(None, |input| {
                        assert_eq!(semaphore.in_use(), 1);
                        metrics.assert_untouched();
                        (input * 2, bytes)
                    })
                    .now_or_never()
                    .unwrap()
                    .unwrap();
                assert!(result.is_none());
                assert_eq!(rx.try_recv().unwrap().unwrap(), (14, bytes));
                assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
                assert_eq!(semaphore.in_use(), 0);
                metrics.assert_processed(metric, bytes, 0);
            }
        }
    }

    #[test]
    fn test_codec_guard_waits_for_capacity_then_delivers_result() {
        for with_collector in [false, true] {
            let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
            let (held, _) = semaphore.acquire().now_or_never().unwrap();
            let metrics = CodecGuardMetrics::new();
            let calls = AtomicUsize::new(0);
            let (tx, mut rx) = unbounded_channel();
            let guard = CodecGuard::new(
                RpcTaskType::ServerDecode,
                7,
                semaphore.clone(),
                with_collector.then_some(Either::Right(tx)),
                Some(metrics.handle.clone()),
            );
            let mut codec = Box::pin(guard.codec(None, |input| {
                calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(semaphore.in_use(), 1);
                metrics.assert_waits(1);
                metrics.assert_bytes(RpcTaskMetricType::ServerDecode, 0, 0.0);
                (input * 2, 8)
            }));
            assert!(codec.as_mut().now_or_never().is_none());
            assert!(codec.as_mut().now_or_never().is_none());
            assert_eq!(calls.load(Ordering::Relaxed), 0);
            assert_eq!(semaphore.waiting(), 1);
            metrics.assert_untouched();

            drop(held);
            let result = codec.as_mut().now_or_never().unwrap().unwrap();
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            if with_collector {
                assert!(result.is_none());
                assert_eq!(rx.try_recv().unwrap().unwrap(), (14, 8));
            } else {
                assert_eq!(result, Some((14, 8)));
            }
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
            assert_eq!(semaphore.waiting(), 0);
            assert_eq!(semaphore.in_use(), 0);
            metrics.assert_processed(RpcTaskMetricType::ServerDecode, 8, 1);
        }
    }

    #[test]
    fn test_codec_guard_drop_reports_cancellation_once() {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let metrics = CodecGuardMetrics::new();
        let drops = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = unbounded_channel();
        let guard = CodecGuard::<_, usize>::new(
            RpcTaskType::ServerDecode,
            DropSpy(drops.clone()),
            semaphore.clone(),
            Some(Either::Right(tx)),
            Some(metrics.handle.clone()),
        );
        drop(guard);
        assert!(matches!(
            rx.try_recv().unwrap(),
            Err(RpcWorkerError::Cancelled(_))
        ));
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
        assert_eq!(semaphore.in_use(), 0);
        assert_eq!(semaphore.waiting(), 0);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        metrics.assert_untouched();
    }

    #[test]
    fn test_codec_guard_dropped_during_admission_releases_its_waiter() {
        for with_collector in [false, true] {
            let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
            let (held, _) = semaphore.acquire().now_or_never().unwrap();
            let metrics = CodecGuardMetrics::new();
            let drops = Arc::new(AtomicUsize::new(0));
            let (tx, mut rx) = unbounded_channel();
            let guard = CodecGuard::<_, usize>::new(
                RpcTaskType::ServerDecode,
                DropSpy(drops.clone()),
                semaphore.clone(),
                with_collector.then_some(Either::Right(tx)),
                Some(metrics.handle.clone()),
            );
            let mut codec =
                Box::pin(guard.codec(None, |_| panic!("cancelled codec must not execute")));
            assert!(codec.as_mut().now_or_never().is_none());
            assert_eq!(semaphore.waiting(), 1);
            assert_eq!(drops.load(Ordering::Relaxed), 0);
            metrics.assert_untouched();

            drop(codec);
            if with_collector {
                assert!(matches!(
                    rx.try_recv().unwrap(),
                    Err(RpcWorkerError::Cancelled(_))
                ));
            }
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
            assert_eq!(semaphore.waiting(), 0);
            assert_eq!(semaphore.in_use(), 1);
            drop(held);
            assert_eq!(semaphore.in_use(), 0);
            assert_eq!(drops.load(Ordering::Relaxed), 1);
            metrics.assert_untouched();
        }
    }

    #[test]
    fn test_codec_guard_skips_execution_when_its_collector_closes() {
        for occupied in [false, true] {
            let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
            let metrics = CodecGuardMetrics::new();
            let drops = Arc::new(AtomicUsize::new(0));
            let held = occupied.then(|| semaphore.acquire().now_or_never().unwrap().0);
            let (tx, rx) = unbounded_channel();
            let guard = CodecGuard::<_, usize>::new(
                RpcTaskType::ServerDecode,
                DropSpy(drops.clone()),
                semaphore.clone(),
                Some(Either::Right(tx)),
                Some(metrics.handle.clone()),
            );
            let mut codec =
                Box::pin(guard.codec(None, |_| panic!("closed collector must skip codec")));
            if occupied {
                assert!(codec.as_mut().now_or_never().is_none());
                assert_eq!(semaphore.waiting(), 1);
                assert_eq!(drops.load(Ordering::Relaxed), 0);
            }

            // Cover closure during a wait and closure with a ready permit.
            drop(rx);
            assert!(matches!(
                codec.as_mut().now_or_never().unwrap(),
                Err(RpcWorkerError::Cancelled(_))
            ));
            assert_eq!(semaphore.waiting(), 0);
            assert_eq!(semaphore.in_use(), usize::from(occupied));
            drop(held);
            assert_eq!(semaphore.in_use(), 0);
            assert_eq!(drops.load(Ordering::Relaxed), 1);
            metrics.assert_untouched();
        }
    }

    #[test]
    fn test_codec_guard_remove_collector_disarms_cancellation_and_retains_input() {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let metrics = CodecGuardMetrics::new();
        let drops = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = unbounded_channel();
        let mut guard = CodecGuard::<_, usize>::new(
            RpcTaskType::ServerDecode,
            DropSpy(drops.clone()),
            semaphore.clone(),
            Some(Either::Right(tx)),
            Some(metrics.handle.clone()),
        );
        guard.remove_collector();
        assert!(!guard.has_collector());
        assert_eq!(drops.load(Ordering::Relaxed), 0);
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
        assert_eq!(semaphore.in_use(), 0);
        assert_eq!(semaphore.waiting(), 0);
        metrics.assert_untouched();
        drop(guard);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_codec_guard_prefers_closure_when_a_waiting_permit_becomes_ready() {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let (held, _) = semaphore.acquire().now_or_never().unwrap();
        let metrics = CodecGuardMetrics::new();
        let drops = Arc::new(AtomicUsize::new(0));
        let (tx, rx) = unbounded_channel();
        let guard = CodecGuard::<_, usize>::new(
            RpcTaskType::ServerDecode,
            DropSpy(drops.clone()),
            semaphore.clone(),
            Some(Either::Right(tx)),
            Some(metrics.handle.clone()),
        );
        let mut codec = Box::pin(guard.codec(None, |_| panic!("closed collector must skip codec")));
        assert!(codec.as_mut().now_or_never().is_none());
        assert_eq!(semaphore.waiting(), 1);

        // Both branches are ready on the next poll, after admission registered a
        // waiter.
        drop(held);
        drop(rx);
        assert!(matches!(
            codec.as_mut().now_or_never().unwrap(),
            Err(RpcWorkerError::Cancelled(_))
        ));
        assert_eq!(semaphore.waiting(), 0);
        assert_eq!(semaphore.in_use(), 0);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        metrics.assert_untouched();
        let (permit, wait) = semaphore.acquire().now_or_never().unwrap();
        assert!(wait.is_none());
        drop(permit);
        assert_eq!(semaphore.in_use(), 0);
    }

    #[test]
    fn test_codec_guard_dropped_before_poll_reports_cancellation() {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let metrics = CodecGuardMetrics::new();
        let drops = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = unbounded_channel();
        let guard = CodecGuard::<_, usize>::new(
            RpcTaskType::ServerDecode,
            DropSpy(drops.clone()),
            semaphore.clone(),
            Some(Either::Right(tx)),
            Some(metrics.handle.clone()),
        );
        let codec = guard.codec(None, |_| panic!("unpolled codec must not execute"));
        assert_eq!(drops.load(Ordering::Relaxed), 0);
        drop(codec);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        assert!(matches!(
            rx.try_recv().unwrap(),
            Err(RpcWorkerError::Cancelled(_))
        ));
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
        assert_eq!(semaphore.waiting(), 0);
        assert_eq!(semaphore.in_use(), 0);
        metrics.assert_untouched();
    }

    #[test]
    fn test_codec_guard_records_processed_bytes_when_delivery_fails() {
        // A failed send drops its output synchronously while execution still owns its
        // permit.
        struct Output {
            semaphore: CodecSemaphore,
            _drop_spy: DropSpy,
        }
        impl Drop for Output {
            fn drop(&mut self) {
                assert_eq!(self.semaphore.in_use(), 1);
            }
        }

        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let metrics = CodecGuardMetrics::new();
        let input_drops = Arc::new(AtomicUsize::new(0));
        let output_drops = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = unbounded_channel();
        let guard = CodecGuard::new(
            RpcTaskType::ServerEncode,
            DropSpy(input_drops.clone()),
            semaphore.clone(),
            Some(Either::Right(tx)),
            Some(metrics.handle.clone()),
        );
        let result = guard
            .codec(None, |input| {
                assert_eq!(semaphore.in_use(), 1);
                drop(input);
                rx.close();
                (
                    Output {
                        semaphore: semaphore.clone(),
                        _drop_spy: DropSpy(output_drops.clone()),
                    },
                    8,
                )
            })
            .now_or_never()
            .unwrap();
        assert!(matches!(result, Err(RpcWorkerError::Cancelled(_))));
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
        assert_eq!(input_drops.load(Ordering::Relaxed), 1);
        assert_eq!(output_drops.load(Ordering::Relaxed), 1);
        assert_eq!(semaphore.waiting(), 0);
        assert_eq!(semaphore.in_use(), 0);
        metrics.assert_processed(RpcTaskMetricType::ServerEncode, 8, 0);
    }

    #[test]
    fn test_codec_guard_transfers_output_ownership_to_its_collector() {
        for receive in [false, true] {
            let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
            let input_drops = Arc::new(AtomicUsize::new(0));
            let output_drops = Arc::new(AtomicUsize::new(0));
            let (tx, mut rx) = unbounded_channel();
            let guard = CodecGuard::new(
                RpcTaskType::ServerEncode,
                DropSpy(input_drops.clone()),
                semaphore.clone(),
                Some(Either::Right(tx)),
                None,
            );
            assert!(
                guard
                    .codec(None, |input| {
                        drop(input);
                        (DropSpy(output_drops.clone()), 8)
                    })
                    .now_or_never()
                    .unwrap()
                    .unwrap()
                    .is_none()
            );
            assert_eq!(input_drops.load(Ordering::Relaxed), 1);
            assert_eq!(output_drops.load(Ordering::Relaxed), 0);
            assert_eq!(semaphore.in_use(), 0);
            if receive {
                let output = rx.try_recv().unwrap().unwrap();
                drop(rx);
                assert_eq!(output_drops.load(Ordering::Relaxed), 0);
                drop(output);
            } else {
                drop(rx);
            }
            assert_eq!(output_drops.load(Ordering::Relaxed), 1);
        }
    }

    #[cfg(panic = "unwind")]
    #[test]
    fn test_codec_guard_unwinding_releases_capacity_without_recording_bytes() {
        for occupied in [false, true] {
            let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
            let held = occupied.then(|| semaphore.acquire().now_or_never().unwrap().0);
            let metrics = CodecGuardMetrics::new();
            let drops = Arc::new(AtomicUsize::new(0));
            let (tx, mut rx) = unbounded_channel();
            let guard = CodecGuard::<_, usize>::new(
                RpcTaskType::ServerDecode,
                DropSpy(drops.clone()),
                semaphore.clone(),
                Some(Either::Right(tx)),
                Some(metrics.handle.clone()),
            );
            let mut codec = Box::pin(
                AssertUnwindSafe(guard.codec(None, |_input| {
                    assert_eq!(semaphore.in_use(), 1);
                    panic!("test codec panic");
                }))
                .catch_unwind(),
            );
            if occupied {
                assert!(codec.as_mut().now_or_never().is_none());
                assert_eq!(semaphore.waiting(), 1);
            }
            drop(held);
            let panic = codec
                .as_mut()
                .now_or_never()
                .unwrap()
                .expect_err("codec must panic");
            assert_eq!(panic.downcast_ref::<&str>(), Some(&"test codec panic"));
            assert_eq!(drops.load(Ordering::Relaxed), 1);
            assert_eq!(semaphore.in_use(), 0);
            assert_eq!(semaphore.waiting(), 0);
            metrics.assert_waits(u64::from(occupied));
            metrics.assert_bytes(RpcTaskMetricType::ServerDecode, 0, 0.0);
            metrics.assert_bytes(RpcTaskMetricType::ServerEncode, 0, 0.0);
            // Input was consumed before the panic, so Drop closes the channel without a
            // cancellation reply.
            assert!(matches!(rx.try_recv(), Err(TryRecvError::Disconnected)));
        }
    }

    thread_local! {
        static IN_WORKER: Cell<bool> = const { Cell::new(false) };
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Submission {
        keyspace: u32,
        kind: RpcTaskType,
        priority: CommandPri,
        task_id: Option<u64>,
    }

    struct Task {
        submission: Submission,
        future: BoxFuture<'static, ()>,
    }

    impl Task {
        fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
            let previous = IN_WORKER.with(|flag| flag.replace(true));
            defer!({
                IN_WORKER.with(|flag| flag.set(previous));
            });
            self.future.as_mut().poll(cx)
        }
    }

    #[derive(Default)]
    struct MockState {
        tasks: VecDeque<Task>,
        submissions: Vec<Submission>,
        stopped: bool,
        reject_next: bool,
        drop_next_during_submit: bool,
    }

    // The backend intentionally is not Clone: cloning dispatch handles must only
    // clone their Arc/Weak references, never the backend or its task queue.
    struct MockPool {
        state: Arc<Mutex<MockState>>,
        metrics: Option<Arc<KeyspaceMetrics>>,
        resolver: KeyspaceMetricsKeyResolver,
    }

    #[derive(Clone)]
    struct Control(Arc<Mutex<MockState>>);

    impl RpcWorkerPool for MockPool {
        fn spawn<F>(
            &self,
            keyspace: u32,
            kind: RpcTaskType,
            priority: CommandPri,
            task_id: Option<u64>,
            future: F,
        ) -> Result<(), RpcWorkerError>
        where
            F: Future<Output = ()> + Send + 'static,
        {
            let mut state = self.state.lock();
            let submission = Submission {
                keyspace,
                kind,
                priority,
                task_id,
            };
            state.submissions.push(submission.clone());
            if state.stopped || std::mem::take(&mut state.reject_next) {
                return Err(RpcWorkerError::Internal("mock rejected task".into()));
            }
            if std::mem::take(&mut state.drop_next_during_submit) {
                // A worker can discard accepted work before the submitter resumes.
                return Ok(());
            }
            state.tasks.push_back(Task {
                submission,
                future: future.boxed(),
            });
            Ok(())
        }

        fn keyspace_metrics(&self) -> Option<&Arc<KeyspaceMetrics>> {
            self.metrics.as_ref()
        }
        fn get_metrics_key_resolver(&self) -> KeyspaceMetricsKeyResolver {
            self.resolver.clone()
        }
    }

    impl Control {
        fn poll_task(&self, mut task: Task) -> bool {
            // Poll outside the queue lock: a parent task may submit a codec child.
            let ready = task
                .poll(&mut Context::from_waker(noop_waker_ref()))
                .is_ready();
            if !ready {
                let mut state = self.0.lock();
                if !state.stopped {
                    state.tasks.push_back(task);
                    return false;
                }
                drop(state);
            }
            ready
        }

        fn poll_one(&self, kind: RpcTaskType) -> bool {
            let task = {
                let mut state = self.0.lock();
                let position = state
                    .tasks
                    .iter()
                    .position(|task| task.submission.kind == kind)
                    .expect("missing mock task");
                state.tasks.remove(position).unwrap()
            };
            self.poll_task(task)
        }

        fn tick(&self) {
            let tasks = std::mem::take(&mut self.0.lock().tasks);
            for task in tasks {
                self.poll_task(task);
            }
        }

        fn shutdown(&self) {
            let tasks = {
                let mut state = self.0.lock();
                state.stopped = true;
                std::mem::take(&mut state.tasks)
            };
            // Destruction may deliver replies or wake parents, so do not hold the lock.
            drop(tasks);
        }
    }

    fn config(concurrency: usize, backlog: usize) -> RpcWorkerRuntimeConfig {
        RpcWorkerRuntimeConfig::new(
            &RpcWorkerConfig {
                heavy_codec_max_concurrency: Some(concurrency),
                heavy_codec_backlog_limit_per_keyspace: backlog,
                ..Default::default()
            },
            4,
        )
    }

    fn backend() -> (MockPool, Control) {
        let state = Arc::new(Mutex::new(MockState::default()));
        (
            MockPool {
                state: state.clone(),
                metrics: None,
                resolver: Arc::new(KeyspaceMetricsKey::Keyspace),
            },
            Control(state),
        )
    }

    fn pool(concurrency: usize, backlog: usize) -> (Control, RpcWorkerPoolHandle<MockPool>) {
        let (backend, control) = backend();
        (
            control,
            RpcWorkerPoolHandle::new(backend, &config(concurrency, backlog)),
        )
    }

    fn drive<F: Future>(control: &Control, future: F) -> F::Output {
        let mut future = Box::pin(future);
        for _ in 0..4096 {
            if let Some(result) = future.as_mut().now_or_never() {
                return result;
            }
            control.tick();
        }
        panic!("mock operation did not make progress");
    }

    #[derive(Default)]
    struct Records {
        executions: Mutex<Vec<Output>>,
        dropped: AtomicUsize,
        running: AtomicUsize,
        maximum: AtomicUsize,
    }

    #[derive(Debug, PartialEq, Eq)]
    struct Output {
        id: u32,
        worker: bool,
    }

    #[derive(Default)]
    struct Gate {
        open: Mutex<bool>,
        changed: Condvar,
    }
    impl Gate {
        fn wait(&self) {
            let mut open = self.open.lock();
            while !*open {
                self.changed.wait(&mut open);
            }
        }
        fn release(&self) {
            *self.open.lock() = true;
            self.changed.notify_all();
        }
    }

    struct Work {
        id: u32,
        heavy: bool,
        bytes: usize,
        records: Arc<Records>,
        gate: Option<Arc<Gate>>,
        started: Option<mpsc::Sender<u32>>,
        admission: Option<(CodecSemaphore, CodecSemaphore, usize)>,
    }
    impl Work {
        fn new(id: u32, heavy: bool, bytes: usize, records: &Arc<Records>) -> Self {
            Self {
                id,
                heavy,
                bytes,
                records: records.clone(),
                gate: None,
                started: None,
                admission: None,
            }
        }
    }
    impl Drop for Work {
        fn drop(&mut self) {
            self.records.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    struct TestCodec {
        estimates: Arc<AtomicUsize>,
        enabled: Arc<AtomicBool>,
        forbid_estimation: bool,
    }
    impl TestCodec {
        fn new() -> Self {
            Self {
                estimates: Arc::new(AtomicUsize::new(0)),
                enabled: Arc::new(AtomicBool::new(true)),
                forbid_estimation: false,
            }
        }
    }
    impl CodecMethod<Work, Output> for TestCodec {
        fn estimate_offload(&self, input: &Work) -> bool {
            assert!(!self.forbid_estimation, "unexpected offload estimation");
            self.estimates.fetch_add(1, Ordering::Relaxed);
            input.heavy && self.enabled.load(Ordering::Relaxed)
        }
        fn codec(input: Work) -> (Output, usize) {
            let worker = IN_WORKER.with(Cell::get);
            if let Some((backlog, execution, other_slots)) = input.admission.as_ref() {
                assert!(worker);
                // Other queued offloads for this keyspace may still own slots.
                assert!(
                    backlog.in_use() <= *other_slots,
                    "this codec's backlog slot must end before execution"
                );
                assert!(execution.in_use() > 0, "execution must own a global permit");
            }
            let running = input.records.running.fetch_add(1, Ordering::Relaxed) + 1;
            input.records.maximum.fetch_max(running, Ordering::Relaxed);
            defer!({
                input.records.running.fetch_sub(1, Ordering::Relaxed);
            });
            input.records.executions.lock().push(Output {
                id: input.id,
                worker,
            });
            if let Some(started) = input.started.as_ref() {
                started.send(input.id).unwrap();
            }
            if let Some(gate) = input.gate.as_ref() {
                assert!(worker, "gated heavy codec ran inline");
                gate.wait();
            }
            (
                Output {
                    id: input.id,
                    worker,
                },
                input.bytes,
            )
        }
    }

    fn input_stream(
        items: Vec<Work>,
        open: bool,
        consumed: Arc<AtomicUsize>,
        dropped: Arc<AtomicUsize>,
    ) -> impl Stream<Item = Work> + Send + 'static {
        let mut items = VecDeque::from(items);
        let keep_alive = DropSpy(dropped);
        stream::poll_fn(move |_| {
            let _keep_alive = &keep_alive;
            if let Some(item) = items.pop_front() {
                consumed.fetch_add(1, Ordering::Relaxed);
                Poll::Ready(Some(item))
            } else if open {
                Poll::Pending
            } else {
                Poll::Ready(None)
            }
        })
    }

    #[test]
    fn test_pool_handle_forwards_submission_and_rejection() {
        let (control, rpc) = pool(1, 1);
        let cloned = rpc.clone();
        assert!(
            rpc.codec_handle()
                .inner
                .ptr_eq(&cloned.codec_handle().inner)
        );
        drop(rpc);
        let rpc = cloned;
        for task_id in [None, Some(99)] {
            let ran = Arc::new(AtomicBool::new(false));
            let seen = ran.clone();
            rpc.spawn(
                42,
                RpcTaskType::StreamSend,
                CommandPri::High,
                task_id,
                async move {
                    seen.store(true, Ordering::Relaxed);
                },
            )
            .unwrap();
            assert!(!ran.load(Ordering::Relaxed));
            assert_eq!(
                control.0.lock().submissions.last().unwrap(),
                &Submission {
                    keyspace: 42,
                    kind: RpcTaskType::StreamSend,
                    priority: CommandPri::High,
                    task_id
                }
            );
            control.tick();
            assert!(ran.load(Ordering::Relaxed));
        }
        control.0.lock().reject_next = true;
        assert!(
            matches!(rpc.spawn(1, RpcTaskType::StreamRecv, CommandPri::Normal, None, async {}), Err(RpcWorkerError::Internal(message)) if message == "mock rejected task")
        );
    }

    #[test]
    fn test_dispatch_rejects_transport_types_without_estimation_or_execution() {
        for kind in [RpcTaskType::StreamRecv, RpcTaskType::StreamSend] {
            let (control, rpc) = pool(1, 1);
            let records = Arc::new(Records::default());
            let mut codec = TestCodec::new();
            codec.forbid_estimation = true;
            let handle = rpc.codec_handle();
            let result = handle.dispatch_codec(
                Some(42),
                kind,
                None,
                None,
                Work::new(0, true, 8, &records),
                codec,
            );
            assert!(matches!(
                result.now_or_never().unwrap(),
                Err(RpcWorkerError::Internal(_))
            ));
            assert!(control.0.lock().submissions.is_empty());
            assert!(handle.registry.slot(42).read().is_empty());
            assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
        }
    }

    #[test]
    fn test_dispatch_selects_inline_or_worker_and_owns_its_inputs() {
        for heavy in [false, true] {
            let (control, rpc) = pool(1, 1);
            let records = Arc::new(Records::default());
            let codec = TestCodec::new();
            let estimates = codec.estimates.clone();
            let handle = rpc.codec_handle();
            let result = handle.dispatch_codec(
                Some(42),
                RpcTaskType::ServerEncode,
                Some(9),
                None,
                Work::new(4, heavy, 17, &records),
                codec,
            );
            drop(handle);
            assert_eq!(estimates.load(Ordering::Relaxed), 1);
            assert!(records.executions.lock().is_empty());
            let (output, bytes) = drive(&control, result).unwrap();
            assert_eq!(
                output,
                Output {
                    id: 4,
                    worker: heavy
                }
            );
            assert_eq!(bytes, 17);
            assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
            assert_eq!(control.0.lock().submissions.len(), usize::from(heavy));
            if heavy {
                assert_eq!(
                    control.0.lock().submissions[0],
                    Submission {
                        keyspace: 42,
                        kind: RpcTaskType::ServerEncode,
                        priority: CommandPri::Low,
                        task_id: Some(9)
                    }
                );
            }
        }
    }

    /// Records its input as network output of the resource tag attached on the
    /// thread that runs it.
    struct MeteredCodec;
    impl CodecMethod<u64, ()> for MeteredCodec {
        fn estimate_offload(&self, _: &u64) -> bool {
            true
        }
        fn codec(bytes: u64) -> ((), usize) {
            resource_metering::record_network_out_bytes(bytes);
            ((), bytes as usize)
        }
    }

    /// Sums network output bytes by resource group tag.
    #[derive(Clone, Default)]
    struct NetworkOutCollector(Arc<Mutex<HashMap<Vec<u8>, u64>>>);
    impl resource_metering::Collector for NetworkOutCollector {
        fn collect(&self, records: Arc<resource_metering::RawRecords>) {
            let mut bytes = self.0.lock();
            for (tag, record) in &records.records {
                *bytes.entry(tag.extra_attachment().to_vec()).or_default() +=
                    record.network_out_bytes;
            }
        }
    }
    impl NetworkOutCollector {
        /// Waits until the recorder has harvested `bytes` for `group_tag`.
        fn wait_for(&self, group_tag: &[u8], bytes: u64) {
            let deadline = Instant::now() + Duration::from_secs(10);
            while self.0.lock().get(group_tag).copied().unwrap_or_default() != bytes {
                assert!(Instant::now() < deadline, "{:?}", self.0.lock());
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    /// Counts the CPU samples recorded for a request.
    #[derive(Debug, Default)]
    struct CpuSampleCounter(AtomicUsize);
    impl ReadPoolTaskPollCpuRecorder for CpuSampleCounter {
        fn observe_poll_cpu_time(&self, _: Duration) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn test_offloaded_codec_is_charged_to_the_request() {
        let (_, registration, tag_factory, recorder) =
            resource_metering::init_recorder(10, true, true);
        let _stop_recorder = tikv_util::DeferContext::new(move || recorder.stop_worker());
        let collector = NetworkOutCollector::default();
        let _registration = registration.register(Box::new(collector.clone()), false);
        let new_tag = |group_tag: &[u8]| {
            let mut ctx = kvproto::kvrpcpb::Context::default();
            ctx.set_resource_group_tag(group_tag.to_vec());
            tag_factory.new_tag(&ctx)
        };
        // The mock pool runs codec tasks on this thread. The recorder keeps a
        // thread's records only after its first harvest of that thread, so
        // keep a tag attached until a record has been harvested.
        let warmup = new_tag(b"warmup").attach();
        resource_metering::record_network_out_bytes(1);
        collector.wait_for(b"warmup", 1);
        drop(warmup);

        let (control, rpc) = pool(1, 1);
        let handle = rpc.codec_handle();
        let cpu_samples = Arc::new(CpuSampleCounter::default());
        let metering = CodecTaskMetering {
            resource_tag: new_tag(b"request"),
            cpu_recorder: Some(cpu_samples.clone()),
        };
        // A worker runs the codec under the request's tag and records its CPU
        // for the request.
        let offloaded = handle.dispatch_codec(
            Some(42),
            RpcTaskType::RemoteCopDecode,
            None,
            Some(metering.clone()),
            7,
            MeteredCodec,
        );
        drive(&control, offloaded).unwrap();
        assert_eq!(control.0.lock().submissions.len(), 1);
        assert_eq!(cpu_samples.0.load(Ordering::SeqCst), 1);

        // A rejected submission runs on the caller, which keeps its own tag
        // and records the CPU in its own polls. Attaching the request's tag
        // there would nest tags and panic, and recording the CPU again would
        // count it twice.
        let caller = new_tag(b"caller").attach();
        control.0.lock().reject_next = true;
        let fallback = handle.dispatch_codec(
            Some(42),
            RpcTaskType::RemoteCopDecode,
            None,
            Some(metering),
            11,
            MeteredCodec,
        );
        drive(&control, fallback).unwrap();
        drop(caller);
        assert_eq!(control.0.lock().submissions.len(), 2);
        assert_eq!(cpu_samples.0.load(Ordering::SeqCst), 1);

        collector.wait_for(b"request", 7);
        collector.wait_for(b"caller", 11);
    }

    #[test]
    fn test_stream_dispatch_does_not_borrow_the_collector_or_handle() {
        let (control, rpc) = pool(1, 2);
        let handle = rpc.codec_handle();
        let records = Arc::new(Records::default());
        let codec = TestCodec::new();
        let (mut context, mut receiver) = StreamCodecContext::new();
        assert!(context.collector.is_none());
        assert!(receiver.try_recv().unwrap().is_none());
        let inline = handle.dispatch_codec_impl(
            Some(42),
            RpcTaskType::ServerDecode,
            None,
            None,
            Some(&mut context),
            Work::new(0, false, 1, &records),
            &codec,
        );
        assert!(handle.registry.is_empty());
        assert!(inline.now_or_never().unwrap().unwrap().is_some());
        assert!(context.collector.is_none());
        assert!(receiver.try_recv().unwrap().is_none());
        let (held, _) = handle
            .registry
            .heavy_codec_limiter
            .acquire()
            .now_or_never()
            .unwrap();
        let first = handle.dispatch_codec_impl(
            Some(42),
            RpcTaskType::ServerDecode,
            None,
            None,
            Some(&mut context),
            Work::new(1, true, 8, &records),
            &codec,
        );
        let mut rx = receiver.try_recv().unwrap().unwrap();
        let keyspace_ctx = handle.registry.get(42);
        let ctx = Arc::downgrade(&keyspace_ctx);
        assert!(
            first.now_or_never().unwrap().unwrap().is_none(),
            "stream submission must not wait for execution"
        );
        assert!(!control.poll_one(RpcTaskType::ServerDecode));
        drop(held);
        control.tick();
        assert_eq!(rx.try_recv().unwrap().unwrap().0.id, 1);
        let second = handle.dispatch_codec_impl(
            Some(42),
            RpcTaskType::ServerEncode,
            None,
            None,
            Some(&mut context),
            Work::new(2, true, 8, &records),
            &codec,
        );
        assert!(context.receiver_tx.is_none());
        assert!(Arc::ptr_eq(
            &ctx.upgrade().unwrap(),
            &handle.registry.get(42)
        ));
        assert!(second.now_or_never().unwrap().unwrap().is_none());
        let other_handle = rpc.codec_handle();
        let (mut other_context, _other_rx) = StreamCodecContext::new();
        let unpolled = other_handle.dispatch_codec_impl(
            Some(42),
            RpcTaskType::ServerEncode,
            None,
            None,
            Some(&mut other_context),
            Work::new(3, true, 8, &records),
            &codec,
        );
        assert!(Arc::ptr_eq(
            &ctx.upgrade().unwrap(),
            &other_handle.registry.get(42),
        ));
        drop(unpolled);
        drop(other_context);
        drop(other_handle);
        drop(context);
        drop(keyspace_ctx);
        drop(codec);
        drop(handle);
        assert!(
            ctx.upgrade().is_some(),
            "queued worker must keep its admission context alive"
        );
        control.tick();
        assert_eq!(rx.try_recv().unwrap().unwrap().0.id, 2);
        assert!(ctx.upgrade().is_none());
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
        ));
    }

    #[test]
    fn test_expired_submission_waits_for_execution_capacity_before_inline_fallback() {
        struct FallbackInput {
            work: Work,
            backlog: CodecSemaphore,
            execution: CodecSemaphore,
        }

        struct FallbackCodec;

        impl CodecMethod<FallbackInput, Output> for FallbackCodec {
            fn estimate_offload(&self, input: &FallbackInput) -> bool {
                input.work.heavy
            }

            fn codec(input: FallbackInput) -> (Output, usize) {
                // Backlog capacity ends only after execution admission succeeds.
                assert_eq!(input.backlog.in_use(), 0);
                assert_eq!(input.execution.in_use(), 1);
                TestCodec::codec(input.work)
            }
        }

        let skipped = RPC_WORKER_HEAVY_CODEC_OFFLOAD_SKIPPED_COUNTER_VEC
            .with_label_values(&["server_encode", "pool_unavailable"]);
        for collector in [false, true] {
            let (control, rpc) = pool(1, 1);
            let handle = rpc.codec_handle();
            let records = Arc::new(Records::default());
            let codec = FallbackCodec;
            let ctx = handle.registry.get(42);
            let (mut context, mut receiver) = StreamCodecContext::new();
            let (held, _) = handle
                .registry
                .heavy_codec_limiter
                .acquire()
                .now_or_never()
                .unwrap();
            let mut result = Box::pin(handle.dispatch_codec_impl(
                Some(42),
                RpcTaskType::ServerEncode,
                None,
                None,
                collector.then_some(&mut context),
                FallbackInput {
                    work: Work::new(1, true, 8, &records),
                    backlog: ctx.heavy_codec_backlog_limiter.clone(),
                    execution: handle.registry.heavy_codec_limiter.clone(),
                },
                &codec,
            ));
            let mut rx = receiver.try_recv().unwrap();
            assert_eq!(rx.is_some(), collector);
            drop(rpc);
            let skipped_before = skipped.get();

            // Fallback keeps its backlog slot while waiting locally for execution
            // capacity, without submitting a worker or delivering a channel reply.
            assert!(result.as_mut().now_or_never().is_none());
            assert_eq!(skipped.get(), skipped_before + 1);
            assert!(result.as_mut().now_or_never().is_none());
            assert_eq!(skipped.get(), skipped_before + 1);
            assert_eq!(ctx.heavy_codec_backlog_limiter.in_use(), 1);
            assert_eq!(handle.registry.heavy_codec_limiter.waiting(), 1);
            assert!(records.executions.lock().is_empty());
            assert!(control.0.lock().submissions.is_empty());
            if let Some(rx) = rx.as_mut() {
                assert!(matches!(
                    rx.try_recv(),
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty)
                ));
            }

            drop(held);
            let (output, bytes) = result.as_mut().now_or_never().unwrap().unwrap().unwrap();
            assert_eq!(skipped.get(), skipped_before + 1);
            assert_eq!(
                output,
                Output {
                    id: 1,
                    worker: false
                }
            );
            assert_eq!(bytes, 8);
            assert_eq!(records.executions.lock().len(), 1);
            assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
            assert!(control.0.lock().submissions.is_empty());
            assert_eq!(ctx.heavy_codec_backlog_limiter.in_use(), 0);
            assert_eq!(handle.registry.heavy_codec_limiter.in_use(), 0);
            assert_eq!(handle.registry.heavy_codec_limiter.waiting(), 0);
            drop(context);
            if let Some(rx) = rx.as_mut() {
                assert!(matches!(
                    rx.try_recv(),
                    Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
                ));
            }
        }
    }

    #[test]
    fn test_stream_validates_before_polling_and_uses_shared_inline_dispatch() {
        for kind in [RpcTaskType::StreamRecv, RpcTaskType::StreamSend] {
            let (control, rpc) = pool(1, 1);
            let records = Arc::new(Records::default());
            let consumed = Arc::new(AtomicUsize::new(0));
            let source = input_stream(
                vec![Work::new(1, true, 8, &records)],
                false,
                consumed.clone(),
                Arc::default(),
            );
            let mut codec = TestCodec::new();
            codec.forbid_estimation = true;
            let mut output = Box::pin(rpc.codec_handle().codec_stream(None, kind, source, codec));
            assert_eq!(consumed.load(Ordering::Relaxed), 0);
            assert!(matches!(
                output.next().now_or_never().unwrap().unwrap(),
                Err(RpcWorkerError::Internal(_))
            ));
            assert!(output.next().now_or_never().unwrap().is_none());
            assert_eq!(consumed.load(Ordering::Relaxed), 0);
            assert!(control.0.lock().submissions.is_empty());
        }
        for keyspace in [None, Some(0), Some(42)] {
            let (control, rpc) = pool(1, 1);
            let handle = rpc.codec_handle();
            let records = Arc::new(Records::default());
            let consumed = Arc::new(AtomicUsize::new(0));
            let codec = TestCodec::new();
            codec.enabled.store(keyspace.is_none(), Ordering::Relaxed);
            let estimates = codec.estimates.clone();
            let source = input_stream(
                vec![
                    Work::new(1, true, 0, &records),
                    Work::new(2, false, 8, &records),
                ],
                false,
                consumed.clone(),
                Arc::default(),
            );
            let output = handle.codec_stream(keyspace, RpcTaskType::ServerDecode, source, codec);
            assert_eq!(consumed.load(Ordering::Relaxed), 0);
            assert_eq!(estimates.load(Ordering::Relaxed), 0);
            let result = drive(&control, output.collect::<Vec<_>>());
            assert_eq!(
                result
                    .into_iter()
                    .map(|item| item.unwrap())
                    .collect::<Vec<_>>(),
                vec![
                    (
                        Output {
                            id: 1,
                            worker: false
                        },
                        0
                    ),
                    (
                        Output {
                            id: 2,
                            worker: false
                        },
                        8
                    )
                ]
            );
            assert_eq!(estimates.load(Ordering::Relaxed), 2);
            assert!(control.0.lock().submissions.is_empty());
            assert!(handle.registry.is_empty());
            let empty = handle.codec_stream(
                keyspace,
                RpcTaskType::ServerEncode,
                stream::empty::<Work>(),
                TestCodec::new(),
            );
            assert!(drive(&control, empty.collect::<Vec<_>>()).is_empty());
        }
    }

    #[test]
    fn test_single_dispatch_without_keyspace_counts_skipped_offload_on_poll() {
        let (control, rpc) = pool(1, 1);
        let handle = rpc.codec_handle();
        let records = Arc::new(Records::default());
        let skipped = RPC_WORKER_HEAVY_CODEC_OFFLOAD_SKIPPED_COUNTER_VEC
            .with_label_values(&["server_encode", "no_keyspace"]);
        let skipped_before = skipped.get();
        let dispatch = |id, heavy| {
            handle.dispatch_codec(
                None,
                RpcTaskType::ServerEncode,
                None,
                None,
                Work::new(id, heavy, 8, &records),
                TestCodec::new(),
            )
        };

        drop(dispatch(0, true));
        assert_eq!(skipped.get(), skipped_before);
        assert!(records.executions.lock().is_empty());

        for (id, heavy) in [(1, false), (2, true)] {
            let (output, bytes) = dispatch(id, heavy).now_or_never().unwrap().unwrap();
            assert_eq!(output, Output { id, worker: false });
            assert_eq!(bytes, 8);
            assert_eq!(skipped.get(), skipped_before + u64::from(heavy));
        }
        assert!(control.0.lock().submissions.is_empty());
        assert!(handle.registry.is_empty());
    }

    #[test]
    fn test_mixed_stream_processes_every_item_and_small_work_bypasses_execution_limit() {
        for keyspace in [0, 42] {
            let (control, rpc) = pool(1, 3);
            let handle = rpc.codec_handle();
            let records = Arc::new(Records::default());
            let (held, _) = handle
                .registry
                .heavy_codec_limiter
                .acquire()
                .now_or_never()
                .unwrap();
            let source = stream::iter(
                (0..4)
                    .map(|id| Work::new(id, id % 2 == 0, id as usize + 1, &records))
                    .collect::<Vec<_>>(),
            );
            let mut output = Box::pin(handle.codec_stream(
                Some(keyspace),
                RpcTaskType::ServerDecode,
                source,
                TestCodec::new(),
            ));
            let mut results = Vec::new();
            for id in [1, 3] {
                let result = output.next().now_or_never().unwrap().unwrap().unwrap();
                assert_eq!(result.0, Output { id, worker: false });
                results.push(result);
                control.tick();
            }
            assert!(output.next().now_or_never().is_none());
            assert_eq!(handle.registry.heavy_codec_limiter.waiting(), 2);
            assert_eq!(records.executions.lock().len(), 2);
            drop(held);
            results.extend(
                drive(&control, output.by_ref().collect::<Vec<_>>())
                    .into_iter()
                    .map(Result::unwrap),
            );
            results.sort_by_key(|(output, _)| output.id);
            assert_eq!(results.len(), 4);
            for (id, (output, bytes)) in results.into_iter().enumerate() {
                assert_eq!(
                    output,
                    Output {
                        id: id as u32,
                        worker: id % 2 == 0
                    }
                );
                assert_eq!(bytes, id + 1);
            }
            assert_eq!(records.dropped.load(Ordering::Relaxed), 4);
            assert_eq!(handle.registry.heavy_codec_limiter.in_use(), 0);
        }
    }

    #[test]
    fn test_global_codec_concurrency_is_shared_across_streams_and_keyspaces() {
        let (control, rpc) = pool(2, 8);
        let handle = rpc.codec_handle();
        let records = Arc::new(Records::default());
        let gate = Arc::new(Gate::default());
        let (started_tx, started_rx) = mpsc::channel();
        let mut contexts = Vec::new();
        let mut streams = Vec::new();
        for (index, kind) in [RpcTaskType::ServerDecode, RpcTaskType::ServerEncode]
            .iter()
            .copied()
            .enumerate()
        {
            let keyspace = 42 + index as u32;
            let ctx = handle.registry.get(keyspace);
            let items = (0..2)
                .map(|offset| {
                    let mut input = Work::new(index as u32 * 2 + offset, true, 8, &records);
                    input.gate = Some(gate.clone());
                    input.started = Some(started_tx.clone());
                    input.admission = Some((
                        ctx.heavy_codec_backlog_limiter.clone(),
                        handle.registry.heavy_codec_limiter.clone(),
                        1,
                    ));
                    input
                })
                .collect::<Vec<_>>();
            contexts.push(ctx);
            let mut output = Box::pin(rpc.codec_handle().codec_stream(
                Some(keyspace),
                kind,
                stream::iter(items),
                TestCodec::new(),
            ));
            assert!(output.next().now_or_never().is_none());
            streams.push(output);
        }
        let (polled_tx, polled_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            // Always unblock synchronous bodies, including if an assertion fails.
            defer!({
                gate.release();
            });
            for kind in [
                RpcTaskType::ServerDecode,
                RpcTaskType::ServerDecode,
                RpcTaskType::ServerEncode,
                RpcTaskType::ServerEncode,
            ] {
                let control = control.clone();
                let polled = polled_tx.clone();
                scope.spawn(move || {
                    polled.send(control.poll_one(kind)).unwrap();
                });
            }
            for _ in 0..2 {
                started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            for _ in 0..2 {
                assert!(!polled_rx.recv_timeout(Duration::from_secs(5)).unwrap());
            }
            assert_eq!(records.running.load(Ordering::Relaxed), 2);
            assert_eq!(handle.registry.heavy_codec_limiter.in_use(), 2);
            assert_eq!(handle.registry.heavy_codec_limiter.waiting(), 2);
            gate.release();
        });
        let mut ids = Vec::new();
        for output in streams {
            ids.extend(
                drive(&control, output.collect::<Vec<_>>())
                    .into_iter()
                    .map(|result| {
                        let output = result.unwrap().0;
                        assert!(output.worker);
                        output.id
                    }),
            );
        }
        ids.sort_unstable();
        assert_eq!(ids, vec![0, 1, 2, 3]);
        assert_eq!(records.maximum.load(Ordering::Relaxed), 2);
        assert_eq!(records.dropped.load(Ordering::Relaxed), 4);
        assert_eq!(handle.registry.heavy_codec_limiter.in_use(), 0);
        assert!(
            contexts
                .iter()
                .all(|ctx| ctx.heavy_codec_backlog_limiter.in_use() == 0)
        );
    }

    #[derive(Default)]
    struct WakeCount(AtomicUsize);
    impl ArcWake for WakeCount {
        fn wake_by_ref(this: &Arc<Self>) {
            this.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn test_streams_and_single_dispatches_share_one_gate_per_keyspace() {
        let (control, rpc) = pool(1, 4);
        let handle = rpc.codec_handle();
        let execution = &handle.registry.heavy_codec_limiter;
        let (held, _) = execution.acquire().now_or_never().unwrap();
        let records = Arc::new(Records::default());
        let mut streams = [0, 1].map(|id| {
            Box::pin(handle.codec_stream(
                Some(42),
                RpcTaskType::ServerDecode,
                stream::iter([Work::new(id, true, 8, &records)]),
                TestCodec::new(),
            ))
        });
        let mut calls = [(2, 42), (3, 42), (4, 43)].map(|(id, keyspace)| {
            Box::pin(handle.dispatch_codec(
                Some(keyspace),
                RpcTaskType::ServerEncode,
                None,
                None,
                Work::new(id, true, 8, &records),
                TestCodec::new(),
            ))
        });
        for output in &mut streams {
            assert!(output.next().now_or_never().is_none());
        }
        for call in &mut calls {
            assert!(call.as_mut().now_or_never().is_none());
        }

        let mut tasks = std::mem::take(&mut control.0.lock().tasks);
        assert_eq!(tasks.len(), 5);
        let wakes: [_; 5] = std::array::from_fn(|_| Arc::new(WakeCount::default()));
        for (task, wake) in tasks.iter_mut().zip(&wakes) {
            assert!(
                task.poll(&mut Context::from_waker(&waker_ref(wake)))
                    .is_pending()
            );
        }
        assert_eq!(execution.waiting(), 5);
        let wake_counts = || wakes.each_ref().map(|wake| wake.0.load(Ordering::Relaxed));

        // Only A's first request is notified when the sole global permit returns.
        drop(held);
        assert_eq!(wake_counts(), [1, 0, 0, 0, 0]);
        assert!(
            tasks[0]
                .poll(&mut Context::from_waker(&waker_ref(&wakes[0])))
                .is_ready()
        );

        // A's next stream is notified by its keyspace gate. B is notified by the
        // global semaphore because the rest of A was still behind the gate.
        assert_eq!(
            wake_counts().map(|count| count > 0),
            [true, true, false, false, true]
        );
        assert!(
            tasks[4]
                .poll(&mut Context::from_waker(&waker_ref(&wakes[4])))
                .is_ready()
        );
        for (index, task) in tasks.iter_mut().enumerate().skip(1).take(3) {
            assert!(
                task.poll(&mut Context::from_waker(&waker_ref(&wakes[index])))
                    .is_ready()
            );
        }
        assert_eq!(execution.waiting(), 0);
        assert_eq!(execution.in_use(), 0);
        for (id, output) in streams.iter_mut().enumerate() {
            assert_eq!(
                output.next().now_or_never().unwrap().unwrap().unwrap().0.id,
                id as u32
            );
            assert!(output.next().now_or_never().unwrap().is_none());
        }
        for (id, call) in (2..5).zip(calls) {
            assert_eq!(
                call.now_or_never().unwrap().unwrap().0,
                Output { id, worker: true }
            );
        }
        assert!(handle.registry.is_empty());
    }

    fn checkpoint_poll<S: Stream>(
        output: Pin<&mut S>,
        wake: &Arc<WakeCount>,
    ) -> Poll<Option<S::Item>> {
        let waker = waker_ref(wake);
        let _context = PollRescheduleContextGuard::new(Instant::now(), Duration::ZERO);
        output.poll_next(&mut Context::from_waker(&waker))
    }

    #[test]
    fn test_stream_checkpoints_actual_inline_bytes_and_resets_its_window() {
        for keyspace in [None, Some(42)] {
            let (control, rpc) = pool(1, 1);
            let records = Arc::new(Records::default());
            let t = CODEC_CHECKPOINT_BYTES;
            let sizes = [t - 1, 1, t - 1, 1, t * 2, t - 1];
            let items = sizes
                .iter()
                .copied()
                .enumerate()
                .map(|(id, bytes)| Work::new(id as u32, false, bytes, &records))
                .collect::<Vec<_>>();
            let mut output = Box::pin(rpc.codec_handle().codec_stream(
                keyspace,
                RpcTaskType::ServerDecode,
                stream::iter(items),
                TestCodec::new(),
            ));
            let wake = Arc::new(WakeCount::default());
            for (id, bytes) in sizes.iter().copied().enumerate() {
                if [1, 3, 4].contains(&id) {
                    assert!(checkpoint_poll(output.as_mut(), &wake).is_pending());
                    assert_eq!(records.executions.lock().len(), id + 1);
                }
                let result = match checkpoint_poll(output.as_mut(), &wake) {
                    Poll::Ready(Some(result)) => result.unwrap(),
                    _ => panic!("missing inline result {}", id),
                };
                assert_eq!(
                    result,
                    (
                        Output {
                            id: id as u32,
                            worker: false
                        },
                        bytes
                    )
                );
                assert_eq!(records.executions.lock().len(), id + 1);
            }
            assert_eq!(wake.0.load(Ordering::Relaxed), 3);
            assert!(matches!(
                checkpoint_poll(output.as_mut(), &wake),
                Poll::Ready(None)
            ));
            assert!(control.0.lock().submissions.is_empty());
            // Outside a poll context, even a large inline item must not yield.
            let plain = rpc.codec_handle().codec_stream(
                keyspace,
                RpcTaskType::ServerDecode,
                stream::iter([Work::new(9, false, t * 2, &records)]),
                TestCodec::new(),
            );
            let results = plain
                .collect::<Vec<_>>()
                .now_or_never()
                .expect("inline work without a poll context must not yield");
            assert_eq!(results.len(), 1);
        }
    }

    #[test]
    fn test_worker_results_do_not_count_toward_or_reset_the_inline_byte_window() {
        let (control, rpc) = pool(1, 3);
        let handle = rpc.codec_handle();
        let records = Arc::new(Records::default());
        let (tx, rx) = futures::channel::mpsc::unbounded();
        tx.unbounded_send(Work::new(0, false, CODEC_CHECKPOINT_BYTES - 1, &records))
            .unwrap();
        tx.unbounded_send(Work::new(1, true, CODEC_CHECKPOINT_BYTES * 10, &records))
            .unwrap();
        let mut output = Box::pin(handle.codec_stream(
            Some(42),
            RpcTaskType::ServerDecode,
            rx,
            TestCodec::new(),
        ));
        let wake = Arc::new(WakeCount::default());
        assert!(matches!(
            checkpoint_poll(output.as_mut(), &wake),
            Poll::Ready(Some(Ok(_)))
        ));
        assert!(checkpoint_poll(output.as_mut(), &wake).is_pending());
        control.tick();
        assert!(matches!(
            checkpoint_poll(output.as_mut(), &wake),
            Poll::Ready(Some(Ok((
                Output {
                    id: 1,
                    worker: true
                },
                _
            ))))
        ));
        tx.unbounded_send(Work::new(2, false, 1, &records)).unwrap();
        assert!(checkpoint_poll(output.as_mut(), &wake).is_pending());
        assert!(matches!(
            checkpoint_poll(output.as_mut(), &wake),
            Poll::Ready(Some(Ok((
                Output {
                    id: 2,
                    worker: false
                },
                1
            ))))
        ));
        drop(tx);
        assert!(matches!(
            checkpoint_poll(output.as_mut(), &wake),
            Poll::Ready(None)
        ));
    }

    #[test]
    fn test_first_offloaded_codec_result_wakes_idle_stream() {
        let (control, rpc) = pool(1, 1);
        let records = Arc::new(Records::default());
        let (tx, rx) = futures::channel::mpsc::unbounded();
        let mut output = Box::pin(rpc.codec_handle().codec_stream(
            Some(42),
            RpcTaskType::ServerDecode,
            rx,
            TestCodec::new(),
        ));
        let wakes = Arc::new(WakeCount::default());
        let waker = waker_ref(&wakes);
        let mut cx = Context::from_waker(&waker);

        assert!(output.as_mut().poll_next(&mut cx).is_pending());
        tx.unbounded_send(Work::new(1, true, 8, &records)).unwrap();
        assert!(output.as_mut().poll_next(&mut cx).is_pending());
        let wakes_before_completion = wakes.0.load(Ordering::Relaxed);

        // Keep the input open and idle so only the worker result can wake the stream.
        assert!(control.poll_one(RpcTaskType::ServerDecode));
        assert!(wakes.0.load(Ordering::Relaxed) > wakes_before_completion);
        assert!(matches!(
            output.as_mut().poll_next(&mut cx),
            Poll::Ready(Some(Ok((
                Output {
                    id: 1,
                    worker: true
                },
                8
            ))))
        ));
        assert!(output.as_mut().poll_next(&mut cx).is_pending());
        drop(tx);
        assert!(matches!(
            output.as_mut().poll_next(&mut cx),
            Poll::Ready(None)
        ));
    }

    #[test]
    fn test_ready_worker_results_are_not_starved_by_ready_submissions() {
        let (control, rpc) = pool(1, 128);
        let handle = rpc.codec_handle();
        let records = Arc::new(Records::default());
        let codec = TestCodec::new();
        let estimates = codec.estimates.clone();
        let (tx, rx) = futures::channel::mpsc::unbounded();
        tx.unbounded_send(Work::new(0, true, 1, &records)).unwrap();
        let mut output =
            Box::pin(handle.codec_stream(Some(42), RpcTaskType::ServerDecode, rx, codec));
        assert!(output.next().now_or_never().is_none());
        control.tick(); // The first result is buffered before the ready input burst.
        for id in 1..65 {
            tx.unbounded_send(Work::new(id, true, 1, &records)).unwrap();
        }
        let first = output.next().now_or_never().unwrap().unwrap().unwrap();
        assert_eq!(first.0.id, 0);
        assert!(
            estimates.load(Ordering::Relaxed) <= 3,
            "producer consumed the burst before polling ready results"
        );
        drop(tx);
        let mut ids = vec![0];
        ids.extend(
            drive(&control, output.collect::<Vec<_>>())
                .into_iter()
                .map(|result| result.unwrap().0.id),
        );
        ids.sort_unstable();
        assert_eq!(ids, (0..65).collect::<Vec<_>>());
    }

    #[derive(Clone, Copy, Debug)]
    enum PendingCase {
        DispatchBacklog,
        DispatchQueued,
        DispatchExecution,
        StreamInput,
        StreamBacklog,
        StreamQueued,
        StreamExecution,
    }

    #[test]
    fn test_pending_codec_operations_do_not_form_pool_cycles_or_leak_on_shutdown() {
        for case in [
            PendingCase::DispatchBacklog,
            PendingCase::DispatchQueued,
            PendingCase::DispatchExecution,
            PendingCase::StreamInput,
            PendingCase::StreamBacklog,
            PendingCase::StreamQueued,
            PendingCase::StreamExecution,
        ] {
            for shutdown in [false, true] {
                let (control, rpc) = pool(1, 1);
                let handle = rpc.codec_handle();
                let records = Arc::new(Records::default());
                let source_drops = Arc::new(AtomicUsize::new(0));
                let context = handle.registry.get(42);
                let weak_context = Arc::downgrade(&context);
                let backlog_wait = matches!(
                    case,
                    PendingCase::DispatchBacklog | PendingCase::StreamBacklog
                );
                let execution_wait = matches!(
                    case,
                    PendingCase::DispatchExecution | PendingCase::StreamExecution
                );
                let backlog_held = backlog_wait.then(|| {
                    context
                        .heavy_codec_backlog_limiter
                        .acquire()
                        .now_or_never()
                        .unwrap()
                        .0
                });
                let execution_held = execution_wait.then(|| {
                    handle
                        .registry
                        .heavy_codec_limiter
                        .acquire()
                        .now_or_never()
                        .unwrap()
                        .0
                });
                let stream_case = matches!(
                    case,
                    PendingCase::StreamInput
                        | PendingCase::StreamBacklog
                        | PendingCase::StreamQueued
                        | PendingCase::StreamExecution
                );
                let codec = handle.clone();
                let seen = records.clone();
                let source_seen = source_drops.clone();
                rpc.spawn(
                    42,
                    RpcTaskType::StreamRecv,
                    CommandPri::Normal,
                    None,
                    async move {
                        if stream_case {
                            let items = if matches!(case, PendingCase::StreamInput) {
                                vec![]
                            } else {
                                vec![Work::new(0, true, 8, &seen)]
                            };
                            let source = input_stream(items, true, Arc::default(), source_seen);
                            let output = codec.codec_stream(
                                Some(42),
                                RpcTaskType::ServerDecode,
                                source,
                                TestCodec::new(),
                            );
                            futures::pin_mut!(output);
                            let _result = output.next().await;
                        } else {
                            let _result = codec
                                .dispatch_codec(
                                    Some(42),
                                    RpcTaskType::ServerDecode,
                                    None,
                                    None,
                                    Work::new(0, true, 8, &seen),
                                    TestCodec::new(),
                                )
                                .await;
                        }
                    },
                )
                .unwrap();
                assert!(!control.poll_one(RpcTaskType::StreamRecv), "{:?}", case);
                if execution_wait {
                    assert!(!control.poll_one(RpcTaskType::ServerDecode));
                    assert_eq!(handle.registry.heavy_codec_limiter.waiting(), 1);
                }
                if backlog_wait {
                    assert_eq!(context.heavy_codec_backlog_limiter.waiting(), 1);
                }
                assert!(records.executions.lock().is_empty());
                assert_eq!(records.dropped.load(Ordering::Relaxed), 0);

                let inner = handle.inner.clone();
                let queue = Arc::downgrade(&control.0);
                if shutdown {
                    // Shutdown must clean pending work even while strong dispatch
                    // handles still exist, without releasing the test's blockers.
                    control.shutdown();
                    assert_eq!(
                        records.dropped.load(Ordering::Relaxed),
                        usize::from(!matches!(case, PendingCase::StreamInput))
                    );
                    assert_eq!(
                        source_drops.load(Ordering::Relaxed),
                        usize::from(stream_case)
                    );
                }
                drop(rpc);
                assert!(
                    inner.upgrade().is_none(),
                    "pending operation retained submission state: {:?}",
                    case
                );
                drop(control);
                assert!(
                    queue.upgrade().is_none(),
                    "queue cycle: {:?}, shutdown={}",
                    case,
                    shutdown
                );
                assert_eq!(
                    records.dropped.load(Ordering::Relaxed),
                    usize::from(!matches!(case, PendingCase::StreamInput)),
                    "{:?}",
                    case
                );
                assert_eq!(
                    source_drops.load(Ordering::Relaxed),
                    usize::from(stream_case),
                    "{:?}",
                    case
                );
                assert_eq!(context.heavy_codec_backlog_limiter.waiting(), 0);
                assert_eq!(handle.registry.heavy_codec_limiter.waiting(), 0);
                assert_eq!(
                    context.heavy_codec_backlog_limiter.in_use(),
                    usize::from(backlog_wait)
                );
                assert_eq!(
                    handle.registry.heavy_codec_limiter.in_use(),
                    usize::from(execution_wait)
                );
                // Assert cleanup before releasing blockers, so they cannot hide a leak.
                drop(backlog_held);
                drop(execution_held);
                drop(context);
                assert!(weak_context.upgrade().is_none(), "{:?}", case);
                assert!(handle.registry.slot(42).read().is_empty());
            }
        }
    }

    fn metric(
        name: &str,
        pool: &str,
        keyspace: &str,
        kind: Option<&str>,
    ) -> Option<prometheus::proto::Metric> {
        prometheus::gather()
            .into_iter()
            .find(|family| family.get_name() == name)
            .and_then(|family| {
                family
                    .get_metric()
                    .iter()
                    .find(|metric| {
                        let matches = |key: &str, value: &str| {
                            metric
                                .get_label()
                                .iter()
                                .any(|label| label.get_name() == key && label.get_value() == value)
                        };
                        matches("name", pool)
                            && matches("keyspace_id", keyspace)
                            && kind.is_none_or(|kind| matches("type", kind))
                    })
                    .cloned()
            })
    }

    #[test]
    fn test_codec_permit_wait_combines_contended_acquisitions_and_excludes_worker_queueing() {
        for (backlog_wait, execution_wait) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let name = format!("test-codec-permit-wait-{backlog_wait}-{execution_wait}");
            let (mut backend, control) = backend();
            backend.metrics = Some(create_keyspace_metrics(&name, |_| None));
            let rpc = RpcWorkerPoolHandle::new(backend, &config(1, 1));
            let handle = rpc.codec_handle();
            let ctx = handle.registry.get(42);
            let backlog = backlog_wait.then(|| {
                ctx.heavy_codec_backlog_limiter
                    .acquire()
                    .now_or_never()
                    .unwrap()
                    .0
            });
            let execution = execution_wait.then(|| {
                handle
                    .registry
                    .heavy_codec_limiter
                    .acquire()
                    .now_or_never()
                    .unwrap()
                    .0
            });
            let records = Arc::new(Records::default());
            let mut result = Box::pin(handle.dispatch_codec(
                Some(42),
                RpcTaskType::ServerDecode,
                None,
                None,
                Work::new(0, true, 8, &records),
                TestCodec::new(),
            ));

            // Bound each async permit wait from outside its acquisition future.
            let mut minimum_wait = Duration::ZERO;
            let backlog_start = Instant::now();
            assert!(result.as_mut().now_or_never().is_none());
            assert_eq!(
                ctx.heavy_codec_backlog_limiter.waiting(),
                usize::from(backlog_wait)
            );
            if backlog_wait {
                let start = Instant::now();
                std::thread::sleep(Duration::from_millis(5));
                minimum_wait += start.elapsed();
            }
            drop(backlog);
            assert!(result.as_mut().now_or_never().is_none());
            assert_eq!(control.0.lock().submissions.len(), 1);
            let backlog_upper_bound = backlog_start.elapsed();

            // Queueing is deliberately outside both permit-acquisition bounds.
            std::thread::sleep(Duration::from_millis(10));
            let execution_start = Instant::now();
            control.tick();
            assert_eq!(
                handle.registry.heavy_codec_limiter.waiting(),
                usize::from(execution_wait)
            );
            if execution_wait {
                let start = Instant::now();
                std::thread::sleep(Duration::from_millis(5));
                minimum_wait += start.elapsed();
            }
            drop(execution);
            let (output, bytes) = drive(&control, result).unwrap();
            let maximum_wait = backlog_upper_bound + execution_start.elapsed();
            assert!(output.worker);
            assert_eq!(bytes, 8);

            let wait = metric(
                "tikv_rpc_worker_heavy_codec_permit_wait_duration_seconds",
                &name,
                "42",
                None,
            );
            if !backlog_wait && !execution_wait {
                assert!(
                    wait.is_none(),
                    "uncontended acquisitions must not record a sample"
                );
                continue;
            }
            let wait = wait.unwrap();
            let histogram = wait.get_histogram();
            assert_eq!(histogram.get_sample_count(), 1);
            assert!(histogram.get_sample_sum() >= minimum_wait.as_secs_f64());
            assert!(histogram.get_sample_sum() <= maximum_wait.as_secs_f64());
        }
    }

    #[test]
    fn test_backlog_backpressure_drains_results_and_records_admission_metrics() {
        for key in [KeyspaceMetricsKey::Keyspace(42), KeyspaceMetricsKey::Tail] {
            let label = key.label();
            let name = format!("test-codec-admission-{label}");
            let (mut backend, control) = backend();
            backend.metrics = Some(create_keyspace_metrics(&name, |_| None));
            backend.resolver = Arc::new(move |_| key);
            let rpc = RpcWorkerPoolHandle::new(backend, &config(1, 1));
            let handle = rpc.codec_handle();
            let ctx = handle.registry.get(42);
            let records = Arc::new(Records::default());
            let consumed = Arc::new(AtomicUsize::new(0));
            let items = vec![
                Work::new(0, true, 8, &records),
                Work::new(1, true, 16, &records),
                Work::new(2, false, 1, &records),
            ];
            let source = input_stream(items, false, consumed.clone(), Arc::default());
            let (held, _) = handle
                .registry
                .heavy_codec_limiter
                .acquire()
                .now_or_never()
                .unwrap();
            let mut output = Box::pin(handle.codec_stream(
                Some(42),
                RpcTaskType::ServerDecode,
                source,
                TestCodec::new(),
            ));
            assert!(output.next().now_or_never().is_none());
            assert_eq!(
                consumed.load(Ordering::Relaxed),
                2,
                "full backlog must stop polling more input"
            );
            assert_eq!(ctx.heavy_codec_backlog_limiter.in_use(), 1);
            assert_eq!(ctx.heavy_codec_backlog_limiter.waiting(), 1);
            assert_eq!(control.0.lock().submissions.len(), 1);
            assert_eq!(
                metric("tikv_rpc_worker_heavy_codec_total", &name, &label, None)
                    .unwrap()
                    .get_counter()
                    .get_value(),
                2.0
            );
            assert_eq!(
                metric(
                    "tikv_rpc_worker_heavy_codec_backlog_at_entry_total",
                    &name,
                    &label,
                    None
                )
                .unwrap()
                .get_counter()
                .get_value(),
                1.0
            );
            assert!(
                metric(
                    "tikv_rpc_worker_heavy_codec_permit_wait_duration_seconds",
                    &name,
                    &label,
                    None
                )
                .is_none()
            );
            control.tick();
            assert_eq!(handle.registry.heavy_codec_limiter.waiting(), 1);

            // Complete the first worker, then block execution again. Its result and
            // the later small item must drain while the second heavy item waits.
            drop(held);
            control.tick();
            let (held, _) = handle
                .registry
                .heavy_codec_limiter
                .acquire()
                .now_or_never()
                .unwrap();
            let mut results = Vec::new();
            for _ in 0..2 {
                results.push(drive(&control, output.next()).unwrap().unwrap());
            }
            results.sort_by_key(|(output, _)| output.id);
            assert_eq!(
                results,
                vec![
                    (
                        Output {
                            id: 0,
                            worker: true
                        },
                        8
                    ),
                    (
                        Output {
                            id: 2,
                            worker: false
                        },
                        1
                    )
                ]
            );
            assert!(output.next().now_or_never().is_none());
            control.tick();
            assert_eq!(handle.registry.heavy_codec_limiter.waiting(), 1);
            assert_eq!(consumed.load(Ordering::Relaxed), 3);
            assert_eq!(ctx.heavy_codec_backlog_limiter.in_use(), 1);
            assert_eq!(ctx.heavy_codec_backlog_limiter.waiting(), 0);
            drop(held);
            let last = drive(&control, output.by_ref().collect::<Vec<_>>());
            assert_eq!(
                last.into_iter().map(Result::unwrap).collect::<Vec<_>>(),
                vec![(
                    Output {
                        id: 1,
                        worker: true
                    },
                    16
                )]
            );
            assert_eq!(ctx.heavy_codec_backlog_limiter.in_use(), 0);
            assert_eq!(handle.registry.heavy_codec_limiter.in_use(), 0);
            assert_eq!(records.dropped.load(Ordering::Relaxed), 3);
            let execution_wait = metric(
                "tikv_rpc_worker_heavy_codec_permit_wait_duration_seconds",
                &name,
                &label,
                None,
            )
            .unwrap();
            assert_eq!(execution_wait.get_histogram().get_sample_count(), 2);
            let bytes = metric(
                "tikv_rpc_worker_heavy_codec_bytes",
                &name,
                &label,
                Some("server_decode"),
            )
            .unwrap();
            assert_eq!(bytes.get_histogram().get_sample_count(), 2);
            assert_eq!(bytes.get_histogram().get_sample_sum(), 24.0);
            assert!(
                metric(
                    "tikv_rpc_worker_heavy_codec_bytes",
                    &name,
                    &label,
                    Some("server_encode")
                )
                .is_none()
            );
        }
    }

    #[test]
    fn test_dispatch_falls_back_on_rejection_and_reports_worker_cancellation() {
        let _metrics_lock = CODEC_SPAWN_FAIL_METRICS_LOCK.lock();
        for (rejected, drop_during_submit) in [(true, false), (false, false), (false, true)] {
            let (control, rpc) = pool(1, 1);
            let handle = rpc.codec_handle();
            let records = Arc::new(Records::default());
            let failures_before = codec_spawn_fail_count(RpcTaskType::ServerDecode);
            control.0.lock().reject_next = rejected;
            control.0.lock().drop_next_during_submit = drop_during_submit;
            let mut result = Box::pin(handle.dispatch_codec(
                Some(42),
                RpcTaskType::ServerDecode,
                None,
                None,
                Work::new(0, true, 8, &records),
                TestCodec::new(),
            ));
            if !rejected && !drop_during_submit {
                assert!(result.as_mut().now_or_never().is_none());
                control.shutdown();
            }
            let outcome = result.as_mut().now_or_never().unwrap();
            if rejected {
                assert_eq!(
                    outcome.unwrap(),
                    (
                        Output {
                            id: 0,
                            worker: false
                        },
                        8
                    )
                );
                assert_eq!(records.executions.lock().len(), 1);
            } else {
                assert!(matches!(outcome, Err(RpcWorkerError::Cancelled(_))));
                assert!(records.executions.lock().is_empty());
            }
            let expected_spawn_failures = if rejected { 1.0 } else { 0.0 };
            assert_eq!(
                codec_spawn_fail_count(RpcTaskType::ServerDecode),
                failures_before + expected_spawn_failures
            );
            assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
            assert_eq!(handle.registry.heavy_codec_limiter.in_use(), 0);
            assert!(handle.registry.slot(42).read().is_empty());
        }
    }

    #[test]
    fn test_dropping_dispatch_cancels_queued_or_waiting_codec() {
        for kind in [RpcTaskType::ServerDecode, RpcTaskType::ServerEncode] {
            for occupied in [false, true] {
                let (control, rpc) = pool(1, 1);
                let handle = rpc.codec_handle();
                let execution = &handle.registry.heavy_codec_limiter;
                let held = occupied.then(|| execution.acquire().now_or_never().unwrap().0);
                let records = Arc::new(Records::default());
                let mut result = Box::pin(handle.dispatch_codec(
                    Some(42),
                    kind,
                    None,
                    None,
                    Work::new(7, true, 8, &records),
                    TestCodec::new(),
                ));

                // Hold submitted work in the queue or in its execution-permit wait.
                assert!(result.as_mut().now_or_never().is_none());
                if occupied {
                    assert!(!control.poll_one(kind));
                    assert_eq!(execution.waiting(), 1);
                }
                drop(result);
                control.tick();

                assert!(records.executions.lock().is_empty());
                assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
                assert_eq!(execution.waiting(), 0);
                assert_eq!(execution.in_use(), usize::from(occupied));
                assert!(handle.registry.slot(42).read().is_empty());
                drop(held);
                assert_eq!(execution.in_use(), 0);
            }
        }
    }

    #[test]
    fn test_stream_worker_cancellation_does_not_discard_later_results() {
        for drop_during_submit in [false, true] {
            let (control, rpc) = pool(1, 2);
            control.0.lock().drop_next_during_submit = drop_during_submit;
            let records = Arc::new(Records::default());
            let mut output = Box::pin(rpc.codec_handle().codec_stream(
                Some(42),
                RpcTaskType::ServerDecode,
                stream::iter([
                    Work::new(0, true, 8, &records),
                    Work::new(1, true, 8, &records),
                ]),
                TestCodec::new(),
            ));
            if !drop_during_submit {
                assert!(output.next().now_or_never().is_none());
                let cancelled = control.0.lock().tasks.pop_front().unwrap();
                drop(cancelled);
            }
            let results = drive(&control, output.collect::<Vec<_>>());
            assert_eq!(results.len(), 2);
            assert_eq!(
                results
                    .iter()
                    .filter(|result| matches!(result, Err(RpcWorkerError::Cancelled(_))))
                    .count(),
                1
            );
            let outputs = results
                .into_iter()
                .filter_map(Result::ok)
                .collect::<Vec<_>>();
            assert_eq!(
                outputs,
                vec![(
                    Output {
                        id: 1,
                        worker: true
                    },
                    8
                )]
            );
            assert_eq!(records.dropped.load(Ordering::Relaxed), 2);
        }
    }

    #[test]
    fn test_codec_metadata_and_resolver_do_not_retain_the_backend() {
        let (mut backend, control) = backend();
        let metrics = create_keyspace_metrics("test-codec-metadata-lifetime", |_| None);
        backend.metrics = Some(metrics.clone());
        backend.resolver = Arc::new(|_| KeyspaceMetricsKey::Tail);
        let rpc = RpcWorkerPoolHandle::new(backend, &config(1, 1));
        let handle = rpc.codec_handle();
        let cloned = handle.clone();
        let (permit, _) = handle
            .registry
            .heavy_codec_limiter
            .acquire()
            .now_or_never()
            .unwrap();
        assert_eq!(cloned.registry.heavy_codec_limiter.in_use(), 1);
        drop(permit);
        assert_eq!(cloned.registry.heavy_codec_limiter.in_use(), 0);
        drop(handle);
        let handle = cloned;
        assert!(Arc::ptr_eq(handle.metrics.as_ref().unwrap(), &metrics));
        let resolver = handle.metrics_key_resolver.clone();
        assert_eq!(resolver(42), KeyspaceMetricsKey::Tail);
        let inner = handle.inner.clone();
        let queue = Arc::downgrade(&control.0);
        drop(rpc);
        drop(control);
        assert!(inner.upgrade().is_none());
        assert!(queue.upgrade().is_none());
        assert_eq!(resolver(7), KeyspaceMetricsKey::Tail);
    }

    #[test]
    fn test_shutdown_does_not_release_a_running_codecs_input_or_execution_permit_early() {
        let (control, rpc) = pool(1, 1);
        let handle = rpc.codec_handle();
        let ctx = handle.registry.get(42);
        let gate = Arc::new(Gate::default());
        let records = Arc::new(Records::default());
        let (started_tx, started_rx) = mpsc::channel();
        let mut work = Work::new(0, true, 8, &records);
        work.gate = Some(gate.clone());
        work.started = Some(started_tx);
        work.admission = Some((
            ctx.heavy_codec_backlog_limiter.clone(),
            handle.registry.heavy_codec_limiter.clone(),
            0,
        ));
        let mut result = Box::pin(handle.dispatch_codec(
            Some(42),
            RpcTaskType::ServerDecode,
            None,
            None,
            work,
            TestCodec::new(),
        ));
        assert!(result.as_mut().now_or_never().is_none());
        std::thread::scope(|scope| {
            defer!({
                gate.release();
            });
            let worker = control.clone();
            let thread = scope.spawn(move || worker.poll_one(RpcTaskType::ServerDecode));
            started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            control.shutdown();
            assert_eq!(records.dropped.load(Ordering::Relaxed), 0);
            assert_eq!(ctx.heavy_codec_backlog_limiter.in_use(), 0);
            assert_eq!(handle.registry.heavy_codec_limiter.in_use(), 1);
            gate.release();
            assert!(thread.join().unwrap());
        });
        assert_eq!(
            result.as_mut().now_or_never().unwrap().unwrap(),
            (
                Output {
                    id: 0,
                    worker: true
                },
                8
            )
        );
        assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
        assert_eq!(handle.registry.heavy_codec_limiter.in_use(), 0);
    }

    #[test]
    fn test_stream_observes_offload_changes_and_keeps_its_context_until_eof() {
        let (control, rpc) = pool(1, 2);
        let handle = rpc.codec_handle();
        let records = Arc::new(Records::default());
        let codec = TestCodec::new();
        let enabled = codec.enabled.clone();
        enabled.store(false, Ordering::Relaxed);
        let (tx, rx) = futures::channel::mpsc::unbounded();
        let mut output =
            Box::pin(handle.codec_stream(Some(42), RpcTaskType::ServerDecode, rx, codec));
        let context = handle.registry.slot(42).read().get(&42).unwrap().clone();
        tx.unbounded_send(Work::new(0, true, 8, &records)).unwrap();
        assert_eq!(
            drive(&control, output.next()).unwrap().unwrap().0,
            Output {
                id: 0,
                worker: false
            }
        );
        let mut single = Box::pin(handle.dispatch_codec(
            Some(42),
            RpcTaskType::ServerEncode,
            None,
            None,
            Work::new(3, true, 8, &records),
            TestCodec::new(),
        ));
        assert!(single.as_mut().now_or_never().is_none());
        assert_eq!(
            context
                .upgrade()
                .unwrap()
                .heavy_codec_backlog_limiter
                .in_use(),
            1
        );
        assert!(drive(&control, single).unwrap().0.worker);
        assert!(context.upgrade().is_some());

        enabled.store(true, Ordering::Relaxed);
        tx.unbounded_send(Work::new(1, true, 8, &records)).unwrap();
        assert!(output.next().now_or_never().is_none());
        assert_eq!(
            drive(&control, output.next()).unwrap().unwrap().0,
            Output {
                id: 1,
                worker: true
            }
        );
        assert_eq!(
            context
                .upgrade()
                .unwrap()
                .heavy_codec_backlog_limiter
                .in_use(),
            0
        );
        enabled.store(false, Ordering::Relaxed);
        tx.unbounded_send(Work::new(2, true, 8, &records)).unwrap();
        assert_eq!(
            drive(&control, output.next()).unwrap().unwrap().0,
            Output {
                id: 2,
                worker: false
            }
        );
        assert!(context.upgrade().is_some());
        assert_eq!(control.0.lock().submissions.len(), 2);
        drop(tx);
        assert!(output.next().now_or_never().unwrap().is_none());
        assert!(context.upgrade().is_none());
        assert_eq!(records.dropped.load(Ordering::Relaxed), 4);
    }

    #[test]
    fn test_worker_retains_context_after_input_eof_until_execution_admission() {
        let (control, rpc) = pool(1, 1);
        let handle = rpc.codec_handle();
        let execution = &handle.registry.heavy_codec_limiter;
        let (held, _) = execution.acquire().now_or_never().unwrap();
        let records = Arc::new(Records::default());
        let gate = Arc::new(Gate::default());
        let (started_tx, started_rx) = mpsc::channel();
        let mut work = Work::new(1, true, 8, &records);
        work.started = Some(started_tx);
        work.gate = Some(gate.clone());
        let (tx, rx) = futures::channel::mpsc::unbounded();
        tx.unbounded_send(work).unwrap();
        let mut output = Box::pin(handle.codec_stream(
            Some(42),
            RpcTaskType::ServerDecode,
            rx,
            TestCodec::new(),
        ));
        let context = handle.registry.slot(42).read().get(&42).unwrap().clone();

        assert!(output.next().now_or_never().is_none());
        assert!(!control.poll_one(RpcTaskType::ServerDecode));
        assert_eq!(execution.waiting(), 1);

        drop(tx);
        assert!(output.next().now_or_never().is_none());
        assert_eq!(
            context
                .upgrade()
                .unwrap()
                .heavy_codec_backlog_limiter
                .in_use(),
            1
        );

        drop(held);
        std::thread::scope(|scope| {
            defer!({
                gate.release();
            });
            scope.spawn(|| assert!(control.poll_one(RpcTaskType::ServerDecode)));
            assert_eq!(started_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
            assert!(context.upgrade().is_none());
            assert!(handle.registry.is_empty());
            assert_eq!(execution.in_use(), 1);
            assert!(output.next().now_or_never().is_none());
        });
        assert_eq!(
            output.next().now_or_never().unwrap().unwrap().unwrap(),
            (
                Output {
                    id: 1,
                    worker: true
                },
                8
            )
        );
        assert!(output.next().now_or_never().unwrap().is_none());
        assert_eq!(execution.in_use(), 0);
    }

    #[test]
    fn test_stream_falls_back_after_submission_state_expires_without_duplicate_results() {
        let (control, rpc) = pool(1, 2);
        let handle = rpc.codec_handle();
        let inner = handle.inner.clone();
        let records = Arc::new(Records::default());
        let (tx, rx) = futures::channel::mpsc::unbounded();
        let mut output = Box::pin(handle.codec_stream(
            Some(42),
            RpcTaskType::ServerDecode,
            rx,
            TestCodec::new(),
        ));
        tx.unbounded_send(Work::new(0, true, 8, &records)).unwrap();
        assert_eq!(
            drive(&control, output.next()).unwrap().unwrap().0,
            Output {
                id: 0,
                worker: true
            }
        );
        drop(rpc);
        assert!(inner.upgrade().is_none());
        let (held, _) = handle
            .registry
            .heavy_codec_limiter
            .acquire()
            .now_or_never()
            .unwrap();
        tx.unbounded_send(Work::new(1, true, 8, &records)).unwrap();

        // The expired pool falls back locally while retaining backlog capacity
        // through the shared execution-permit wait.
        assert!(output.next().now_or_never().is_none());
        assert_eq!(
            handle.registry.get(42).heavy_codec_backlog_limiter.in_use(),
            1
        );
        assert_eq!(handle.registry.heavy_codec_limiter.waiting(), 1);
        assert_eq!(records.executions.lock().len(), 1);
        assert_eq!(control.0.lock().submissions.len(), 1);
        drop(held);
        assert_eq!(
            output.next().now_or_never().unwrap().unwrap().unwrap().0,
            Output {
                id: 1,
                worker: false
            }
        );
        assert_eq!(
            handle.registry.get(42).heavy_codec_backlog_limiter.in_use(),
            0
        );
        assert_eq!(handle.registry.heavy_codec_limiter.in_use(), 0);
        assert_eq!(handle.registry.heavy_codec_limiter.waiting(), 0);
        assert_eq!(records.executions.lock().len(), 2);
        assert_eq!(control.0.lock().submissions.len(), 1);
        drop(tx);
        assert!(output.next().now_or_never().unwrap().is_none());
        assert_eq!(records.dropped.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_unpolled_dispatch_and_stream_release_inputs_without_submitting_work() {
        let (control, rpc) = pool(1, 2);
        let handle = rpc.codec_handle();
        let records = Arc::new(Records::default());
        let future = handle.dispatch_codec(
            Some(42),
            RpcTaskType::ServerDecode,
            None,
            None,
            Work::new(0, true, 8, &records),
            TestCodec::new(),
        );
        assert_eq!(records.dropped.load(Ordering::Relaxed), 0);
        drop(future);
        assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
        assert!(handle.registry.slot(42).read().is_empty());
        let consumed = Arc::new(AtomicUsize::new(0));
        let source_drops = Arc::new(AtomicUsize::new(0));
        let source = input_stream(
            vec![
                Work::new(1, true, 8, &records),
                Work::new(2, false, 1, &records),
            ],
            false,
            consumed.clone(),
            source_drops.clone(),
        );
        let output = handle.codec_stream(
            Some(42),
            RpcTaskType::ServerDecode,
            source,
            TestCodec::new(),
        );
        drop(output);
        assert_eq!(consumed.load(Ordering::Relaxed), 0);
        assert_eq!(source_drops.load(Ordering::Relaxed), 1);
        assert_eq!(records.dropped.load(Ordering::Relaxed), 3);
        assert!(records.executions.lock().is_empty());
        assert!(control.0.lock().submissions.is_empty());
        assert!(handle.registry.slot(42).read().is_empty());
    }

    // These tests share the process-wide spawn-failure counter.
    static CODEC_SPAWN_FAIL_METRICS_LOCK: Mutex<()> = Mutex::new(());

    fn codec_spawn_fail_count(kind: RpcTaskType) -> f64 {
        prometheus::gather()
            .into_iter()
            .find(|family| family.get_name() == "tikv_rpc_worker_heavy_codec_offload_skipped_total")
            .map_or(0.0, |family| {
                family
                    .get_metric()
                    .iter()
                    .filter(|metric| {
                        let matches = |key: &str, value: &str| {
                            metric
                                .get_label()
                                .iter()
                                .any(|label| label.get_name() == key && label.get_value() == value)
                        };
                        matches("reason", "spawn_fail")
                            && matches("type", kind.metric_type().label())
                    })
                    .map(|metric| metric.get_counter().get_value())
                    .sum()
            })
    }

    #[test]
    fn test_rejected_stream_submission_returns_each_result_once() {
        let _metrics_lock = CODEC_SPAWN_FAIL_METRICS_LOCK.lock();
        for kind in [RpcTaskType::ServerDecode, RpcTaskType::ServerEncode] {
            let failures_before = codec_spawn_fail_count(kind);
            let (control, rpc) = pool(1, 2);
            let records = Arc::new(Records::default());
            control.0.lock().reject_next = true;
            let output = rpc.codec_handle().codec_stream(
                Some(42),
                kind,
                stream::iter([
                    Work::new(0, true, 8, &records),
                    Work::new(1, false, 1, &records),
                    Work::new(2, true, 16, &records),
                ]),
                TestCodec::new(),
            );
            let mut outputs = drive(&control, output.collect::<Vec<_>>())
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            outputs.sort_by_key(|(output, _)| output.id);
            assert_eq!(
                outputs,
                vec![
                    (
                        Output {
                            id: 0,
                            worker: false
                        },
                        8
                    ),
                    (
                        Output {
                            id: 1,
                            worker: false
                        },
                        1
                    ),
                    (
                        Output {
                            id: 2,
                            worker: true
                        },
                        16
                    ),
                ]
            );
            assert_eq!(records.dropped.load(Ordering::Relaxed), 3);
            assert_eq!(codec_spawn_fail_count(kind), failures_before + 1.0);
            let handle = rpc.codec_handle();
            assert_eq!(handle.registry.heavy_codec_limiter.in_use(), 0);
            assert!(handle.registry.slot(42).read().is_empty());
        }
    }

    #[test]
    fn test_rejected_stream_submission_waits_without_retaining_pool() {
        let _metrics_lock = CODEC_SPAWN_FAIL_METRICS_LOCK.lock();
        for kind in [RpcTaskType::ServerDecode, RpcTaskType::ServerEncode] {
            let failures_before = codec_spawn_fail_count(kind);
            let (control, rpc) = pool(1, 2);
            let handle = rpc.codec_handle();
            let execution = &handle.registry.heavy_codec_limiter;
            let (held, _) = execution.acquire().now_or_never().unwrap();
            let records = Arc::new(Records::default());
            control.0.lock().reject_next = true;
            let mut output = Box::pin(handle.codec_stream(
                Some(42),
                kind,
                stream::iter([Work::new(7, true, 8, &records)]),
                TestCodec::new(),
            ));

            // Rejected work still waits for execution capacity with its backlog slot.
            assert!(output.next().now_or_never().is_none());
            assert_eq!(codec_spawn_fail_count(kind), failures_before + 1.0);
            assert_eq!(execution.waiting(), 1);
            assert!(records.executions.lock().is_empty());
            let context = handle.registry.get(42);
            assert_eq!(context.heavy_codec_backlog_limiter.in_use(), 1);
            drop(context);
            drop(rpc);
            assert!(handle.inner.upgrade().is_none());

            // Releasing capacity lets the same input complete on the polling task.
            drop(held);
            let outputs = drive(&control, output.collect::<Vec<_>>())
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(
                outputs,
                vec![(
                    Output {
                        id: 7,
                        worker: false
                    },
                    8
                )]
            );
            assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
            assert_eq!(codec_spawn_fail_count(kind), failures_before + 1.0);
            assert_eq!(execution.waiting(), 0);
            assert_eq!(execution.in_use(), 0);
            assert!(handle.registry.slot(42).read().is_empty());
        }
    }

    #[test]
    fn test_stopped_pool_releases_stream_workers_before_the_producer_reaches_eof() {
        let (control, rpc) = pool(1, 1);
        let handle = rpc.codec_handle();
        let records = Arc::new(Records::default());
        let (held, _) = handle
            .registry
            .heavy_codec_limiter
            .acquire()
            .now_or_never()
            .unwrap();
        let (tx, rx) = futures::channel::mpsc::unbounded();
        tx.unbounded_send(Work::new(0, true, 8, &records)).unwrap();
        let mut output = Box::pin(handle.codec_stream(
            Some(42),
            RpcTaskType::ServerDecode,
            rx,
            TestCodec::new(),
        ));
        assert!(output.next().now_or_never().is_none());
        let context = Arc::downgrade(&handle.registry.get(42));
        control.tick();
        assert_eq!(
            context
                .upgrade()
                .unwrap()
                .heavy_codec_backlog_limiter
                .in_use(),
            1
        );
        assert_eq!(handle.registry.heavy_codec_limiter.waiting(), 1);
        assert_eq!(records.dropped.load(Ordering::Relaxed), 0);

        control.shutdown();
        assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
        assert_eq!(handle.registry.heavy_codec_limiter.waiting(), 0);
        assert_eq!(
            handle.registry.heavy_codec_limiter.in_use(),
            1,
            "test blocker must remain held"
        );
        assert_eq!(
            context
                .upgrade()
                .unwrap()
                .heavy_codec_backlog_limiter
                .in_use(),
            0
        );
        assert!(matches!(
            output.next().now_or_never().unwrap().unwrap(),
            Err(RpcWorkerError::Cancelled(_))
        ));
        assert!(output.next().now_or_never().is_none());
        assert!(
            context.upgrade().is_some(),
            "producer still owns the context while input is open"
        );
        drop(tx);
        assert!(output.next().now_or_never().unwrap().is_none());
        assert!(context.upgrade().is_none());
        drop(held);
        assert_eq!(handle.registry.heavy_codec_limiter.in_use(), 0);
    }

    #[test]
    fn test_dropping_stream_releases_backlog_slot_and_keyspace_gate() {
        let (control, rpc) = pool(1, 2);
        let handle = rpc.codec_handle();
        let execution = &handle.registry.heavy_codec_limiter;
        let (held, _) = execution.acquire().now_or_never().unwrap();
        let context = handle.registry.get(42);
        let backlog = &context.heavy_codec_backlog_limiter;
        let records = Arc::new(Records::default());
        let [mut cancelled, mut survivor] = [0, 1].map(|id| {
            Box::pin(handle.codec_stream(
                Some(42),
                RpcTaskType::ServerDecode,
                stream::iter([Work::new(id, true, 8, &records)]),
                TestCodec::new(),
            ))
        });
        assert!(cancelled.next().now_or_never().is_none());
        assert!(survivor.next().now_or_never().is_none());
        control.tick();
        assert_eq!(execution.waiting(), 2);
        assert_eq!(backlog.in_use(), 2);

        // The first worker owns the keyspace gate while the global slot is held.
        // Closing its output lets the worker cancel and hand off the gate.
        drop(cancelled);
        assert!(control.poll_one(RpcTaskType::ServerDecode));
        assert_eq!(execution.waiting(), 1);
        assert_eq!(backlog.in_use(), 1);
        assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
        assert!(!control.poll_one(RpcTaskType::ServerDecode));
        assert!(records.executions.lock().is_empty());

        drop(held);
        let result = drive(&control, survivor.next()).unwrap().unwrap();
        assert_eq!(
            result.0,
            Output {
                id: 1,
                worker: true
            }
        );
        assert!(survivor.next().now_or_never().unwrap().is_none());
        assert_eq!(execution.waiting(), 0);
        assert_eq!(execution.in_use(), 0);
        assert_eq!(backlog.in_use(), 0);
        drop(context);
        assert!(handle.registry.is_empty());
    }

    #[test]
    fn test_account_codec_bytes_checkpoints_and_resets_window() {
        let threshold = CODEC_CHECKPOINT_BYTES;
        let mut processed = 0;
        assert!(!account_codec_bytes(&mut processed, threshold - 1));
        assert_eq!(processed, threshold - 1);
        assert!(account_codec_bytes(&mut processed, 1));
        assert_eq!(processed, 0);

        assert!(!account_codec_bytes(&mut processed, threshold / 2));
        assert!(account_codec_bytes(
            &mut processed,
            threshold - threshold / 2
        ));
        assert_eq!(processed, 0);

        // A single message exceeding the checkpoint size triggers once.
        assert!(account_codec_bytes(&mut processed, threshold * 2));
        assert_eq!(processed, 0);

        // Saturating addition still triggers and resets the window.
        processed = usize::MAX;
        assert!(account_codec_bytes(&mut processed, usize::MAX));
        assert_eq!(processed, 0);
    }

    #[test]
    fn test_keyspace_context_registry_shares_only_matching_keyspaces() {
        let config = RpcWorkerRuntimeConfig::default();
        let registry = KeyspaceContextRegistry::new(config.clone());
        config
            .heavy_codec_backlog_limit_per_keyspace
            .store(1, Ordering::Relaxed);
        let first = registry.get(42);
        let shared = registry.clone().get(42);
        assert!(Arc::ptr_eq(&first, &shared));

        // A shard collision must not make distinct keyspaces share admission.
        let other_id = 42 + KEYSPACE_SLOT_COUNT as u32;
        let other = registry.get(other_id);
        assert!(!Arc::ptr_eq(&first, &other));
        assert_eq!(other.id, other_id);
        let (held, _) = first
            .heavy_codec_backlog_limiter
            .acquire()
            .now_or_never()
            .unwrap();
        let mut blocked = Box::pin(shared.heavy_codec_backlog_limiter.acquire());
        assert!(blocked.as_mut().now_or_never().is_none());
        let (independent, _) = other
            .heavy_codec_backlog_limiter
            .acquire()
            .now_or_never()
            .unwrap();

        drop(held);
        let (permit, _) = blocked.as_mut().now_or_never().unwrap();
        drop(permit);
        drop(independent);
    }

    #[test]
    fn test_keyspace_context_drop_unregisters_only_the_last_reference() {
        let registry = KeyspaceContextRegistry::new(Default::default());
        let ctx = registry.get(42);
        let retained = ctx.clone();
        let weak = Arc::downgrade(&ctx);
        drop(ctx);
        assert!(weak.upgrade().is_some());
        assert!(registry.slot(42).read().contains_key(&42));

        drop(retained);
        assert!(weak.upgrade().is_none());
        assert!(!registry.slot(42).read().contains_key(&42));
        let replacement = registry.get(42);
        assert!(!std::ptr::eq(weak.as_ptr(), Arc::as_ptr(&replacement)));
        assert!(Arc::ptr_eq(&replacement, &registry.get(42)));
        drop(replacement);
        assert!(!registry.slot(42).read().contains_key(&42));
    }

    #[test]
    fn test_keyspace_context_drop_preserves_a_replacement_entry() {
        let registry = KeyspaceContextRegistry::new(Default::default());
        let previous = registry.get(42);
        // Install a new generation before dropping the old one to exercise
        // delayed cleanup without depending on a concurrent Drop/get race.
        registry.slot(42).write().remove(&42);
        let replacement = registry.get(42);
        assert!(!Arc::ptr_eq(&previous, &replacement));

        drop(previous);
        assert!(Arc::ptr_eq(&replacement, &registry.get(42)));
        drop(replacement);
        assert!(!registry.slot(42).read().contains_key(&42));
    }

    #[test]
    fn test_keyspace_context_drop_tolerates_a_missing_entry() {
        let registry = KeyspaceContextRegistry::new(Default::default());
        let ctx = registry.get(42);
        registry.slot(42).write().remove(&42);
        drop(ctx);
        assert!(!registry.slot(42).read().contains_key(&42));
    }

    #[test]
    fn test_codec_semaphore_tracks_permits_across_clones() {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let shared = semaphore.clone();
        let (permit, wait) = semaphore.acquire().now_or_never().unwrap();
        assert!(wait.is_none());
        assert_eq!(semaphore.in_use(), 1);
        assert_eq!(shared.in_use(), 1);
        assert_eq!(shared.waiting(), 0);

        drop(semaphore);
        drop(permit);
        assert_eq!(shared.in_use(), 0);

        let (permit, wait) = shared.acquire().now_or_never().unwrap();
        assert!(wait.is_none());
        assert_eq!(shared.in_use(), 1);
        drop(permit);
        assert_eq!(shared.in_use(), 0);
    }

    #[test]
    fn test_codec_semaphore_waits_until_a_permit_is_released() {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let (held, _) = semaphore.acquire().now_or_never().unwrap();
        let mut acquire = Box::pin(semaphore.acquire());
        assert!(acquire.as_mut().now_or_never().is_none());
        assert_eq!(semaphore.in_use(), 1);
        assert_eq!(semaphore.waiting(), 1);
        // Re-polling the same acquisition must not count another waiter.
        assert!(acquire.as_mut().now_or_never().is_none());
        assert_eq!(semaphore.waiting(), 1);

        drop(held);
        let (permit, wait) = acquire.as_mut().now_or_never().unwrap();
        assert!(wait.is_some());
        assert_eq!(semaphore.waiting(), 0);
        assert_eq!(semaphore.in_use(), 1);
        drop(permit);
        assert_eq!(semaphore.in_use(), 0);
    }

    #[test]
    fn test_codec_semaphore_cancelled_waiter_does_not_consume_capacity() {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let (held, _) = semaphore.acquire().now_or_never().unwrap();
        let mut cancelled = Box::pin(semaphore.acquire());
        let mut remaining = Box::pin(semaphore.acquire());
        assert!(cancelled.as_mut().now_or_never().is_none());
        assert!(remaining.as_mut().now_or_never().is_none());
        assert_eq!(semaphore.waiting(), 2);

        drop(cancelled);
        assert_eq!(semaphore.waiting(), 1);
        assert_eq!(semaphore.in_use(), 1);
        drop(held);
        let (permit, wait) = remaining.as_mut().now_or_never().unwrap();
        assert!(wait.is_some());
        assert_eq!(semaphore.waiting(), 0);
        assert_eq!(semaphore.in_use(), 1);
        drop(permit);
        assert_eq!(semaphore.in_use(), 0);
    }

    #[test]
    fn test_codec_semaphore_applies_online_limits_across_clones() {
        let limit = Arc::new(AtomicUsize::new(0));
        let semaphore = CodecSemaphore::new(limit.clone());
        let shared = semaphore.clone();
        assert_eq!(semaphore.semaphore.limit(), 1);
        let (first, _) = semaphore.acquire().now_or_never().unwrap();

        limit.store(2, Ordering::Relaxed);
        assert_eq!(shared.semaphore.limit(), 1);
        let (second, wait) = shared.acquire().now_or_never().unwrap();
        assert!(wait.is_none());
        assert_eq!(semaphore.semaphore.limit(), 2);
        assert_eq!(semaphore.in_use(), 2);

        // Shrinking to zero applies the minimum and keeps both holders alive.
        limit.store(0, Ordering::Relaxed);
        let mut acquire = Box::pin(shared.acquire());
        assert!(acquire.as_mut().now_or_never().is_none());
        assert_eq!(semaphore.semaphore.limit(), 1);
        assert_eq!(semaphore.in_use(), 2);
        assert_eq!(semaphore.waiting(), 1);
        drop(first);
        drop(second);
        assert_eq!(semaphore.in_use(), 0);

        let (permit, wait) = acquire.as_mut().now_or_never().unwrap();
        assert!(wait.is_some());
        assert_eq!(semaphore.in_use(), 1);
        assert_eq!(semaphore.waiting(), 0);
        // Releasing retired holders must not restore the old capacity.
        let mut excess = Box::pin(semaphore.acquire());
        assert!(excess.as_mut().now_or_never().is_none());
        drop(excess);
        drop(permit);
        assert_eq!(semaphore.in_use(), 0);
        assert_eq!(semaphore.waiting(), 0);
    }

    fn assert_fair_acquisition_order(
        semaphore: &CodecSemaphore,
        requests: &[(&'static str, &CodecSemaphore)],
        expected_order: &[&str],
    ) {
        let (mut held, _) = semaphore.acquire().now_or_never().unwrap();
        let mut pool = LocalPool::new();
        let (completed_tx, completed_rx) = mpsc::channel();

        // Park each request before adding the next to establish the arrival order.
        for (index, &(id, child)) in requests.iter().enumerate() {
            let child = child.clone();
            let completed = completed_tx.clone();
            pool.spawner()
                .spawn_local(async move {
                    let (permit, wait) = child.acquire().await;
                    assert!(wait.is_some());
                    assert_eq!(child.in_use(), 1);
                    completed.send((id, permit)).unwrap();
                })
                .unwrap();
            pool.run_until_stalled();
            assert_eq!(semaphore.waiting(), index + 1);
            assert!(matches!(
                completed_rx.try_recv(),
                Err(mpsc::TryRecvError::Empty)
            ));
        }

        // Release one permit at a time and let notifications drive the executor.
        // The receiver retains each acquired permit until the next release.
        for (index, &expected) in expected_order.iter().enumerate() {
            drop(held);
            assert_eq!(semaphore.in_use(), 0);
            pool.run_until_stalled();
            let (id, permit) = completed_rx.try_recv().unwrap();
            assert_eq!(id, expected);
            assert_eq!(semaphore.in_use(), 1);
            assert_eq!(semaphore.waiting(), requests.len() - index - 1);
            assert!(matches!(
                completed_rx.try_recv(),
                Err(mpsc::TryRecvError::Empty)
            ));
            held = permit;
        }
        drop(held);
        assert_eq!(semaphore.in_use(), 0);
        assert_eq!(semaphore.waiting(), 0);
    }

    #[test]
    fn test_codec_semaphore_fair_children_acquire_in_shared_wait_order() {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let a = semaphore.new_fair_child();
        let b = semaphore.new_fair_child();

        // A2 arrives before B1, but A1 is already representing A. With two child
        // representatives, this schedule leaves B1 next when A2 joins the shared queue.
        assert_fair_acquisition_order(
            &semaphore,
            &[("a1", &a), ("a2", &a), ("b1", &b)],
            &["a1", "b1", "a2"],
        );
    }

    #[test]
    fn test_codec_semaphore_nested_children_acquire_in_wait_order_at_each_level() {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let first_keyspace = semaphore.new_fair_child();
        let second_keyspace = semaphore.new_fair_child();
        let a = first_keyspace.new_fair_child();
        let b = first_keyspace.new_fair_child();
        let c = second_keyspace.new_fair_child();
        let d = second_keyspace.new_fair_child();
        let e = first_keyspace.new_fair_child();

        // C1 represents its keyspace, so D1 joins the shared queue behind A1.
        // A1 hands off its stream gate, letting A2 queue at the keyspace gate
        // before B1 and E1. A3 can join that queue only after both have joined.
        assert_fair_acquisition_order(
            &semaphore,
            &[
                ("c1", &c),
                ("d1", &d),
                ("a1", &a),
                ("a2", &a),
                ("a3", &a),
                ("b1", &b),
                ("e1", &e),
            ],
            &["c1", "a1", "d1", "a2", "b1", "e1", "a3"],
        );
    }

    #[test]
    fn test_codec_semaphore_fair_gate_wait_duration_and_counters() {
        let semaphore = CodecSemaphore::new(Arc::new(AtomicUsize::new(1)));
        let child = semaphore.new_fair_child().new_fair_child();
        let (held, wait) = child.acquire().now_or_never().unwrap();
        assert!(wait.is_none());
        assert_eq!(semaphore.in_use(), 1);
        assert_eq!(child.waiting(), 0);

        let mut first = Box::pin(child.acquire());
        assert!(first.as_mut().now_or_never().is_none());
        let mut second = Box::pin(child.acquire());
        let acquisition_start = Instant::now();
        assert!(second.as_mut().now_or_never().is_none());
        assert_eq!(semaphore.waiting(), 2);

        // Cancellation also removes a request that is still at a fairness gate.
        let mut cancelled = Box::pin(child.acquire());
        assert!(cancelled.as_mut().now_or_never().is_none());
        assert_eq!(child.waiting(), 3);
        drop(cancelled);
        assert_eq!(child.waiting(), 2);

        // Polling controls the transitions. The sleeps only give each measured
        // phase a measurable lower bound.
        let gate_wait_start = Instant::now();
        thread::sleep(Duration::from_millis(5));
        let gate_wait = gate_wait_start.elapsed();
        drop(first);
        assert_eq!(semaphore.waiting(), 1);
        assert!(second.as_mut().now_or_never().is_none());
        assert_eq!(child.waiting(), 1);
        assert_eq!(child.in_use(), 1);

        let shared_wait_start = Instant::now();
        thread::sleep(Duration::from_millis(5));
        let shared_wait = shared_wait_start.elapsed();
        drop(held);
        let (permit, wait) = second.as_mut().now_or_never().unwrap();
        let wait = wait.unwrap();
        assert!(wait >= gate_wait + shared_wait);
        assert!(wait <= acquisition_start.elapsed());
        assert_eq!(semaphore.waiting(), 0);
        assert_eq!(semaphore.in_use(), 1);
        drop(permit);
        assert_eq!(child.in_use(), 0);
    }

    #[test]
    fn test_codec_semaphore_waiting_child_applies_limit_after_acquiring() {
        let limit = Arc::new(AtomicUsize::new(1));
        let semaphore = CodecSemaphore::new(limit.clone());
        let child = semaphore.new_fair_child();
        let (held, _) = semaphore.acquire().now_or_never().unwrap();
        let mut acquire = Box::pin(child.acquire());
        assert!(acquire.as_mut().now_or_never().is_none());

        limit.store(2, Ordering::Relaxed);
        assert_eq!(semaphore.semaphore.limit(), 1);
        drop(held);
        let (permit, _) = acquire.as_mut().now_or_never().unwrap();
        assert_eq!(semaphore.semaphore.limit(), 2);
        let (second, wait) = child.acquire().now_or_never().unwrap();
        assert!(wait.is_none());
        assert_eq!(semaphore.in_use(), 2);
        drop((permit, second));
        assert_eq!(semaphore.in_use(), 0);
    }
}
