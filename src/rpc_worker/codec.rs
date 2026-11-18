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

use futures::{
    channel::oneshot,
    future,
    stream::{self, Stream, StreamExt},
};
use futures_util::future::Either;
use kvproto::kvrpcpb::CommandPri;
use parking_lot::RwLock;
use tikv_util::{
    semaphore::{ResizableSemaphore, SemaphorePermit},
    yatp_pool::{KeyspaceInnerMetricsHandle, KeyspaceMetrics, KeyspaceMetricsKeyResolver},
};
use tokio::sync::mpsc;

use super::pool::{
    RpcTaskType, RpcWorkerError, RpcWorkerPool, RpcWorkerPoolInner, get_keyspace_metrics,
};
use crate::{read_pool::ReadPoolHandle, server::config::RpcWorkerRuntimeConfig};

// Accumulated inline codec bytes between cooperative scheduling checks.
pub(super) const CODEC_CHECKPOINT_BYTES: usize = 256 * 1024;

/// A shared semaphore that applies an online limit before each acquisition.
///
/// Clones share both the desired limit and the applied semaphore capacity.
/// Changing the atomic alone does not wake waiters; another acquisition must
/// observe the change and resize the semaphore. Shrinking leaves existing
/// holders alive, as described by [`ResizableSemaphore`].
#[derive(Debug, Clone)]
pub(super) struct CodecSemaphore {
    // Desired capacity from the online configuration.
    limit: Arc<AtomicUsize>,
    // Live permits, including holders retired by a limit decrease.
    in_use: Arc<AtomicUsize>,
    // Acquisition attempts in the async wait path, excluding permit holders.
    waiting: Arc<AtomicUsize>,
    // Capacity most recently applied by an acquisition attempt.
    semaphore: ResizableSemaphore,
}

impl CodecSemaphore {
    /// Initializes capacity from the shared setting. Zero provides no permits.
    pub fn new(limit: Arc<AtomicUsize>) -> Self {
        let semaphore = ResizableSemaphore::new(limit.load(Ordering::Relaxed));
        Self {
            limit,
            in_use: Arc::new(AtomicUsize::new(0)),
            waiting: Arc::new(AtomicUsize::new(0)),
            semaphore,
        }
    }

    /// Applies the observed limit and acquires an owned, occupancy-counted
    /// permit. Only the waiting path returns a duration. Call
    /// [`Self::waiting`] and [`Self::in_use`] before acquisition to sample
    /// the counts seen by the incoming attempt.
    #[inline]
    pub async fn acquire(&self) -> (CodecSemaphorePermit, Option<Duration>) {
        self.ensure_limit();
        let (permit, wait) = match self.semaphore.try_acquire() {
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
                let permit = self.semaphore.acquire().await;
                (permit, Some(start.elapsed()))
            }
        };
        self.in_use.fetch_add(1, Ordering::Release);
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
    pub fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }

    /// Returns an approximate count of live permits, including holders retired
    /// by a limit decrease. This excludes acquisitions still waiting for a
    /// permit and is not atomic with semaphore acquisition or release.
    #[inline]
    pub fn in_use(&self) -> usize {
        self.in_use.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(super) fn semaphore(&self) -> &ResizableSemaphore {
        &self.semaphore
    }

    #[inline]
    fn ensure_limit(&self) {
        let limit = self.limit.load(Ordering::Relaxed);
        if limit != self.semaphore.limit() {
            self.semaphore.set_limit(limit);
        }
    }
}

/// Keeps occupancy accounting tied to the owned permit, including cancellation.
/// Counts all live holders even when resizing retires their permit IDs.
pub(super) struct CodecSemaphorePermit {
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

pub(super) const KEYSPACE_SLOT_COUNT: usize = 4096;

/// Backlog admission shared by a keyspace's waiting and queued codec tasks.
/// The last strong reference unregisters this generation from the registry.
pub(super) struct KeyspaceContext {
    registry: KeyspaceContextRegistry,
    id: u32,
    in_spawn_limiter: CodecSemaphore,
}
// Context clones must share the same allocation for Weak lookup and cleanup.
static_assertions::assert_not_impl_any!(KeyspaceContext: Clone);

#[cfg(test)]
impl KeyspaceContext {
    pub(super) fn id(&self) -> u32 {
        self.id
    }

    pub(super) fn in_spawn_limiter(&self) -> &CodecSemaphore {
        &self.in_spawn_limiter
    }
}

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
    registry: Arc<[RwLock<HashMap<u32, Weak<KeyspaceContext>>>; KEYSPACE_SLOT_COUNT]>,
}

impl KeyspaceContextRegistry {
    pub fn new(cfg: RpcWorkerRuntimeConfig) -> Self {
        Self {
            cfg,
            registry: Arc::new(std::array::from_fn(|_| RwLock::new(HashMap::new()))),
        }
    }

    /// Reuses the live context or creates one when no stream or pending offload
    /// retains it. Streams keep the Arc until input EOF; pending offloads keep
    /// it through admission and worker-side waiting to share the same limiter.
    pub fn get(&self, keyspace_id: u32) -> Arc<KeyspaceContext> {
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
            in_spawn_limiter: CodecSemaphore::new(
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

#[cfg(test)]
impl KeyspaceContextRegistry {
    pub(super) fn slot_for_test(
        &self,
        keyspace_id: u32,
    ) -> &RwLock<HashMap<u32, Weak<KeyspaceContext>>> {
        self.slot(keyspace_id)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.registry.iter().all(|slot| slot.read().is_empty())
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

/// Owns an offload's input, execution admission, and optional stream reply.
/// Dropping unconsumed work reports cancellation through the stream sender.
pub(super) struct CodecGuard<I, O> {
    codec_type: RpcTaskType,
    // Remains Some through all async waits; taken only for synchronous execution.
    input: Option<I>,
    limiter: CodecSemaphore,
    tx: Option<mpsc::UnboundedSender<Result<(O, usize), RpcWorkerError>>>,
    metrics: Option<Arc<KeyspaceInnerMetricsHandle>>,
}

impl<I, O> CodecGuard<I, O> {
    #[inline]
    pub fn new(
        codec_type: RpcTaskType,
        input: I,
        limiter: CodecSemaphore,
        tx: Option<mpsc::UnboundedSender<Result<(O, usize), RpcWorkerError>>>,
        metrics: Option<Arc<KeyspaceInnerMetricsHandle>>,
    ) -> Self {
        Self {
            codec_type,
            input: Some(input),
            limiter,
            tx,
            metrics,
        }
    }

    /// Returns whether the result is delivered through the stream channel.
    #[inline]
    pub fn is_async(&self) -> bool {
        self.tx.is_some()
    }

    /// Disables channel delivery and drop-time cancellation replies so `codec`
    /// returns its result directly. The input remains owned by this guard.
    #[inline]
    pub fn remove_collector(&mut self) {
        self.tx.take();
    }

    /// Acquires shared execution capacity, then runs the synchronous codec.
    /// Returns `Some(result)` without a sender; otherwise sends the result and
    /// returns `None`. The execution permit is held through result delivery.
    ///
    /// `waited_permit_duration` carries any completed async permit wait from
    /// earlier admission. `None` means no earlier acquisition had to wait.
    ///
    /// With a collector, receiver closure is checked before admission when both
    /// branches are ready. A polled wait exits on closure and releases the
    /// keyspace slot; a synchronous codec already started runs to completion.
    pub async fn codec(
        mut self,
        waited_permit_duration: Option<Duration>,
        f: impl FnOnce(I) -> (O, usize),
    ) -> Result<Option<(O, usize)>, RpcWorkerError> {
        if self.input.is_none() {
            return Err(RpcWorkerError::Internal(
                "codec has already been performed".to_string(),
            ));
        };

        let (_permit, wait) = match self.tx.as_ref() {
            Some(tx) => {
                tokio::select! {
                    biased;
                    _ = tx.closed() => return Err(RpcWorkerError::Cancelled("result channel closed".to_string())),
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

        let Some(tx) = self.tx.take() else {
            return Ok(Some(result));
        };

        if tx.send(Ok(result)).is_err() {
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
        if let (Some(_), Some(tx)) = (self.input.take(), self.tx.take()) {
            // The receiver may already be gone; cancellation needs no reply.
            let _ = tx.send(Err(RpcWorkerError::Cancelled(
                "worker codec dropped without sending result".to_string(),
            )));
        }
    }
}

/// Retains one stream's admission state and shares its worker-result sender.
pub(super) struct StreamCodecContext<O> {
    // Initialized on the first offload. Keeps the shared per-keyspace limiter
    // alive between messages, even when the backlog drains. The registry holds
    // only Weak references, so otherwise each offload could rebuild its semaphore.
    keyspace_ctx: Option<Arc<KeyspaceContext>>,
    // The producer takes its sender at EOF; admitted workers retain their clones.
    collector: mpsc::UnboundedSender<Result<(O, usize), RpcWorkerError>>,
}

impl<O> StreamCodecContext<O> {
    /// Creates stream state without allocating per-keyspace admission capacity.
    pub fn new() -> (
        Self,
        mpsc::UnboundedReceiver<Result<(O, usize), RpcWorkerError>>,
    ) {
        let (tx, rx) = mpsc::unbounded_channel();
        (
            StreamCodecContext {
                keyspace_ctx: None,
                collector: tx,
            },
            rx,
        )
    }

    #[cfg(test)]
    pub(super) fn keyspace_ctx(&self) -> Option<&Arc<KeyspaceContext>> {
        self.keyspace_ctx.as_ref()
    }
}

impl<O> Clone for StreamCodecContext<O> {
    fn clone(&self) -> Self {
        // Share the context and sender without requiring O: Clone.
        Self {
            keyspace_ctx: self.keyspace_ctx.clone(),
            collector: self.collector.clone(),
        }
    }
}

/// Adaptive codec dispatch that does not keep the read-pool queue alive.
///
/// Clones share independent limiters and metrics plus a Weak submission handle.
/// Once all strong [`RpcWorkerPoolHandle`](super::RpcWorkerPoolHandle)s
/// disappear, offloads fall back to inline execution. Underlying executor
/// shutdown is controlled separately by the read-pool owner and is not detected
/// by Weak upgrade.
pub struct CodecHandle<P: RpcWorkerPool = ReadPoolHandle> {
    pub(super) inner: Weak<RpcWorkerPoolInner<P>>,
    pub(super) registry: KeyspaceContextRegistry,
    pub(super) heavy_codec_limiter: CodecSemaphore,
    pub(super) metrics: Option<Arc<KeyspaceMetrics>>,
    // Captures only the active-set classifier, never the queue or read-pool handle.
    pub(super) metrics_key_resolver: KeyspaceMetricsKeyResolver,
    // Shared by clones to emit at most one diagnostic on failed upgrade.
    pub(super) closed: Arc<AtomicBool>,
}

impl<P: RpcWorkerPool> Clone for CodecHandle<P> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            registry: self.registry.clone(),
            heavy_codec_limiter: self.heavy_codec_limiter.clone(),
            metrics: self.metrics.clone(),
            metrics_key_resolver: self.metrics_key_resolver.clone(),
            closed: self.closed.clone(),
        }
    }
}

impl<P: RpcWorkerPool> CodecHandle<P> {
    /// Runs a codec over stream inputs and returns outputs with processed
    /// bytes.
    ///
    /// Without a keyspace, every input runs inline without offload estimation.
    /// With a keyspace, the owned strategy estimates each input and selects
    /// inline or low-priority worker execution. Only inline codec bytes count
    /// toward cooperative checkpoints on the stream's polling task.
    ///
    /// Offloads acquire a per-keyspace slot shared by all streams and both
    /// codec directions before submission. When all slots are held, input
    /// polling pauses while completed results can still be received. A slot
    /// covers queued work and the shared execution-permit wait, ending before
    /// codec execution. Online limit decreases do not cancel existing work.
    /// Results use an unbounded channel; slots are released before codecs run,
    /// independently of output consumption. Worker and inline results can be
    /// delivered out of input order.
    ///
    /// At input EOF, the producer releases its sender. Output then drains until
    /// every worker sender is dropped. Dropping output closes the receiver;
    /// polled workers can then stop before codec execution or cancel their
    /// execution-permit wait. A running synchronous codec is not interrupted.
    ///
    /// Constructing the stream does not consume input. Estimation, inline work,
    /// and worker submission happen as the returned stream is polled.
    ///
    /// Only `ServerDecode` and `ServerEncode` are valid. An invalid task type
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
            let err = RpcWorkerError::Internal(format!(
                "invalid RPC codec task type {codec_type:?}: expected ServerDecode or ServerEncode"
            ));
            return Either::Left(stream::once(future::ready(Err(err))));
        }

        let (stream_ctx, mut rx) = StreamCodecContext::new();
        let mut stream_ctx = Some(stream_ctx);
        let mut processed_bytes = 0usize;
        let handle = self.clone();
        let inline = stream
            .map(Some)
            .chain(stream::once(future::ready(None)))
            .then(move |object| {
                let Some(input) = object else {
                    // The closure outlives input EOF. Release its context and
                    // sender; admitted workers retain their own state and senders
                    // until completion, which can then close `rx`.
                    drop(stream_ctx.take());
                    #[cfg(feature = "failpoints")]
                    if codec_type == RpcTaskType::ServerDecode {
                        fail::fail_point!("rpc_worker_decode_stream_input_eof");
                    }
                    return Either::Left(future::ready(None));
                };

                let keyspace_id = match keyspace_id {
                    Some(id) => id,
                    _ => {
                        return Either::Left(future::ready(Some(Ok(C::codec(input)))));
                    }
                };

                let fut = handle.dispatch_codec_impl(
                    keyspace_id,
                    codec_type,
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
        // Filter submission placeholders only after select, giving worker
        // results a polling opportunity between consecutive submissions.
        let results = stream::poll_fn(move |cx| rx.poll_recv(cx)).map(Some);
        Either::Right(stream::select(inline, results).filter_map(future::ready))
    }

    /// Dispatches one input inline or to a low-priority RPC worker.
    ///
    /// Validates `codec_type` and estimates offload before returning. Polling
    /// the future performs inline work or acquires per-keyspace backlog
    /// capacity before submitting and awaiting a worker. Backlog capacity
    /// is shared with stream offloads and released after global execution
    /// capacity is acquired, before running the codec. If the strong pool state
    /// has been released, the caller waits for the same execution capacity and
    /// runs the selected offload inline.
    ///
    /// Only `ServerDecode` and `ServerEncode` are accepted. The future owns its
    /// input and weak dispatch state, borrowing neither this handle nor
    /// `codec`.
    pub fn dispatch_codec<C, I, O>(
        &self,
        keyspace_id: u32,
        codec_type: RpcTaskType,
        task_id: Option<u64>,
        input: I,
        codec: C,
    ) -> impl Future<Output = Result<(O, usize), RpcWorkerError>> + Send + 'static
    where
        C: CodecMethod<I, O> + Send + 'static,
        I: Send + 'static,
        O: Send + 'static,
    {
        let fut = self.dispatch_codec_impl(keyspace_id, codec_type, task_id, None, input, &codec);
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
    /// With a stream collector, offloads return `None` after submission;
    /// workers send results through the collector. Rejection returns the
    /// submission error, while accepted work dropped before execution sends
    /// cancellation through the collector. Without a collector,
    /// offloads await the worker result and return `Some`. Weak upgrade
    /// failure waits for shared execution capacity on the caller, then runs
    /// inline and returns `Some` directly.
    pub(super) fn dispatch_codec_impl<C, I, O>(
        &self,
        keyspace_id: u32,
        codec_type: RpcTaskType,
        task_id: Option<u64>,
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
        if !is_codec_task || !codec.estimate_offload(&input) {
            return Either::Left(async move {
                if !is_codec_task {
                    return Err(RpcWorkerError::Internal(format!(
                        "invalid RPC codec task type {codec_type:?}: expected ServerDecode or ServerEncode"
                    )));
                }
                Ok(Some(C::codec(input)))
            });
        }

        let (keyspace_ctx, collector) = match stream_ctx {
            Some(ctx) => {
                // Keep the shared limiter alive between offloads: the registry
                // holds only Weak references, so an empty backlog could otherwise
                // drop the context and force the next offload to rebuild its semaphore.
                let keyspace_ctx = ctx
                    .keyspace_ctx
                    .get_or_insert_with(|| self.registry.get(keyspace_id))
                    .clone();
                (
                    keyspace_ctx,
                    (!ctx.collector.is_closed()).then(|| ctx.collector.clone()),
                )
            }
            None => (self.registry.get(keyspace_id), None),
        };
        let handle = self.clone();
        Either::Right(async move {
            let codec = CodecGuard::new(
                codec_type,
                input,
                handle.heavy_codec_limiter.clone(),
                collector,
                get_keyspace_metrics(
                    keyspace_id,
                    handle.metrics.as_ref(),
                    handle.metrics_key_resolver.clone(),
                )
                .map(|mut h| h.get()),
            );
            handle
                .spawn_codec::<_, _, C>(keyspace_ctx, task_id, codec)
                .await
        })
    }

    /// On poll, acquires backlog capacity shared by single calls and streams
    /// within the keyspace before upgrading and submitting to the pool.
    /// Stream submissions return `None`; single calls await their worker reply.
    /// The strong pool reference is held only for synchronous submission.
    /// If submission state has expired, the caller waits for shared execution
    /// capacity and receives the inline result directly.
    async fn spawn_codec<I, O, C>(
        &self,
        ctx: Arc<KeyspaceContext>,
        task_id: Option<u64>,
        mut guard: CodecGuard<I, O>,
    ) -> Result<Option<(O, usize)>, RpcWorkerError>
    where
        I: Send + 'static,
        O: Send + 'static,
        C: CodecMethod<I, O> + Send + 'static,
    {
        let keyspace_id = ctx.id;
        // A permit owns only the semaphore. Keep the context alive too, so work
        // pending after stream EOF still shares the same registry entry.
        let (permit, waited_permit_duration) = {
            // Record offload entry before waiting; later cancellation or submission
            // failure leaves the entry and backlog sample recorded.
            if let Some(metrics) = guard.metrics.as_ref() {
                // Spawn permit holders have not started codec execution. Together
                // with admission waiters they form this keyspace's codec backlog.
                // The two counters are sampled separately, so this is approximate.
                let limiter = &ctx.in_spawn_limiter;
                let backlog = limiter.waiting() + limiter.in_use();
                metrics.observe_rpc_worker_heavy_codec_entry(backlog);
            }
            ctx.in_spawn_limiter.acquire().await
        };
        let permit = (ctx, permit);
        let run_codec = move |guard: CodecGuard<I, O>| async move {
            guard
                .codec(waited_permit_duration, move |input| {
                    // Shared execution capacity has been acquired. Release the
                    // keyspace backlog permit and context before running the codec.
                    drop(permit);
                    C::codec(input)
                })
                .await
        };

        let Some(inner) = self.upgrade() else {
            // Wait for shared execution capacity on the caller. The callback
            // then releases backlog capacity before executing the codec.
            guard.remove_collector();
            return run_codec(guard).await;
        };

        let codec_type = guard.codec_type;
        if guard.is_async() {
            let (guard_tx, guard_rx) = oneshot::channel();
            // Transfer the guard only after the pool accepts the task.
            let submitted = inner.spawn(
                keyspace_id,
                codec_type,
                CommandPri::Low,
                task_id,
                async move {
                    if let Ok(guard) = guard_rx.await {
                        let _ = run_codec(guard).await;
                    }
                },
            );
            if let Err(err) = submitted {
                // Suppress the guard's drop-time cancellation reply. The
                // caller receives the original submission error below.
                guard.remove_collector();
                return Err(err);
            }
            // If an accepted worker was already dropped, send returns the
            // guard and dropping it reports cancellation to the collector.
            let _ = guard_tx.send(guard);
            Ok(None)
        } else {
            let fut = inner.spawn_handle(
                keyspace_id,
                codec_type,
                CommandPri::Low,
                task_id,
                run_codec(guard),
            );
            // Release the strong pool reference before awaiting the worker result.
            // The caller may itself run on this pool, so retaining `inner` across
            // the wait could create a task/queue reference cycle.
            drop(inner);
            fut.await?
        }
    }

    /// Borrows submission ownership briefly; failure is shared across clones
    /// only for one-time logging, not for interrupting existing codec waits.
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
pub(super) fn account_codec_bytes(processed_bytes: &mut usize, new_processed_bytes: usize) -> bool {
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
fn codec_check_reschedule(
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
