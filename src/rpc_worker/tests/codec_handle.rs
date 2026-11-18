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

use std::{
    cell::Cell,
    collections::VecDeque,
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use futures::{
    FutureExt, Stream, StreamExt,
    future::{self, BoxFuture},
    stream,
    task::{ArcWake, waker_ref},
};
use kvproto::kvrpcpb::CommandPri;
use parking_lot::{Condvar, Mutex};
use tikv_util::{
    task_reschedule::PollRescheduleContextGuard,
    yatp_pool::{
        KeyspaceMetrics, KeyspaceMetricsKey, KeyspaceMetricsKeyResolver, create_keyspace_metrics,
    },
};

use super::{
    super::{
        CodecMethod, RpcTaskType, RpcWorkerError, RpcWorkerPool, RpcWorkerPoolHandle,
        codec::{CODEC_CHECKPOINT_BYTES, CodecSemaphore, StreamCodecContext},
    },
    DropSpy, account_codec_bytes,
};
use crate::server::config::{RpcWorkerConfig, RpcWorkerRuntimeConfig};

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
        let previous = IN_WORKER.with(|flag| flag.replace(true));
        let ready = {
            defer!({
                IN_WORKER.with(|flag| flag.set(previous));
            });
            task.future.as_mut().now_or_never().is_some()
        };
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
fn test_pool_handle_forwards_submission_and_results() {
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
    let result = rpc.spawn_handle(
        7,
        RpcTaskType::ServerEncode,
        CommandPri::Low,
        Some(12),
        async { 123 },
    );
    assert_eq!(
        control.0.lock().submissions.last().unwrap(),
        &Submission {
            keyspace: 7,
            kind: RpcTaskType::ServerEncode,
            priority: CommandPri::Low,
            task_id: Some(12)
        }
    );
    assert_eq!(drive(&control, result).unwrap(), 123);
    control.0.lock().reject_next = true;
    assert!(
        matches!(rpc.spawn(1, RpcTaskType::StreamRecv, CommandPri::Normal, None, async {}), Err(RpcWorkerError::Internal(message)) if message == "mock rejected task")
    );
    control.0.lock().reject_next = true;
    assert!(matches!(
        rpc.spawn_handle(
            1,
            RpcTaskType::StreamRecv,
            CommandPri::Normal,
            None,
            async {}
        )
        .now_or_never()
        .unwrap(),
        Err(RpcWorkerError::Internal(_))
    ));
}

#[test]
fn test_pool_handle_cancellation_and_result_future_do_not_retain_backend() {
    let (control, rpc) = pool(1, 1);
    let ran = Arc::new(AtomicBool::new(false));
    let seen = ran.clone();
    let cancelled = rpc.spawn_handle(
        1,
        RpcTaskType::StreamRecv,
        CommandPri::Normal,
        None,
        async move {
            seen.store(true, Ordering::Relaxed);
        },
    );
    drop(cancelled);
    control.tick();
    assert!(!ran.load(Ordering::Relaxed));
    let result = rpc.spawn_handle(
        1,
        RpcTaskType::StreamRecv,
        CommandPri::Normal,
        None,
        future::pending::<()>(),
    );
    assert!(!control.poll_one(RpcTaskType::StreamRecv));
    let inner = rpc.codec_handle().inner;
    drop(rpc);
    assert!(inner.upgrade().is_none());
    control.shutdown();
    assert!(matches!(
        result.now_or_never().unwrap(),
        Err(RpcWorkerError::Cancelled(_))
    ));
}

#[test]
fn test_dispatch_rejects_transport_types_without_estimation_or_execution() {
    for kind in [RpcTaskType::StreamRecv, RpcTaskType::StreamSend] {
        let (control, rpc) = pool(1, 1);
        let records = Arc::new(Records::default());
        let mut codec = TestCodec::new();
        codec.forbid_estimation = true;
        let handle = rpc.codec_handle();
        let result = handle.dispatch_codec(42, kind, None, Work::new(0, true, 8, &records), codec);
        assert!(matches!(
            result.now_or_never().unwrap(),
            Err(RpcWorkerError::Internal(_))
        ));
        assert!(control.0.lock().submissions.is_empty());
        assert!(handle.registry.slot_for_test(42).read().is_empty());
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
            42,
            RpcTaskType::ServerEncode,
            Some(9),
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

#[test]
fn test_dispatch_stream_context_is_lazy_reused_and_does_not_borrow_the_producer() {
    let (control, rpc) = pool(1, 2);
    let handle = rpc.codec_handle();
    let records = Arc::new(Records::default());
    let codec = TestCodec::new();
    let (mut context, mut rx) = StreamCodecContext::new();
    let inline = handle.dispatch_codec_impl(
        42,
        RpcTaskType::ServerDecode,
        None,
        Some(&mut context),
        Work::new(0, false, 1, &records),
        &codec,
    );
    assert!(context.keyspace_ctx().is_none());
    assert!(inline.now_or_never().unwrap().unwrap().is_some());
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    let (held, _) = handle.heavy_codec_limiter.acquire().now_or_never().unwrap();
    let first = handle.dispatch_codec_impl(
        42,
        RpcTaskType::ServerDecode,
        None,
        Some(&mut context),
        Work::new(1, true, 8, &records),
        &codec,
    );
    let ctx = Arc::downgrade(context.keyspace_ctx().unwrap());
    assert!(
        first.now_or_never().unwrap().unwrap().is_none(),
        "stream submission must not wait for execution"
    );
    assert!(!control.poll_one(RpcTaskType::ServerDecode));
    drop(held);
    control.tick();
    assert_eq!(rx.try_recv().unwrap().unwrap().0.id, 1);
    let second = handle.dispatch_codec_impl(
        42,
        RpcTaskType::ServerEncode,
        None,
        Some(&mut context),
        Work::new(2, true, 8, &records),
        &codec,
    );
    assert!(Arc::ptr_eq(
        &ctx.upgrade().unwrap(),
        context.keyspace_ctx().unwrap()
    ));
    assert!(second.now_or_never().unwrap().unwrap().is_none());
    let other_handle = rpc.codec_handle();
    let (mut other_context, _other_rx) = StreamCodecContext::new();
    let unpolled = other_handle.dispatch_codec_impl(
        42,
        RpcTaskType::ServerEncode,
        None,
        Some(&mut other_context),
        Work::new(3, true, 8, &records),
        &codec,
    );
    assert!(Arc::ptr_eq(
        &ctx.upgrade().unwrap(),
        other_context.keyspace_ctx().unwrap(),
    ));
    drop(unpolled);
    drop(other_context);
    drop(other_handle);
    drop(context);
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

    for collector in [false, true] {
        let (control, rpc) = pool(1, 1);
        let handle = rpc.codec_handle();
        let records = Arc::new(Records::default());
        let codec = FallbackCodec;
        let ctx = handle.registry.get(42);
        let (mut context, mut rx) = StreamCodecContext::new();
        let (held, _) = handle.heavy_codec_limiter.acquire().now_or_never().unwrap();
        let mut result = Box::pin(handle.dispatch_codec_impl(
            42,
            RpcTaskType::ServerDecode,
            None,
            collector.then_some(&mut context),
            FallbackInput {
                work: Work::new(1, true, 8, &records),
                backlog: ctx.in_spawn_limiter().clone(),
                execution: handle.heavy_codec_limiter.clone(),
            },
            &codec,
        ));
        drop(rpc);

        // Fallback keeps its backlog slot while waiting locally for execution
        // capacity, without submitting a worker or delivering a channel reply.
        assert!(result.as_mut().now_or_never().is_none());
        assert!(result.as_mut().now_or_never().is_none());
        assert_eq!(ctx.in_spawn_limiter().in_use(), 1);
        assert_eq!(handle.heavy_codec_limiter.waiting(), 1);
        assert!(records.executions.lock().is_empty());
        assert!(control.0.lock().submissions.is_empty());
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));

        drop(held);
        let (output, bytes) = result.as_mut().now_or_never().unwrap().unwrap().unwrap();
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
        assert_eq!(ctx.in_spawn_limiter().in_use(), 0);
        assert_eq!(handle.heavy_codec_limiter.in_use(), 0);
        assert_eq!(handle.heavy_codec_limiter.waiting(), 0);
        drop(context);
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected)
        ));
    }
}

#[test]
fn test_stream_validates_before_polling_and_skips_estimation_without_keyspace() {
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
        let mut codec = TestCodec::new();
        codec.forbid_estimation = keyspace.is_none();
        codec.enabled.store(false, Ordering::Relaxed);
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
        assert_eq!(
            estimates.load(Ordering::Relaxed),
            if keyspace.is_some() { 2 } else { 0 }
        );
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
fn test_mixed_stream_processes_every_item_and_small_work_bypasses_execution_limit() {
    for keyspace in [0, 42] {
        let (control, rpc) = pool(1, 3);
        let handle = rpc.codec_handle();
        let records = Arc::new(Records::default());
        let (held, _) = handle.heavy_codec_limiter.acquire().now_or_never().unwrap();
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
        assert_eq!(handle.heavy_codec_limiter.waiting(), 2);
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
        assert_eq!(handle.heavy_codec_limiter.in_use(), 0);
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
                    ctx.in_spawn_limiter().clone(),
                    handle.heavy_codec_limiter.clone(),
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
        assert_eq!(handle.heavy_codec_limiter.in_use(), 2);
        assert_eq!(handle.heavy_codec_limiter.waiting(), 2);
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
    assert_eq!(handle.heavy_codec_limiter.in_use(), 0);
    assert!(
        contexts
            .iter()
            .all(|ctx| ctx.in_spawn_limiter().in_use() == 0)
    );
}

#[derive(Default)]
struct WakeCount(AtomicUsize);
impl ArcWake for WakeCount {
    fn wake_by_ref(this: &Arc<Self>) {
        this.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn checkpoint_poll<S: Stream>(output: Pin<&mut S>, wake: &Arc<WakeCount>) -> Poll<Option<S::Item>> {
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
    let mut output =
        Box::pin(handle.codec_stream(Some(42), RpcTaskType::ServerDecode, rx, TestCodec::new()));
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
fn test_ready_worker_results_are_not_starved_by_ready_submissions() {
    let (control, rpc) = pool(1, 128);
    let handle = rpc.codec_handle();
    let records = Arc::new(Records::default());
    let codec = TestCodec::new();
    let estimates = codec.estimates.clone();
    let (tx, rx) = futures::channel::mpsc::unbounded();
    tx.unbounded_send(Work::new(0, true, 1, &records)).unwrap();
    let mut output = Box::pin(handle.codec_stream(Some(42), RpcTaskType::ServerDecode, rx, codec));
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
                    .in_spawn_limiter()
                    .acquire()
                    .now_or_never()
                    .unwrap()
                    .0
            });
            let execution_held = execution_wait.then(|| {
                handle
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
                                42,
                                RpcTaskType::ServerDecode,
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
                assert_eq!(handle.heavy_codec_limiter.waiting(), 1);
            }
            if backlog_wait {
                assert_eq!(context.in_spawn_limiter().waiting(), 1);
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
            assert_eq!(context.in_spawn_limiter().waiting(), 0);
            assert_eq!(handle.heavy_codec_limiter.waiting(), 0);
            assert_eq!(
                context.in_spawn_limiter().in_use(),
                usize::from(backlog_wait)
            );
            assert_eq!(
                handle.heavy_codec_limiter.in_use(),
                usize::from(execution_wait)
            );
            // Assert cleanup before releasing blockers, so they cannot hide a leak.
            drop(backlog_held);
            drop(execution_held);
            drop(context);
            assert!(weak_context.upgrade().is_none(), "{:?}", case);
            assert!(handle.registry.slot_for_test(42).read().is_empty());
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
        backend.metrics = Some(create_keyspace_metrics(&name));
        let rpc = RpcWorkerPoolHandle::new(backend, &config(1, 1));
        let handle = rpc.codec_handle();
        let ctx = handle.registry.get(42);
        let backlog =
            backlog_wait.then(|| ctx.in_spawn_limiter().acquire().now_or_never().unwrap().0);
        let execution = execution_wait.then(|| {
            handle
                .heavy_codec_limiter
                .acquire()
                .now_or_never()
                .unwrap()
                .0
        });
        let records = Arc::new(Records::default());
        let mut result = Box::pin(handle.dispatch_codec(
            42,
            RpcTaskType::ServerDecode,
            None,
            Work::new(0, true, 8, &records),
            TestCodec::new(),
        ));

        // Bound each async permit wait from outside its acquisition future.
        let mut minimum_wait = Duration::ZERO;
        let backlog_start = Instant::now();
        assert!(result.as_mut().now_or_never().is_none());
        assert_eq!(ctx.in_spawn_limiter().waiting(), usize::from(backlog_wait));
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
            handle.heavy_codec_limiter.waiting(),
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
        backend.metrics = Some(create_keyspace_metrics(&name));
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
        let (held, _) = handle.heavy_codec_limiter.acquire().now_or_never().unwrap();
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
        assert_eq!(ctx.in_spawn_limiter().in_use(), 1);
        assert_eq!(ctx.in_spawn_limiter().waiting(), 1);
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
        assert_eq!(handle.heavy_codec_limiter.waiting(), 1);

        // Complete the first worker, then block execution again. Its result and
        // the later small item must drain while the second heavy item waits.
        drop(held);
        control.tick();
        let (held, _) = handle.heavy_codec_limiter.acquire().now_or_never().unwrap();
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
        assert_eq!(handle.heavy_codec_limiter.waiting(), 1);
        assert_eq!(consumed.load(Ordering::Relaxed), 3);
        assert_eq!(ctx.in_spawn_limiter().in_use(), 1);
        assert_eq!(ctx.in_spawn_limiter().waiting(), 0);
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
        assert_eq!(ctx.in_spawn_limiter().in_use(), 0);
        assert_eq!(handle.heavy_codec_limiter.in_use(), 0);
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
fn test_dispatch_propagates_rejection_or_worker_cancellation_without_leaks() {
    for rejected in [false, true] {
        let (control, rpc) = pool(1, 1);
        let handle = rpc.codec_handle();
        let records = Arc::new(Records::default());
        control.0.lock().reject_next = rejected;
        let mut result = Box::pin(handle.dispatch_codec(
            42,
            RpcTaskType::ServerDecode,
            None,
            Work::new(0, true, 8, &records),
            TestCodec::new(),
        ));
        if !rejected {
            assert!(result.as_mut().now_or_never().is_none());
            control.shutdown();
        }
        let error = result.as_mut().now_or_never().unwrap().unwrap_err();
        assert!(if rejected {
            matches!(error, RpcWorkerError::Internal(_))
        } else {
            matches!(error, RpcWorkerError::Cancelled(_))
        });
        assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
        assert!(records.executions.lock().is_empty());
        assert_eq!(handle.heavy_codec_limiter.in_use(), 0);
        assert!(handle.registry.slot_for_test(42).read().is_empty());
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
    let metrics = create_keyspace_metrics("test-codec-metadata-lifetime");
    backend.metrics = Some(metrics.clone());
    backend.resolver = Arc::new(|_| KeyspaceMetricsKey::Tail);
    let rpc = RpcWorkerPoolHandle::new(backend, &config(1, 1));
    let handle = rpc.codec_handle();
    let cloned = handle.clone();
    let (permit, _) = handle.heavy_codec_limiter.acquire().now_or_never().unwrap();
    assert_eq!(cloned.heavy_codec_limiter.in_use(), 1);
    drop(permit);
    assert_eq!(cloned.heavy_codec_limiter.in_use(), 0);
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
        ctx.in_spawn_limiter().clone(),
        handle.heavy_codec_limiter.clone(),
        0,
    ));
    let mut result = Box::pin(handle.dispatch_codec(
        42,
        RpcTaskType::ServerDecode,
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
        assert_eq!(ctx.in_spawn_limiter().in_use(), 0);
        assert_eq!(handle.heavy_codec_limiter.in_use(), 1);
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
    assert_eq!(handle.heavy_codec_limiter.in_use(), 0);
}

#[test]
fn test_read_pool_backend_executes_codec_tasks_with_rpc_poll_context() {
    use tikv_util::yatp_pool::KeyspaceQueuePolicy;

    use crate::read_pool::build_keyspace_fair_read_pool;

    let owner = build_keyspace_fair_read_pool(
        "test-rpc-worker-backend-codec",
        &super::test_read_pool_config(1),
        KeyspaceQueuePolicy::Multilevel,
    );
    let backend = owner.handle();
    assert!(Arc::ptr_eq(
        RpcWorkerPool::keyspace_metrics(&backend).unwrap(),
        backend.keyspace_metrics().unwrap()
    ));
    assert_eq!(
        RpcWorkerPool::get_metrics_key_resolver(&backend)(42),
        backend.get_metrics_key_resolver()(42)
    );
    let caller = std::thread::current().id();
    for (kind, priority, id) in [
        (RpcTaskType::ServerDecode, CommandPri::Low, Some(99)),
        (RpcTaskType::ServerEncode, CommandPri::High, None),
    ] {
        let (tx, rx) = mpsc::channel();
        RpcWorkerPool::spawn(&backend, 42, kind, priority, id, async move {
            tx.send((
                std::thread::current().id(),
                tikv_util::task_reschedule::is_reschedule_context_active(),
                tracker::get_tls_tracker_token(),
            ))
            .unwrap();
        })
        .unwrap();
        let (worker, context, token) = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_ne!(worker, caller);
        assert!(context);
        assert_eq!(token, tracker::INVALID_TRACKER_TOKEN);
    }
}

#[test]
fn test_dropping_a_started_spawn_result_does_not_abort_its_payload() {
    let (control, rpc) = pool(1, 1);
    let (tx, rx) = futures::channel::oneshot::channel::<()>();
    let drops = Arc::new(AtomicUsize::new(0));
    let payload = DropSpy(drops.clone());
    let result = rpc.spawn_handle(
        42,
        RpcTaskType::StreamRecv,
        CommandPri::Normal,
        None,
        async move {
            let _payload = payload;
            rx.await.unwrap();
        },
    );
    assert!(!control.poll_one(RpcTaskType::StreamRecv));
    drop(result);
    assert_eq!(drops.load(Ordering::Relaxed), 0);
    tx.send(()).unwrap();
    control.tick();
    assert_eq!(drops.load(Ordering::Relaxed), 1);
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
    let mut output = Box::pin(handle.codec_stream(Some(42), RpcTaskType::ServerDecode, rx, codec));
    tx.unbounded_send(Work::new(0, true, 8, &records)).unwrap();
    assert_eq!(
        drive(&control, output.next()).unwrap().unwrap().0,
        Output {
            id: 0,
            worker: false
        }
    );
    assert!(handle.registry.slot_for_test(42).read().is_empty());
    enabled.store(true, Ordering::Relaxed);
    tx.unbounded_send(Work::new(1, true, 8, &records)).unwrap();
    assert!(output.next().now_or_never().is_none());
    let context = Arc::downgrade(&handle.registry.get(42));
    assert_eq!(
        drive(&control, output.next()).unwrap().unwrap().0,
        Output {
            id: 1,
            worker: true
        }
    );
    assert_eq!(context.upgrade().unwrap().in_spawn_limiter().in_use(), 0);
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
    assert_eq!(control.0.lock().submissions.len(), 1);
    drop(tx);
    assert!(output.next().now_or_never().unwrap().is_none());
    assert!(context.upgrade().is_none());
    assert_eq!(records.dropped.load(Ordering::Relaxed), 3);
}

#[test]
fn test_stream_falls_back_after_submission_state_expires_without_duplicate_results() {
    let (control, rpc) = pool(1, 2);
    let handle = rpc.codec_handle();
    let inner = handle.inner.clone();
    let records = Arc::new(Records::default());
    let (tx, rx) = futures::channel::mpsc::unbounded();
    let mut output =
        Box::pin(handle.codec_stream(Some(42), RpcTaskType::ServerDecode, rx, TestCodec::new()));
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
    let (held, _) = handle.heavy_codec_limiter.acquire().now_or_never().unwrap();
    tx.unbounded_send(Work::new(1, true, 8, &records)).unwrap();

    // The expired pool falls back locally while retaining backlog capacity
    // through the shared execution-permit wait.
    assert!(output.next().now_or_never().is_none());
    assert_eq!(handle.registry.get(42).in_spawn_limiter().in_use(), 1);
    assert_eq!(handle.heavy_codec_limiter.waiting(), 1);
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
    assert_eq!(handle.registry.get(42).in_spawn_limiter().in_use(), 0);
    assert_eq!(handle.heavy_codec_limiter.in_use(), 0);
    assert_eq!(handle.heavy_codec_limiter.waiting(), 0);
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
        42,
        RpcTaskType::ServerDecode,
        None,
        Work::new(0, true, 8, &records),
        TestCodec::new(),
    );
    assert_eq!(records.dropped.load(Ordering::Relaxed), 0);
    drop(future);
    assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
    assert!(handle.registry.slot_for_test(42).read().is_empty());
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
    assert!(handle.registry.slot_for_test(42).read().is_empty());
}

#[test]
fn test_stream_submission_failure_is_reported_once_and_later_inline_work_completes() {
    let (control, rpc) = pool(1, 2);
    let records = Arc::new(Records::default());
    control.0.lock().reject_next = true;
    let output = rpc.codec_handle().codec_stream(
        Some(42),
        RpcTaskType::ServerDecode,
        stream::iter([
            Work::new(0, true, 8, &records),
            Work::new(1, false, 1, &records),
        ]),
        TestCodec::new(),
    );
    let results = drive(&control, output.collect::<Vec<_>>());
    assert_eq!(
        results.len(),
        2,
        "expected only one error and one inline result"
    );
    assert!(results.iter().any(|result| matches!(result, Err(RpcWorkerError::Internal(message)) if message == "mock rejected task")));
    let outputs = results
        .into_iter()
        .filter_map(Result::ok)
        .collect::<Vec<_>>();
    assert_eq!(
        outputs,
        vec![(
            Output {
                id: 1,
                worker: false
            },
            1
        )]
    );
    assert_eq!(records.dropped.load(Ordering::Relaxed), 2);
    let handle = rpc.codec_handle();
    assert_eq!(handle.heavy_codec_limiter.in_use(), 0);
    assert!(handle.registry.slot_for_test(42).read().is_empty());
}

#[test]
fn test_stopped_pool_releases_stream_workers_before_the_producer_reaches_eof() {
    let (control, rpc) = pool(1, 1);
    let handle = rpc.codec_handle();
    let records = Arc::new(Records::default());
    let (held, _) = handle.heavy_codec_limiter.acquire().now_or_never().unwrap();
    let (tx, rx) = futures::channel::mpsc::unbounded();
    tx.unbounded_send(Work::new(0, true, 8, &records)).unwrap();
    let mut output =
        Box::pin(handle.codec_stream(Some(42), RpcTaskType::ServerDecode, rx, TestCodec::new()));
    assert!(output.next().now_or_never().is_none());
    let context = Arc::downgrade(&handle.registry.get(42));
    control.tick();
    assert_eq!(context.upgrade().unwrap().in_spawn_limiter().in_use(), 1);
    assert_eq!(handle.heavy_codec_limiter.waiting(), 1);
    assert_eq!(records.dropped.load(Ordering::Relaxed), 0);

    control.shutdown();
    assert_eq!(records.dropped.load(Ordering::Relaxed), 1);
    assert_eq!(handle.heavy_codec_limiter.waiting(), 0);
    assert_eq!(
        handle.heavy_codec_limiter.in_use(),
        1,
        "test blocker must remain held"
    );
    assert_eq!(context.upgrade().unwrap().in_spawn_limiter().in_use(), 0);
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
    assert_eq!(handle.heavy_codec_limiter.in_use(), 0);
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
