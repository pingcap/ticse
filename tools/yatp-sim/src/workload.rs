// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError},
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use cpu_time::ThreadTime;
use kvproto::kvrpcpb::CommandPri;
use prometheus::Counter;
use rand::{Rng, SeedableRng, rngs::StdRng};
use resource_control::{CpuTokenHandle, ReadLimiter};
use tikv::read_pool::{ReadPoolHandle, ReadPoolTaskPollCpuRecorder};
use tikv_util::yatp_pool::{FairCpuBudgetAction, fair_cpu_checkpoint};

use crate::{
    config::{ArrivalMode, CpuAdmissionMode, Priority, SimulatorConfig, TaskConfig},
    metrics::{
        CpuAdmissionMetricsReport, KeyspaceDescriptor, KeyspaceMetricStore, MetricsRecorder,
        ReportData, TaskDescriptor,
    },
};

const MAX_READY_COMPLETIONS_PER_TICK: usize = 1_024;
const CPU_TIME_CHECK_BATCH_SIZE: usize = 64;
const FAIR_GLOBAL_CPU_TASK_TYPE: u8 = 1;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct GeneratorEvent {
    at: Duration,
    runtime_id: usize,
}

#[derive(Clone, Copy, Debug)]
struct Completion {
    runtime_id: usize,
    completed: bool,
    latency: Duration,
}

/// Delivers completion only after `ObserveReadPoolTaskFuture` has recorded its
/// final poll into `KeyspaceMetrics`.
#[derive(Debug)]
struct TaskCompletionObserver {
    runtime_id: usize,
    submitted_at: Instant,
    completion_tx: Sender<Completion>,
    completion: Mutex<Option<Completion>>,
    task_poll_cpu_time: Counter,
    fair_global_cpu_request_deadline: Option<Instant>,
}

impl TaskCompletionObserver {
    fn new(
        runtime_id: usize,
        submitted_at: Instant,
        completion_tx: Sender<Completion>,
        task_poll_cpu_time: Counter,
        fair_global_cpu_request_deadline: Option<Instant>,
    ) -> Self {
        Self {
            runtime_id,
            submitted_at,
            completion_tx,
            completion: Mutex::new(None),
            task_poll_cpu_time,
            fair_global_cpu_request_deadline,
        }
    }

    fn record_task_result(&self, completed: bool) {
        let mut completion = self
            .completion
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        debug_assert!(completion.is_none());
        *completion = Some(Completion {
            runtime_id: self.runtime_id,
            completed,
            latency: self.submitted_at.elapsed(),
        });
    }
}

impl ReadPoolTaskPollCpuRecorder for TaskCompletionObserver {
    fn observe_poll_cpu_time(&self, cpu_time: Duration) {
        // KeyspaceMetrics remains the source of keyspace CPU. This additional
        // counter supplies the task-runtime dimension that KeyspaceMetrics
        // does not expose.
        self.task_poll_cpu_time.inc_by(cpu_time.as_secs_f64());
    }

    fn request_deadline(&self) -> Option<Instant> {
        self.fair_global_cpu_request_deadline
    }

    fn uses_fair_global_cpu_gate(&self) -> bool {
        self.fair_global_cpu_request_deadline.is_some()
    }

    fn fair_global_cpu_task_type(&self) -> Option<u8> {
        self.fair_global_cpu_request_deadline
            .map(|_| FAIR_GLOBAL_CPU_TASK_TYPE)
    }

    fn finish(&self) {
        let completion = self
            .completion
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .unwrap_or_else(|| Completion {
                runtime_id: self.runtime_id,
                completed: false,
                latency: self.submitted_at.elapsed(),
            });
        let _ = self.completion_tx.send(completion);
    }
}

#[derive(Debug)]
struct TaskRuntime {
    runtime_id: usize,
    keyspace_id: u32,
    config: Arc<TaskConfig>,
    start_time: Duration,
    end_time: Duration,
    total_arrivals: u64,
    outstanding: usize,
    next_offer_sequence: u64,
}

struct WorkloadPlan {
    keyspaces: Vec<KeyspaceDescriptor>,
    tasks: Vec<TaskDescriptor>,
    runtimes: Vec<TaskRuntime>,
}

impl TaskRuntime {
    fn arrival_deadline(&self, offer_sequence: u64) -> Duration {
        debug_assert!(offer_sequence < self.total_arrivals);
        let qps = self
            .config
            .qps
            .expect("validated open-loop task should have qps");
        self.start_time
            .checked_add(Duration::from_secs_f64(offer_sequence as f64 / qps))
            .expect("validated open-loop deadline should not overflow")
    }

    fn arrivals_due(&self, now: Duration) -> u64 {
        debug_assert_eq!(self.config.arrival_mode, ArrivalMode::OpenLoop);
        let mut first = self.next_offer_sequence;
        let mut end = self.total_arrivals;
        while first < end {
            let middle = first + (end - first) / 2;
            if self.arrival_deadline(middle) <= now {
                first = middle + 1;
            } else {
                end = middle;
            }
        }
        first
    }
}

struct WorkloadRunner<'a> {
    config: &'a SimulatorConfig,
    handle: &'a ReadPoolHandle,
    legacy_read_limiter: Option<ReadLimiter>,
    runtimes: Vec<TaskRuntime>,
    events: BinaryHeap<Reverse<GeneratorEvent>>,
    completion_tx: Sender<Completion>,
    completion_rx: Receiver<Completion>,
    deferred_completion: Option<Completion>,
    cancelled: Arc<AtomicBool>,
    next_task_id: u64,
    metrics: MetricsRecorder,
    cpu_admission_metrics: Arc<CpuAdmissionMetrics>,
}

#[derive(Default)]
struct CpuAdmissionMetrics {
    initial_retry_count: AtomicU64,
    initial_wait_nanos: AtomicU64,
    runtime_allocation_count: AtomicU64,
    runtime_wait_nanos: AtomicU64,
    request_timeout_count: AtomicU64,
}

impl CpuAdmissionMetrics {
    fn report(&self) -> CpuAdmissionMetricsReport {
        CpuAdmissionMetricsReport {
            initial_retry_count: self.initial_retry_count.load(Ordering::Relaxed),
            initial_wait_seconds: Duration::from_nanos(
                self.initial_wait_nanos.load(Ordering::Relaxed),
            )
            .as_secs_f64(),
            runtime_allocation_count: self.runtime_allocation_count.load(Ordering::Relaxed),
            runtime_wait_seconds: Duration::from_nanos(
                self.runtime_wait_nanos.load(Ordering::Relaxed),
            )
            .as_secs_f64(),
            request_timeout_count: self.request_timeout_count.load(Ordering::Relaxed),
        }
    }

    fn add_wait(target: &AtomicU64, elapsed: Duration) {
        let nanos = elapsed.as_nanos().min(u64::MAX as u128) as u64;
        target.fetch_add(nanos, Ordering::Relaxed);
    }
}

pub fn run(
    config: &SimulatorConfig,
    handle: &ReadPoolHandle,
    legacy_read_limiter: Option<ReadLimiter>,
    metric_store: KeyspaceMetricStore,
) -> Result<ReportData> {
    WorkloadRunner::new(config, handle, legacy_read_limiter, metric_store)?.run()
}

impl<'a> WorkloadRunner<'a> {
    fn new(
        config: &'a SimulatorConfig,
        handle: &'a ReadPoolHandle,
        legacy_read_limiter: Option<ReadLimiter>,
        metric_store: KeyspaceMetricStore,
    ) -> Result<Self> {
        let (completion_tx, completion_rx) = mpsc::channel();
        let plan = build_workload_plan(config)?;
        let metrics = MetricsRecorder::new(config, plan.keyspaces, plan.tasks, metric_store)?;
        let cpu_admission_metrics = Arc::new(CpuAdmissionMetrics::default());
        let runtimes = plan.runtimes;
        let events = runtimes
            .iter()
            .map(|runtime| {
                Reverse(GeneratorEvent {
                    at: runtime.start_time,
                    runtime_id: runtime.runtime_id,
                })
            })
            .collect();
        Ok(Self {
            config,
            handle,
            legacy_read_limiter,
            runtimes,
            events,
            completion_tx,
            completion_rx,
            deferred_completion: None,
            cancelled: Arc::new(AtomicBool::new(false)),
            next_task_id: 0,
            metrics,
            cpu_admission_metrics,
        })
    }

    fn run(mut self) -> Result<ReportData> {
        let started_at = Instant::now();
        let generation_end = self.config.duration.0;

        while started_at.elapsed() < generation_end {
            let mut now = started_at.elapsed();
            if now >= generation_end {
                break;
            }
            if now >= self.metrics.next_capture_deadline() {
                self.metrics.capture_if_due(now)?;
                continue;
            }
            if let Some(completion) = self.deferred_completion.take() {
                self.process_completion(completion, now, generation_end)?;
                continue;
            }

            self.process_ready_completions(started_at, generation_end)?;
            now = started_at.elapsed();
            if now >= generation_end {
                break;
            }
            if now >= self.metrics.next_capture_deadline() {
                continue;
            }
            self.process_due_events(started_at, generation_end)?;

            let now = started_at.elapsed();
            if now >= generation_end {
                break;
            }
            if now >= self.metrics.next_capture_deadline() {
                continue;
            }
            let next_event_at = self
                .events
                .peek()
                .map(|event| event.0.at)
                .unwrap_or(generation_end)
                .min(generation_end);
            let next_wakeup_at = next_event_at.min(self.metrics.next_capture_deadline());
            let wait = next_wakeup_at.saturating_sub(now);
            match self.completion_rx.recv_timeout(wait) {
                Ok(completion) => {
                    let now = started_at.elapsed();
                    if now >= generation_end || now >= self.metrics.next_capture_deadline() {
                        self.defer_completion(completion);
                    } else {
                        self.process_completion(completion, now, generation_end)?;
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    anyhow::bail!("workload completion channel disconnected unexpectedly")
                }
            }
        }

        // Count every configured open-loop arrival even if the controller was
        // too busy to process its deadline before generation stopped.
        self.suppress_unprocessed_open_loop_arrivals();
        let generation_end_elapsed = started_at.elapsed();
        let has_drain_work = self.outstanding_task_count() > 0;
        self.metrics
            .capture_generation_end(generation_end_elapsed)?;
        if !self.config.drain_on_stop {
            self.cancelled.store(true, Ordering::Release);
        }
        self.wait_for_outstanding(started_at, generation_end)?;
        let finished_at = if has_drain_work {
            started_at.elapsed()
        } else {
            generation_end_elapsed
        };
        let mut report = self.metrics.finish(finished_at)?;
        report.cpu_admission = self.cpu_admission_metrics.report();
        Ok(report)
    }

    fn process_ready_completions(
        &mut self,
        started_at: Instant,
        generation_end: Duration,
    ) -> Result<usize> {
        let mut processed = 0;
        while processed < MAX_READY_COMPLETIONS_PER_TICK {
            let now = started_at.elapsed();
            if now >= generation_end || now >= self.metrics.next_capture_deadline() {
                return Ok(processed);
            }
            match self.completion_rx.try_recv() {
                Ok(completion) => {
                    let now = started_at.elapsed();
                    if now >= generation_end || now >= self.metrics.next_capture_deadline() {
                        self.defer_completion(completion);
                        return Ok(processed);
                    }
                    self.process_completion(completion, now, generation_end)?;
                    processed += 1;
                }
                Err(TryRecvError::Empty) => return Ok(processed),
                Err(TryRecvError::Disconnected) => {
                    anyhow::bail!("workload completion channel disconnected unexpectedly")
                }
            }
        }
        Ok(processed)
    }

    fn process_completion(
        &mut self,
        completion: Completion,
        now: Duration,
        generation_end: Duration,
    ) -> Result<()> {
        let should_replace = {
            let runtime = self
                .runtimes
                .get_mut(completion.runtime_id)
                .context("completion references an unknown task runtime")?;
            ensure!(runtime.outstanding > 0, "task runtime completion underflow");
            runtime.outstanding -= 1;
            runtime.config.arrival_mode == ArrivalMode::ClosedLoop
                && now < generation_end
                && now < runtime.end_time
        };
        self.metrics.record_completion(
            completion.runtime_id,
            completion.completed,
            completion.latency,
        );

        if should_replace {
            self.metrics.record_offered(completion.runtime_id, 1);
            self.submit_next(completion.runtime_id)?;
        }
        Ok(())
    }

    fn process_due_events(&mut self, started_at: Instant, generation_end: Duration) -> Result<()> {
        while let Some(Reverse(event)) = self.events.peek().copied() {
            let now = started_at.elapsed();
            if now >= generation_end || now >= self.metrics.next_capture_deadline() {
                break;
            }
            if event.at > now {
                break;
            }
            self.events.pop();
            if now >= self.runtimes[event.runtime_id].end_time {
                self.suppress_remaining_open_loop_arrivals(event.runtime_id);
                continue;
            }
            match self.runtimes[event.runtime_id].config.arrival_mode {
                ArrivalMode::ClosedLoop => {
                    if self.fill_closed_loop(event.runtime_id, started_at, generation_end)? {
                        self.events.push(Reverse(GeneratorEvent {
                            at: started_at.elapsed(),
                            runtime_id: event.runtime_id,
                        }));
                        break;
                    }
                }
                ArrivalMode::OpenLoop => {
                    self.process_open_loop(event.runtime_id, started_at, generation_end, now)?
                }
            }
        }
        Ok(())
    }

    fn fill_closed_loop(
        &mut self,
        runtime_id: usize,
        started_at: Instant,
        generation_end: Duration,
    ) -> Result<bool> {
        let available = {
            let runtime = &self.runtimes[runtime_id];
            runtime.config.concurrency - runtime.outstanding
        };
        for _ in 0..available {
            let now = started_at.elapsed();
            if now >= generation_end || now >= self.runtimes[runtime_id].end_time {
                break;
            }
            if now >= self.metrics.next_capture_deadline() {
                return Ok(true);
            }
            self.metrics.record_offered(runtime_id, 1);
            self.submit_next(runtime_id)?;
        }
        Ok(false)
    }

    fn process_open_loop(
        &mut self,
        runtime_id: usize,
        started_at: Instant,
        generation_end: Duration,
        now: Duration,
    ) -> Result<()> {
        let (start_sequence, due, available) = {
            let runtime = &self.runtimes[runtime_id];
            (
                runtime.next_offer_sequence,
                runtime.arrivals_due(now).max(runtime.next_offer_sequence),
                runtime.config.concurrency - runtime.outstanding,
            )
        };
        let pending = due.saturating_sub(start_sequence);
        let to_submit = pending.min(available as u64);
        let mut submitted = 0;
        let mut interrupted = false;
        for _ in 0..to_submit {
            let current = started_at.elapsed();
            if current >= generation_end
                || current >= self.runtimes[runtime_id].end_time
                || current >= self.metrics.next_capture_deadline()
            {
                interrupted = true;
                break;
            }
            self.submit_next(runtime_id)?;
            submitted += 1;
        }
        let processed = if interrupted { submitted } else { pending };
        self.metrics.record_offered(runtime_id, processed);
        self.metrics
            .record_suppressed(runtime_id, processed.saturating_sub(submitted));

        // Arrivals beyond the concurrency limit are intentionally suppressed.
        // If a metrics boundary interrupts submission, leave the remaining due
        // arrivals on the timeline so the controller resumes them after the
        // snapshot.
        self.runtimes[runtime_id].next_offer_sequence = start_sequence + processed;
        let runtime = &self.runtimes[runtime_id];
        if runtime.next_offer_sequence < runtime.total_arrivals {
            let next_at = runtime.arrival_deadline(runtime.next_offer_sequence);
            self.events.push(Reverse(GeneratorEvent {
                at: next_at,
                runtime_id,
            }));
        }
        Ok(())
    }

    fn submit_next(&mut self, runtime_id: usize) -> Result<()> {
        let (identity, keyspace_id, priority, task_config) = {
            let runtime = &mut self.runtimes[runtime_id];
            let identity = TaskIdentity {
                seed: self.config.random_seed,
                runtime_id: runtime.runtime_id as u64,
                offer_sequence: runtime.next_offer_sequence,
            };
            runtime.next_offer_sequence = runtime
                .next_offer_sequence
                .checked_add(1)
                .context("task offer sequence overflow")?;
            (
                identity,
                runtime.keyspace_id,
                command_priority(runtime.config.priority),
                runtime.config.clone(),
            )
        };

        let completion_tx = self.completion_tx.clone();
        let cancelled = self.cancelled.clone();
        let submitted_at = Instant::now();
        let admission = &self.config.read_pool.global_cpu_admission;
        let fair_global_cpu_request_deadline = (self.config.read_pool.cpu_admission_mode
            == CpuAdmissionMode::FairGlobal)
            .then(|| {
                submitted_at
                    .checked_add(admission.request_timeout.0)
                    .context("fair global CPU admission request deadline overflow")
            })
            .transpose()?;
        let admit_interval_us = (self.config.read_pool.cpu_admission_mode
            == CpuAdmissionMode::FairGlobal)
            .then_some(admission.admit_interval_us);
        let legacy_admission =
            self.legacy_read_limiter
                .clone()
                .map(|read_limiter| LegacyAdmission {
                    read_limiter,
                    keyspace_id,
                    allocation_us: admission.admit_interval_us,
                    request_timeout: admission.request_timeout.0,
                    metrics: self.cpu_admission_metrics.clone(),
                });
        let completion_observer = Arc::new(TaskCompletionObserver::new(
            runtime_id,
            submitted_at,
            completion_tx,
            self.metrics.task_poll_cpu_counter(runtime_id),
            fair_global_cpu_request_deadline,
        ));
        let future_completion_observer = completion_observer.clone();
        let task_id = self.next_task_id;
        self.next_task_id = self
            .next_task_id
            .checked_add(1)
            .context("YATP task ID overflow")?;
        self.handle
            .spawn_with_poll_cpu_recorder(
                async move {
                    let completed = run_task(
                        task_config,
                        identity,
                        cancelled,
                        admit_interval_us,
                        legacy_admission,
                    )
                    .await;
                    future_completion_observer.record_task_result(completed);
                },
                priority,
                keyspace_id,
                task_id,
                Some(completion_observer),
            )
            .context("failed to submit task to YATP")?;
        self.runtimes[runtime_id].outstanding += 1;
        self.metrics.record_submitted(runtime_id);
        Ok(())
    }

    fn suppress_unprocessed_open_loop_arrivals(&mut self) {
        for runtime_id in 0..self.runtimes.len() {
            self.suppress_remaining_open_loop_arrivals(runtime_id);
        }
    }

    fn suppress_remaining_open_loop_arrivals(&mut self, runtime_id: usize) {
        let runtime = &mut self.runtimes[runtime_id];
        if runtime.config.arrival_mode != ArrivalMode::OpenLoop {
            return;
        }
        let unprocessed = runtime
            .total_arrivals
            .saturating_sub(runtime.next_offer_sequence);
        if unprocessed == 0 {
            return;
        }
        self.metrics.record_offered(runtime.runtime_id, unprocessed);
        self.metrics
            .record_suppressed(runtime.runtime_id, unprocessed);
        runtime.next_offer_sequence = runtime.total_arrivals;
    }

    fn wait_for_outstanding(
        &mut self,
        started_at: Instant,
        generation_end: Duration,
    ) -> Result<()> {
        let mut remaining = self.outstanding_task_count();
        while remaining > 0 {
            let now = started_at.elapsed();
            self.metrics.capture_if_due(now)?;
            if let Some(completion) = self.deferred_completion.take() {
                self.process_completion(completion, started_at.elapsed(), generation_end)?;
                remaining -= 1;
                continue;
            }
            let wait = self
                .metrics
                .next_capture_deadline()
                .saturating_sub(started_at.elapsed());
            match self.completion_rx.recv_timeout(wait) {
                Ok(completion) => {
                    let now = started_at.elapsed();
                    if now >= self.metrics.next_capture_deadline() {
                        self.defer_completion(completion);
                    } else {
                        self.process_completion(completion, now, generation_end)?;
                        remaining -= 1;
                    }
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    anyhow::bail!("workload completion channel disconnected while draining")
                }
            }
        }
        Ok(())
    }

    fn defer_completion(&mut self, completion: Completion) {
        debug_assert!(self.deferred_completion.is_none());
        self.deferred_completion = Some(completion);
    }

    fn outstanding_task_count(&self) -> usize {
        self.runtimes
            .iter()
            .map(|runtime| runtime.outstanding)
            .sum()
    }
}

fn build_workload_plan(config: &SimulatorConfig) -> Result<WorkloadPlan> {
    let mut keyspaces = Vec::new();
    let mut tasks = Vec::new();
    let mut runtimes = Vec::new();
    let mut next_keyspace_id = 1u64;
    for group in &config.keyspace_groups {
        for group_instance in 1..=group.count {
            let keyspace_id = u32::try_from(next_keyspace_id).context("keyspace ID overflow")?;
            let keyspace_name = if group.count == 1 {
                group.name.clone()
            } else {
                format!("{}-{group_instance}", group.name)
            };
            keyspaces.push(KeyspaceDescriptor {
                keyspace_id,
                keyspace_name: keyspace_name.clone(),
                group_name: group.name.clone(),
                group_instance,
            });
            for task in &group.tasks {
                let runtime_id = runtimes.len();
                let end_time = config.task_end_time(task)?;
                let total_arrivals = match task.arrival_mode {
                    ArrivalMode::OpenLoop => {
                        let active_seconds =
                            end_time.saturating_sub(task.start_time.0).as_secs_f64();
                        let qps = task
                            .qps
                            .context("validated open-loop task should have an arrival rate")?;
                        (active_seconds * qps).ceil().max(1.0) as u64
                    }
                    ArrivalMode::ClosedLoop => 0,
                };
                tasks.push(TaskDescriptor {
                    runtime_id,
                    keyspace_id,
                    keyspace_name: keyspace_name.clone(),
                    group_name: group.name.clone(),
                    group_instance,
                    task_name: task.name.clone(),
                });
                runtimes.push(TaskRuntime {
                    runtime_id,
                    keyspace_id,
                    config: Arc::new(task.clone()),
                    start_time: task.start_time.0,
                    end_time,
                    total_arrivals,
                    outstanding: 0,
                    next_offer_sequence: 0,
                });
            }
            next_keyspace_id += 1;
        }
    }
    Ok(WorkloadPlan {
        keyspaces,
        tasks,
        runtimes,
    })
}

#[derive(Clone, Copy, Debug)]
struct TaskIdentity {
    seed: u64,
    runtime_id: u64,
    offer_sequence: u64,
}

#[derive(Clone, Copy)]
#[repr(u64)]
enum SampleKind {
    TaskCpu = 0x7a52_b14d_9f6c_03e1,
    SliceCpu = 0x3df1_05a9_c627_84be,
    BlockingWall = 0xc4e8_6913_2dab_705f,
}

#[derive(Clone)]
struct LegacyAdmission {
    read_limiter: ReadLimiter,
    keyspace_id: u32,
    allocation_us: u64,
    request_timeout: Duration,
    metrics: Arc<CpuAdmissionMetrics>,
}

async fn run_task(
    config: Arc<TaskConfig>,
    identity: TaskIdentity,
    cancelled: Arc<AtomicBool>,
    admit_interval_us: Option<u64>,
    legacy_admission: Option<LegacyAdmission>,
) -> bool {
    let mut remaining_cpu_us = sample_duration_us(
        config.task_cpu_us,
        config.task_cpu_jitter_us,
        1,
        identity,
        0,
        SampleKind::TaskCpu,
    );
    let legacy_handle = match legacy_admission.as_ref() {
        Some(admission) => match allocate_legacy_initial(admission, remaining_cpu_us).await {
            Ok(handle) => handle,
            Err(()) => return false,
        },
        None => None,
    };
    let mut actual_cpu_us = 0u64;
    let mut slice_index = 0u64;
    while remaining_cpu_us > 0 && !cancelled.load(Ordering::Acquire) {
        let slice_cpu_us = sample_duration_us(
            config.slice_cpu_us,
            config.slice_cpu_jitter_us,
            1,
            identity,
            slice_index,
            SampleKind::SliceCpu,
        )
        .min(remaining_cpu_us);
        if let Some(ref handle) = legacy_handle {
            let required = actual_cpu_us.saturating_add(slice_cpu_us);
            if required > handle.allocated() {
                admission_runtime_allocation_started(legacy_admission.as_ref().unwrap());
                let started_at = Instant::now();
                let result = handle
                    .allocate_more_with_wait(required - handle.allocated())
                    .await;
                admission_runtime_allocation_finished(
                    legacy_admission.as_ref().unwrap(),
                    started_at.elapsed(),
                );
                if result.is_err() {
                    handle.record_actual_usage(actual_cpu_us);
                    return false;
                }
            }
        }
        consume_cpu_with_admission(slice_cpu_us, admit_interval_us).await;
        actual_cpu_us = actual_cpu_us.saturating_add(slice_cpu_us);
        if let Some(ref handle) = legacy_handle {
            handle.record_actual_usage(actual_cpu_us);
        }

        let blocking_wall_us = sample_duration_us(
            config.blocking_wall_us,
            config.blocking_wall_jitter_us,
            0,
            identity,
            slice_index,
            SampleKind::BlockingWall,
        );
        if blocking_wall_us > 0 {
            thread::sleep(Duration::from_micros(blocking_wall_us));
        }

        remaining_cpu_us -= slice_cpu_us;
        slice_index = slice_index.wrapping_add(1);
        if remaining_cpu_us > 0 && !cancelled.load(Ordering::Acquire) {
            yatp::task::future::yield_to_scheduler().await;
        }
    }
    remaining_cpu_us == 0
}

async fn allocate_legacy_initial(
    admission: &LegacyAdmission,
    total_cpu_us: u64,
) -> Result<Option<CpuTokenHandle>, ()> {
    let request_deadline = Instant::now()
        .checked_add(admission.request_timeout)
        .ok_or(())?;
    let initial_us = total_cpu_us.min(admission.allocation_us).max(1);
    loop {
        match admission.read_limiter.try_allocate_cpu(
            admission.keyspace_id,
            initial_us,
            request_deadline,
        ) {
            Ok(handle) => return Ok(Some(handle)),
            Err(error) => {
                if admission.read_limiter.is_dry_run() {
                    return Ok(None);
                }
                let now = Instant::now();
                if now >= request_deadline {
                    admission
                        .metrics
                        .request_timeout_count
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(());
                }
                let retry_at = admission
                    .read_limiter
                    .cpu_throttle_allocation_retry_at(admission.keyspace_id, &error)
                    .ok_or(())?
                    .min(request_deadline);
                let wait = retry_at.saturating_duration_since(now);
                admission
                    .metrics
                    .initial_retry_count
                    .fetch_add(1, Ordering::Relaxed);
                CpuAdmissionMetrics::add_wait(&admission.metrics.initial_wait_nanos, wait);
                tikv_util::retry::sleep_async(wait).await;
            }
        }
    }
}

fn admission_runtime_allocation_started(admission: &LegacyAdmission) {
    admission
        .metrics
        .runtime_allocation_count
        .fetch_add(1, Ordering::Relaxed);
}

fn admission_runtime_allocation_finished(admission: &LegacyAdmission, elapsed: Duration) {
    CpuAdmissionMetrics::add_wait(&admission.metrics.runtime_wait_nanos, elapsed);
}

async fn consume_cpu_with_admission(total_cpu_us: u64, admit_interval_us: Option<u64>) {
    let Some(admit_interval_us) = admit_interval_us else {
        consume_cpu(Duration::from_micros(total_cpu_us));
        return;
    };

    let mut remaining_cpu_us = total_cpu_us;
    while remaining_cpu_us > 0 {
        let cpu_us = remaining_cpu_us.min(admit_interval_us);
        consume_cpu(Duration::from_micros(cpu_us));
        remaining_cpu_us -= cpu_us;
        match fair_cpu_checkpoint() {
            FairCpuBudgetAction::Continue => {}
            FairCpuBudgetAction::YieldToScheduler => {
                yatp::task::future::yield_to_scheduler().await;
            }
        }
    }
}

fn consume_cpu(duration: Duration) {
    let started_at = ThreadTime::now();
    while started_at.elapsed() < duration {
        for _ in 0..CPU_TIME_CHECK_BATCH_SIZE {
            std::hint::black_box(());
        }
    }
}

fn sample_duration_us(
    base: u64,
    jitter: u64,
    minimum: u64,
    identity: TaskIdentity,
    slice_index: u64,
    kind: SampleKind,
) -> u64 {
    if jitter == 0 {
        return base.max(minimum);
    }
    let lower = base.saturating_sub(jitter).max(minimum);
    let upper = base
        .checked_add(jitter)
        .expect("jitter upper bound should be validated");
    let mut rng = StdRng::seed_from_u64(sample_seed(identity, slice_index, kind));
    rng.gen_range(lower..=upper)
}

fn sample_seed(identity: TaskIdentity, slice_index: u64, kind: SampleKind) -> u64 {
    let mut state = identity.seed;
    state = splitmix64(state ^ identity.runtime_id);
    state = splitmix64(state ^ identity.offer_sequence);
    state = splitmix64(state ^ slice_index);
    splitmix64(state ^ kind as u64)
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn command_priority(priority: Priority) -> CommandPri {
    match priority {
        Priority::High => CommandPri::High,
        Priority::Normal => CommandPri::Normal,
        Priority::Low => CommandPri::Low,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SimulatorConfig;

    #[test]
    fn test_completion_is_delivered_by_poll_observer_finish() {
        let (completion_tx, completion_rx) = mpsc::channel();
        let task_poll_cpu_time = Counter::new(
            "yatp_sim_test_task_poll_cpu_seconds_total",
            "Test task poll CPU time",
        )
        .unwrap();
        let observer = TaskCompletionObserver::new(
            7,
            Instant::now(),
            completion_tx,
            task_poll_cpu_time.clone(),
            None,
        );

        observer.observe_poll_cpu_time(Duration::from_millis(2));
        observer.record_task_result(true);
        assert!(matches!(completion_rx.try_recv(), Err(TryRecvError::Empty)));

        observer.finish();
        let completion = completion_rx.recv().unwrap();
        assert_eq!(completion.runtime_id, 7);
        assert!(completion.completed);
        assert!((task_poll_cpu_time.get() - 0.002).abs() < 1e-12);
    }

    #[test]
    fn test_completion_observer_exposes_fair_global_cpu_metadata() {
        let (completion_tx, _completion_rx) = mpsc::channel();
        let task_poll_cpu_time = Counter::new(
            "yatp_sim_test_fair_task_poll_cpu_seconds_total",
            "Test fair task poll CPU time",
        )
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        let observer = TaskCompletionObserver::new(
            7,
            Instant::now(),
            completion_tx,
            task_poll_cpu_time,
            Some(deadline),
        );

        assert!(observer.uses_fair_global_cpu_gate());
        assert_eq!(observer.request_deadline(), Some(deadline));
        assert_eq!(
            observer.fair_global_cpu_task_type(),
            Some(FAIR_GLOBAL_CPU_TASK_TYPE)
        );
    }

    #[test]
    fn test_jitter_is_deterministic_and_bounded() {
        let identity = TaskIdentity {
            seed: 7,
            runtime_id: 2,
            offer_sequence: 5,
        };
        let first = sample_duration_us(1_000, 200, 1, identity, 3, SampleKind::SliceCpu);
        let second = sample_duration_us(1_000, 200, 1, identity, 3, SampleKind::SliceCpu);
        assert_eq!(first, second);
        assert!((800..=1_200).contains(&first));
        assert_eq!(
            sample_duration_us(1_000, 0, 1, identity, 3, SampleKind::SliceCpu),
            1_000
        );
    }

    #[test]
    fn test_blocking_jitter_can_reach_zero() {
        let identity = TaskIdentity {
            seed: 11,
            runtime_id: 0,
            offer_sequence: 0,
        };
        let sampled = sample_duration_us(10, 20, 0, identity, 0, SampleKind::BlockingWall);
        assert!(sampled <= 30);
    }

    #[test]
    fn test_open_loop_deadlines_are_half_open() {
        let task = Arc::new(TaskConfig {
            name: "read".to_owned(),
            arrival_mode: ArrivalMode::OpenLoop,
            qps: Some(2.0),
            concurrency: 1,
            task_cpu_us: 1,
            task_cpu_jitter_us: 0,
            slice_cpu_us: 1,
            slice_cpu_jitter_us: 0,
            blocking_wall_us: 0,
            blocking_wall_jitter_us: 0,
            priority: Priority::Normal,
            start_time: tikv_util::config::ReadableDuration::ZERO,
            duration: tikv_util::config::ReadableDuration::secs(1),
        });
        let runtime = TaskRuntime {
            runtime_id: 0,
            keyspace_id: 1,
            config: task,
            start_time: Duration::ZERO,
            end_time: Duration::from_secs(1),
            total_arrivals: 2,
            outstanding: 0,
            next_offer_sequence: 0,
        };
        assert_eq!(runtime.arrival_deadline(0), Duration::ZERO);
        assert_eq!(runtime.arrival_deadline(1), Duration::from_millis(500));
        assert_eq!(runtime.total_arrivals, 2);
        assert!(runtime.arrival_deadline(runtime.total_arrivals - 1) < runtime.end_time);
    }

    #[test]
    fn test_runtime_expansion_uses_one_id_per_keyspace() {
        let config: SimulatorConfig = toml::from_str(
            r#"
duration = "1s"

[[keyspace-groups]]
name = "group"
count = 2

[[keyspace-groups.tasks]]
name = "read"
arrival-mode = "closed-loop"
concurrency = 1
task-cpu-us = 10
slice-cpu-us = 5

[[keyspace-groups.tasks]]
name = "scan"
arrival-mode = "closed-loop"
concurrency = 1
task-cpu-us = 10
slice-cpu-us = 5
"#,
        )
        .unwrap();
        let plan = build_workload_plan(&config).unwrap();
        assert_eq!(plan.keyspaces.len(), 2);
        assert_eq!(plan.tasks.len(), 4);
        assert_eq!(plan.runtimes.len(), 4);
        assert_eq!(plan.runtimes[0].keyspace_id, 1);
        assert_eq!(plan.runtimes[1].keyspace_id, 1);
        assert_eq!(plan.runtimes[2].keyspace_id, 2);
        assert_eq!(plan.runtimes[3].keyspace_id, 2);
        assert_eq!(plan.keyspaces[0].keyspace_name, "group-1");
        assert_eq!(plan.keyspaces[0].group_instance, 1);
        assert_eq!(plan.keyspaces[1].keyspace_name, "group-2");
        for (runtime_id, task) in plan.tasks.iter().enumerate() {
            assert_eq!(task.runtime_id, runtime_id);
            assert_eq!(task.keyspace_id, plan.runtimes[runtime_id].keyspace_id);
        }
    }

    #[test]
    fn test_workload_plan_keeps_idle_keyspaces() {
        let config: SimulatorConfig = toml::from_str(
            r#"
duration = "1s"

[[keyspace-groups]]
name = "active"

[[keyspace-groups.tasks]]
name = "read"
arrival-mode = "closed-loop"
concurrency = 1
task-cpu-us = 10
slice-cpu-us = 5

[[keyspace-groups]]
name = "idle"
count = 2
"#,
        )
        .unwrap();
        let plan = build_workload_plan(&config).unwrap();
        assert_eq!(plan.keyspaces.len(), 3);
        assert_eq!(plan.tasks.len(), 1);
        assert_eq!(plan.runtimes.len(), 1);
        assert_eq!(plan.keyspaces[0].keyspace_name, "active");
        assert_eq!(plan.keyspaces[1].keyspace_name, "idle-1");
        assert_eq!(plan.keyspaces[2].keyspace_name, "idle-2");
    }
}
