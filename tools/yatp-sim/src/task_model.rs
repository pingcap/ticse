// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

use cpu_time::ThreadTime;
use futures_timer::Delay;
use rand::{Rng, SeedableRng, rngs::StdRng};
use tikv_util::yatp_pool::{FairCpuBudgetAction, fair_cpu_checkpoint};

use crate::config::{CooperativeTaskConfig, ExplicitSliceConfig, TaskConfig, TaskModelConfig};

const CPU_TIME_CHECK_BATCH_SIZE: usize = 64;

/// Stable identity used to derive task-program samples independently of worker
/// and poll order.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TaskIdentity {
    pub seed: u64,
    pub runtime_id: u64,
    pub offer_sequence: u64,
}

/// Scalar execution targets produced by one simulated task program.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct TaskExecutionReport {
    pub sampled_payload_cpu_us: u64,
    pub injected_sync_wait_target_us: u64,
    pub injected_sync_wait_count: u64,
    pub injected_async_wait_target_us: u64,
    pub injected_async_wait_count: u64,
}

/// Result published immediately before the simulated future completes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct TaskRunResult {
    pub completed: bool,
    pub execution: TaskExecutionReport,
}

pub(crate) async fn run_task(
    config: Arc<TaskConfig>,
    identity: TaskIdentity,
    cancelled: Arc<AtomicBool>,
    admit_interval_us: Option<u64>,
) -> TaskRunResult {
    match config.model() {
        TaskModelConfig::ExplicitSlice(model) => {
            run_explicit_slice(
                model,
                identity,
                &cancelled,
                admit_interval_us.map(Duration::from_micros),
            )
            .await
        }
        TaskModelConfig::Cooperative(model) => run_cooperative(model, identity, &cancelled).await,
    }
}

async fn run_explicit_slice(
    config: &ExplicitSliceConfig,
    identity: TaskIdentity,
    cancelled: &AtomicBool,
    admit_interval: Option<Duration>,
) -> TaskRunResult {
    let mut report = TaskExecutionReport::default();
    let mut sampled_task_cpu_target = None;
    let mut consumed_task_cpu = Duration::ZERO;
    let mut current_slice = None;
    let mut logical_slice_index = 0u64;

    loop {
        let (action, poll_cpu, task_cpu_target) = {
            // Include explicit-slice setup and checkpoint control CPU in the
            // legacy target, preserving the original simulator semantics.
            let poll_started_at = ThreadTime::now();
            let task_cpu_target = *sampled_task_cpu_target.get_or_insert_with(|| {
                let target = sample_duration_us(
                    config.task_cpu_us,
                    config.task_cpu_jitter_us,
                    1,
                    identity,
                    0,
                    SampleKind::PayloadCpu,
                );
                report.sampled_payload_cpu_us = target;
                Duration::from_micros(target)
            });
            let remaining_task_cpu = task_cpu_target.saturating_sub(consumed_task_cpu);
            debug_assert!(remaining_task_cpu > Duration::ZERO);
            let slice = current_slice.get_or_insert_with(|| {
                LogicalSlice::new(
                    Duration::from_micros(sample_duration_us(
                        config.slice_cpu_us,
                        config.slice_cpu_jitter_us,
                        1,
                        identity,
                        logical_slice_index,
                        SampleKind::CpuQuantum,
                    )),
                    Duration::from_micros(sample_duration_us(
                        config.blocking_wall_us,
                        config.blocking_wall_jitter_us,
                        0,
                        identity,
                        logical_slice_index,
                        SampleKind::SyncWait,
                    )),
                )
            });
            slice.cpu_target = slice.cpu_target.min(remaining_task_cpu);

            let blocking_wall = slice.blocking_wall;
            let action = run_slice(&poll_started_at, slice, cancelled, admit_interval, || {
                let mut now = tikv_util::time::LazyInstant::default();
                fair_cpu_checkpoint(&mut now)
            });
            if blocking_wall.is_some() && slice.blocking_wall.is_none() {
                report.injected_sync_wait_count = report.injected_sync_wait_count.saturating_add(1);
                report.injected_sync_wait_target_us = report
                    .injected_sync_wait_target_us
                    .saturating_add(blocking_wall.unwrap_or_default().as_micros() as u64);
            }
            (action, poll_started_at.elapsed(), task_cpu_target)
        };
        if action == SliceRunAction::Cancelled {
            return TaskRunResult {
                completed: false,
                execution: report,
            };
        }
        consumed_task_cpu = consumed_task_cpu.saturating_add(poll_cpu);
        if consumed_task_cpu >= task_cpu_target {
            return TaskRunResult {
                completed: true,
                execution: report,
            };
        }
        if cancelled.load(Ordering::Acquire) {
            return TaskRunResult {
                completed: false,
                execution: report,
            };
        }

        match action {
            SliceRunAction::YieldToScheduler => {
                yatp::task::future::yield_to_scheduler().await;
            }
            SliceRunAction::Reschedule => {
                current_slice = None;
                logical_slice_index = logical_slice_index.wrapping_add(1);
                yatp::task::future::reschedule().await;
            }
            SliceRunAction::Cancelled => unreachable!(),
        }
    }
}

async fn run_cooperative(
    config: &CooperativeTaskConfig,
    identity: TaskIdentity,
    cancelled: &AtomicBool,
) -> TaskRunResult {
    let payload_target_us = sample_duration_us(
        config.payload_cpu_us,
        config.payload_cpu_jitter_us,
        1,
        identity,
        0,
        SampleKind::PayloadCpu,
    );
    let mut report = TaskExecutionReport {
        sampled_payload_cpu_us: payload_target_us,
        ..TaskExecutionReport::default()
    };

    if cancelled.load(Ordering::Acquire) {
        return cancelled_result(report);
    }
    if config.prefix_async_wait_us > 0 {
        let wait_us = sample_duration_us(
            config.prefix_async_wait_us,
            config.prefix_async_wait_jitter_us,
            0,
            identity,
            0,
            SampleKind::PrefixAsyncWait,
        );
        report.injected_async_wait_count = 1;
        report.injected_async_wait_target_us = wait_us;
        Delay::new(Duration::from_micros(wait_us)).await;
        if cancelled.load(Ordering::Acquire) {
            return cancelled_result(report);
        }
    }

    let mut consumed_payload_us = 0u64;
    let mut quantum_index = 0u64;
    while consumed_payload_us < payload_target_us {
        if cancelled.load(Ordering::Acquire) {
            return cancelled_result(report);
        }
        quantum_index = quantum_index.wrapping_add(1);
        let quantum_us = sample_duration_us(
            config.cpu_quantum_us,
            config.cpu_quantum_jitter_us,
            1,
            identity,
            quantum_index,
            SampleKind::CpuQuantum,
        )
        .min(payload_target_us - consumed_payload_us);
        burn_thread_cpu(Duration::from_micros(quantum_us));
        consumed_payload_us = consumed_payload_us.saturating_add(quantum_us);

        if cancelled.load(Ordering::Acquire) {
            return cancelled_result(report);
        }
        if periodic_due(quantum_index, config.sync_wait_every_quanta) {
            let wait_us = sample_duration_us(
                config.sync_wait_us,
                config.sync_wait_jitter_us,
                0,
                identity,
                quantum_index,
                SampleKind::SyncWait,
            );
            report.injected_sync_wait_count = report.injected_sync_wait_count.saturating_add(1);
            report.injected_sync_wait_target_us =
                report.injected_sync_wait_target_us.saturating_add(wait_us);
            thread::sleep(Duration::from_micros(wait_us));
        }

        if cancelled.load(Ordering::Acquire) {
            return cancelled_result(report);
        }
        tikv_util::cooperative_checkpoint().await;
        if cancelled.load(Ordering::Acquire) {
            return cancelled_result(report);
        }

        if consumed_payload_us < payload_target_us
            && periodic_due(quantum_index, config.async_wait_every_quanta)
        {
            let wait_us = sample_duration_us(
                config.async_wait_us,
                config.async_wait_jitter_us,
                0,
                identity,
                quantum_index,
                SampleKind::AsyncWait,
            );
            report.injected_async_wait_count = report.injected_async_wait_count.saturating_add(1);
            report.injected_async_wait_target_us =
                report.injected_async_wait_target_us.saturating_add(wait_us);
            Delay::new(Duration::from_micros(wait_us)).await;
            if cancelled.load(Ordering::Acquire) {
                return cancelled_result(report);
            }
        }
    }

    TaskRunResult {
        completed: true,
        execution: report,
    }
}

fn cancelled_result(execution: TaskExecutionReport) -> TaskRunResult {
    TaskRunResult {
        completed: false,
        execution,
    }
}

fn periodic_due(quantum_index: u64, every_quanta: u64) -> bool {
    every_quanta > 0 && quantum_index.is_multiple_of(every_quanta)
}

#[derive(Debug)]
struct LogicalSlice {
    cpu_target: Duration,
    blocking_wall: Option<Duration>,
}

impl LogicalSlice {
    fn new(cpu_target: Duration, blocking_wall: Duration) -> Self {
        debug_assert!(cpu_target > Duration::ZERO);
        Self {
            cpu_target,
            blocking_wall: (blocking_wall > Duration::ZERO).then_some(blocking_wall),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SliceRunAction {
    YieldToScheduler,
    Reschedule,
    Cancelled,
}

fn run_slice(
    poll_started_at: &ThreadTime,
    slice: &mut LogicalSlice,
    cancelled: &AtomicBool,
    admit_interval: Option<Duration>,
    mut checkpoint: impl FnMut() -> FairCpuBudgetAction,
) -> SliceRunAction {
    debug_assert!(slice.cpu_target > Duration::ZERO);
    if cancelled.load(Ordering::Acquire) {
        return SliceRunAction::Cancelled;
    }
    if let Some(blocking_wall) = slice.blocking_wall.take() {
        thread::sleep(blocking_wall);
    }
    if cancelled.load(Ordering::Acquire) {
        return SliceRunAction::Cancelled;
    }

    let Some(interval) = admit_interval else {
        consume_cpu_until(poll_started_at, slice.cpu_target);
        return SliceRunAction::Reschedule;
    };
    let mut schedule = CpuCheckpointSchedule::new(slice.cpu_target, interval);
    loop {
        consume_cpu_until(poll_started_at, schedule.deadline());
        if checkpoint() == FairCpuBudgetAction::YieldToScheduler {
            return SliceRunAction::YieldToScheduler;
        }
        if cancelled.load(Ordering::Acquire) {
            return SliceRunAction::Cancelled;
        }
        if poll_started_at.elapsed() >= slice.cpu_target {
            return SliceRunAction::Reschedule;
        }
        schedule.advance(poll_started_at.elapsed());
    }
}

#[derive(Debug)]
struct CpuCheckpointSchedule {
    cpu_limit: Duration,
    interval: Duration,
    next_deadline: Duration,
}

impl CpuCheckpointSchedule {
    fn new(cpu_limit: Duration, interval: Duration) -> Self {
        Self {
            cpu_limit,
            interval,
            next_deadline: interval.min(cpu_limit),
        }
    }

    fn deadline(&self) -> Duration {
        self.next_deadline
    }

    fn advance(&mut self, elapsed: Duration) {
        let nominal_deadline = self.next_deadline.saturating_add(self.interval);
        self.next_deadline = if nominal_deadline <= elapsed {
            elapsed.saturating_add(self.interval)
        } else {
            nominal_deadline
        }
        .min(self.cpu_limit);
    }
}

fn burn_thread_cpu(target: Duration) {
    let started_at = ThreadTime::now();
    consume_cpu_until(&started_at, target);
}

fn consume_cpu_until(started_at: &ThreadTime, target_elapsed: Duration) {
    while started_at.elapsed() < target_elapsed {
        for _ in 0..CPU_TIME_CHECK_BATCH_SIZE {
            std::hint::black_box(());
        }
    }
}

#[derive(Clone, Copy)]
#[repr(u64)]
enum SampleKind {
    PayloadCpu = 0x7a52_b14d_9f6c_03e1,
    CpuQuantum = 0x3df1_05a9_c627_84be,
    SyncWait = 0xc4e8_6913_2dab_705f,
    PrefixAsyncWait = 0x5364_1e9a_3e48_caf7,
    AsyncWait = 0xaeb9_f4d1_702c_8653,
}

fn sample_duration_us(
    base: u64,
    jitter: u64,
    minimum: u64,
    identity: TaskIdentity,
    operation_index: u64,
    kind: SampleKind,
) -> u64 {
    if jitter == 0 {
        return base.max(minimum);
    }
    let lower = base.saturating_sub(jitter).max(minimum);
    let upper = base
        .checked_add(jitter)
        .expect("jitter upper bound should be validated");
    let mut rng = StdRng::seed_from_u64(sample_seed(identity, operation_index, kind));
    rng.gen_range(lower..=upper)
}

fn sample_seed(identity: TaskIdentity, operation_index: u64, kind: SampleKind) -> u64 {
    let mut state = identity.seed;
    state = splitmix64(state ^ identity.runtime_id);
    state = splitmix64(state ^ identity.offer_sequence);
    state = splitmix64(state ^ operation_index);
    splitmix64(state ^ kind as u64)
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        task::{Context, Poll, Waker},
    };

    use super::*;
    use crate::config::SimulatorConfig;

    fn identity() -> TaskIdentity {
        TaskIdentity {
            seed: 7,
            runtime_id: 2,
            offer_sequence: 5,
        }
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        loop {
            match future.as_mut().poll(&mut context) {
                Poll::Ready(output) => return output,
                Poll::Pending => thread::sleep(Duration::from_micros(50)),
            }
        }
    }

    fn cooperative_config() -> CooperativeTaskConfig {
        CooperativeTaskConfig {
            payload_cpu_us: 250,
            payload_cpu_jitter_us: 0,
            cpu_quantum_us: 100,
            cpu_quantum_jitter_us: 0,
            prefix_async_wait_us: 10,
            prefix_async_wait_jitter_us: 0,
            sync_wait_us: 10,
            sync_wait_jitter_us: 0,
            sync_wait_every_quanta: 2,
            async_wait_us: 10,
            async_wait_jitter_us: 0,
            async_wait_every_quanta: 1,
        }
    }

    #[test]
    fn test_samples_are_deterministic_and_bounded() {
        let first = sample_duration_us(1_000, 200, 1, identity(), 3, SampleKind::CpuQuantum);
        let second = sample_duration_us(1_000, 200, 1, identity(), 3, SampleKind::CpuQuantum);
        assert_eq!(first, second);
        assert!((800..=1_200).contains(&first));
        assert_eq!(
            sample_duration_us(1_000, 0, 1, identity(), 3, SampleKind::CpuQuantum),
            1_000
        );
    }

    #[test]
    fn test_wait_jitter_can_reach_zero() {
        let sampled = sample_duration_us(10, 20, 0, identity(), 0, SampleKind::SyncWait);
        assert!(sampled <= 30);
    }

    #[test]
    fn test_periodic_wait_cadence() {
        assert!(!periodic_due(1, 0));
        assert!(!periodic_due(1, 2));
        assert!(periodic_due(2, 2));
        assert!(periodic_due(4, 2));
    }

    #[test]
    fn test_cpu_checkpoint_schedule_includes_final_remainder() {
        let mut schedule =
            CpuCheckpointSchedule::new(Duration::from_micros(120), Duration::from_micros(50));
        assert_eq!(schedule.deadline(), Duration::from_micros(50));
        schedule.advance(Duration::from_micros(50));
        assert_eq!(schedule.deadline(), Duration::from_micros(100));
        schedule.advance(Duration::from_micros(100));
        assert_eq!(schedule.deadline(), Duration::from_micros(120));
    }

    #[test]
    fn test_cpu_checkpoint_schedule_catches_up_after_overshoot() {
        let mut schedule =
            CpuCheckpointSchedule::new(Duration::from_micros(200), Duration::from_micros(50));
        schedule.advance(Duration::from_micros(80));
        assert_eq!(schedule.deadline(), Duration::from_micros(100));
        schedule.advance(Duration::from_micros(130));
        assert_eq!(schedule.deadline(), Duration::from_micros(150));
        schedule.advance(Duration::from_micros(180));
        assert_eq!(schedule.deadline(), Duration::from_micros(200));
    }

    #[test]
    fn test_run_slice_returns_reschedule_after_actual_cpu_target() {
        let cancelled = AtomicBool::new(false);
        let mut slice = LogicalSlice::new(Duration::from_millis(2), Duration::ZERO);
        let poll_started_at = ThreadTime::now();
        let action = run_slice(&poll_started_at, &mut slice, &cancelled, None, || {
            unreachable!("admission is disabled")
        });
        assert_eq!(action, SliceRunAction::Reschedule);
        assert!(poll_started_at.elapsed() >= Duration::from_millis(2));
    }

    #[test]
    fn test_run_slice_admission_yield_consumes_wall_once() {
        let cancelled = AtomicBool::new(false);
        let mut slice = LogicalSlice::new(Duration::from_millis(100), Duration::from_millis(1));
        let poll_started_at = ThreadTime::now();
        let action = run_slice(
            &poll_started_at,
            &mut slice,
            &cancelled,
            Some(Duration::from_millis(1)),
            || FairCpuBudgetAction::YieldToScheduler,
        );
        assert_eq!(action, SliceRunAction::YieldToScheduler);
        assert!(poll_started_at.elapsed() >= Duration::from_millis(1));
        assert_eq!(slice.cpu_target, Duration::from_millis(100));
        assert_eq!(slice.blocking_wall, None);

        cancelled.store(true, Ordering::Release);
        let resumed_at = ThreadTime::now();
        let resumed = run_slice(
            &resumed_at,
            &mut slice,
            &cancelled,
            Some(Duration::from_millis(1)),
            || unreachable!("cancelled slices do not checkpoint"),
        );
        assert_eq!(resumed, SliceRunAction::Cancelled);
    }

    #[test]
    fn test_run_task_reports_cancelled_before_poll_cpu_can_complete_target() {
        let mut config = SimulatorConfig::parse(
            r#"
duration = "1s"
stats-print-interval = "1s"
cooldown-duration = "0s"
report-path = "unused.html"
summary-path = "unused.json"

[read-pool]
workers = 1

[[keyspace-groups]]
name = "test"

[[keyspace-groups.tasks]]
name = "cancelled"
arrival-mode = "closed-loop"
concurrency = 1
task-cpu-us = 1
slice-cpu-us = 1
"#,
        )
        .unwrap();
        let task = Arc::new(config.keyspace_groups[0].tasks.remove(0));
        let cancelled = Arc::new(AtomicBool::new(true));
        let mut future = std::pin::pin!(run_task(task, identity(), cancelled, None));
        let mut context = Context::from_waker(Waker::noop());

        assert_eq!(
            future.as_mut().poll(&mut context),
            Poll::Ready(TaskRunResult {
                completed: false,
                execution: TaskExecutionReport {
                    sampled_payload_cpu_us: 1,
                    ..TaskExecutionReport::default()
                },
            })
        );
    }

    #[test]
    fn test_cooperative_wait_program_has_prefix_periodic_and_no_final_async_wait() {
        let cancelled = AtomicBool::new(false);
        let result = block_on(run_cooperative(
            &cooperative_config(),
            identity(),
            &cancelled,
        ));

        assert!(result.completed);
        assert_eq!(result.execution.sampled_payload_cpu_us, 250);
        assert_eq!(result.execution.injected_sync_wait_count, 1);
        assert_eq!(result.execution.injected_sync_wait_target_us, 10);
        // Prefix wait plus periodic waits after quanta 1 and 2. Quantum 3 is
        // final, so it reaches the checkpoint but does not wait afterward.
        assert_eq!(result.execution.injected_async_wait_count, 3);
        assert_eq!(result.execution.injected_async_wait_target_us, 30);
    }

    #[test]
    fn test_cooperative_cancellation_stops_before_waits_or_cpu() {
        let cancelled = AtomicBool::new(true);
        let result = block_on(run_cooperative(
            &cooperative_config(),
            identity(),
            &cancelled,
        ));

        assert!(!result.completed);
        assert_eq!(result.execution.sampled_payload_cpu_us, 250);
        assert_eq!(result.execution.injected_sync_wait_count, 0);
        assert_eq!(result.execution.injected_async_wait_count, 0);
    }
}
