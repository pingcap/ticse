// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

mod future_pool;
mod metrics;
mod tokio_pool;

use std::{
    array,
    mem::size_of,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

use crossbeam::queue::SegQueue;
use fail::fail_point;
pub use future_pool::{Full, FuturePool};
use prometheus::{Histogram, local::LocalHistogram};
use rand::prelude::*;
pub use tokio_pool::{ScalableTokioHandle, ScalableTokioRuntime};
use yatp::{
    ThreadPool,
    pool::{CloneRunnerBuilder, Local, Runner},
    queue::{
        self, CustomBuilder, CustomConfig, Extras, PopResult, QueueType, TaskCell as _,
        TaskQueue as YatpTaskQueue, multilevel,
    },
    task::future::{Runner as FutureRunner, TaskCell},
};

use crate::{
    fairness::{FairnessRecorder, GroupInnerQueue, MultiGroupFairQueue},
    thread_group::GroupProperties,
    time::{Duration, Instant},
};

pub(crate) const TICK_INTERVAL: Duration = Duration::from_secs(1);
const TASK_METADATA_KEYSPACE_ID_LEN: usize = size_of::<u32>();
const DEFAULT_TASK_KEYSPACE_ID: u32 = 0;

pub fn set_task_keyspace_id(extras: &mut Extras, keyspace_id: u32) {
    extras.set_metadata(keyspace_id.to_be_bytes().to_vec());
}

fn task_keyspace_id_from_metadata(metadata: &[u8]) -> u32 {
    if metadata.len() != TASK_METADATA_KEYSPACE_ID_LEN {
        return DEFAULT_TASK_KEYSPACE_ID;
    }
    u32::from_be_bytes([metadata[0], metadata[1], metadata[2], metadata[3]])
}

fn task_keyspace_id(task_cell: &mut TaskCell) -> u32 {
    task_keyspace_id_from_metadata(task_cell.mut_extras().metadata())
}

fn tick_interval() -> Duration {
    fail_point!("mock_tick_interval", |_| { Duration::from_millis(1) });
    TICK_INTERVAL
}

#[cfg(test)]
thread_local! {
    static MOCK_NOW_COARSE_SECS: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn set_now_coarse_secs_for_test(now_secs: Option<u64>) {
    MOCK_NOW_COARSE_SECS.set(now_secs);
}

pub trait PoolTicker: Send + Clone + 'static {
    fn on_tick(&mut self);
}

#[derive(Clone)]
pub struct TickerWrapper<T: PoolTicker> {
    ticker: T,
    last_tick_time: Instant,
}

impl<T: PoolTicker> TickerWrapper<T> {
    pub fn new(ticker: T) -> Self {
        Self {
            ticker,
            last_tick_time: Instant::now_coarse(),
        }
    }

    // Returns whether tick has been triggered.
    pub fn try_tick(&mut self) -> bool {
        let now = Instant::now_coarse();
        if now.saturating_duration_since(self.last_tick_time) < tick_interval() {
            return false;
        }
        self.last_tick_time = now;
        self.ticker.on_tick();
        true
    }

    pub fn on_tick(&mut self) {
        self.ticker.on_tick();
    }
}

#[derive(Clone, Copy)]
pub struct DefaultTicker;

impl PoolTicker for DefaultTicker {
    fn on_tick(&mut self) {}
}

#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub workers: usize,
    pub max_tasks_per_worker: usize,
    pub stack_size: usize,
}

impl Config {
    pub fn default_for_test() -> Self {
        Self {
            workers: 2,
            max_tasks_per_worker: usize::MAX,
            stack_size: 2_000_000,
        }
    }
}

#[derive(Clone)]
pub struct YatpPoolRunner<T: PoolTicker> {
    inner: FutureRunner,
    ticker: TickerWrapper<T>,
    props: Option<GroupProperties>,
    after_start: Option<Arc<dyn Fn() + Send + Sync>>,
    before_stop: Option<Arc<dyn Fn() + Send + Sync>>,
    before_pause: Option<Arc<dyn Fn() + Send + Sync>>,

    // Statistics about the schedule wait duration.
    schedule_wait_duration: LocalHistogram,
}

impl<T: PoolTicker> Runner for YatpPoolRunner<T> {
    type TaskCell = TaskCell;

    fn start(&mut self, local: &mut Local<Self::TaskCell>) {
        crate::sys::thread::add_thread_name_to_map();
        if let Some(props) = self.props.take() {
            crate::thread_group::set_properties(Some(props));
        }
        self.inner.start(local);
        if let Some(f) = self.after_start.take() {
            f();
        }
        unsafe {
            tikv_alloc::add_thread_memory_accessor();
        }
    }

    fn handle(&mut self, local: &mut Local<Self::TaskCell>, mut task_cell: Self::TaskCell) -> bool {
        let extras = task_cell.mut_extras();
        if let Some(schedule_time) = extras.schedule_time() {
            self.schedule_wait_duration
                .observe(schedule_time.elapsed().as_secs_f64());
        }
        let finished = self.inner.handle(local, task_cell);
        if self.ticker.try_tick() {
            self.schedule_wait_duration.flush();
        }
        finished
    }

    fn pause(&mut self, local: &mut Local<Self::TaskCell>) -> bool {
        if let Some(f) = self.before_pause.as_ref() {
            f();
        }
        self.inner.pause(local)
    }

    fn resume(&mut self, local: &mut Local<Self::TaskCell>) {
        self.inner.resume(local)
    }

    fn end(&mut self, local: &mut Local<Self::TaskCell>) {
        if let Some(f) = self.before_stop.as_ref() {
            f();
        }
        self.ticker.on_tick();
        self.inner.end(local);
        tikv_alloc::remove_thread_memory_accessor();
        crate::sys::thread::remove_thread_name_from_map()
    }
}

impl<T: PoolTicker> YatpPoolRunner<T> {
    pub fn new(
        inner: FutureRunner,
        ticker: TickerWrapper<T>,
        after_start: Option<Arc<dyn Fn() + Send + Sync>>,
        before_stop: Option<Arc<dyn Fn() + Send + Sync>>,
        before_pause: Option<Arc<dyn Fn() + Send + Sync>>,
        schedule_wait_duration: Histogram,
    ) -> Self {
        YatpPoolRunner {
            inner,
            ticker,
            props: crate::thread_group::current_properties(),
            after_start,
            before_stop,
            before_pause,
            schedule_wait_duration: schedule_wait_duration.local(),
        }
    }
}

pub struct YatpPoolBuilder<T: PoolTicker> {
    name_prefix: Option<String>,
    ticker: TickerWrapper<T>,
    after_start: Option<Arc<dyn Fn() + Send + Sync>>,
    before_stop: Option<Arc<dyn Fn() + Send + Sync>>,
    before_pause: Option<Arc<dyn Fn() + Send + Sync>>,
    min_thread_count: usize,
    core_thread_count: usize,
    max_thread_count: usize,
    stack_size: usize,
    max_tasks: usize,
}

impl<T: PoolTicker> YatpPoolBuilder<T> {
    pub fn new(ticker: T) -> Self {
        Self {
            ticker: TickerWrapper::new(ticker),
            name_prefix: None,
            after_start: None,
            before_stop: None,
            before_pause: None,
            min_thread_count: 1,
            core_thread_count: 1,
            max_thread_count: 1,
            stack_size: 0,
            max_tasks: usize::MAX,
        }
    }

    pub fn config(&mut self, config: Config) -> &mut Self {
        // TODO: maybe we should use (1, num_cpu) for min and max thread count.
        self.thread_count(config.workers, config.workers, config.workers)
            .stack_size(config.stack_size)
            .max_tasks(config.workers.saturating_mul(config.max_tasks_per_worker))
    }

    pub fn stack_size(&mut self, val: usize) -> &mut Self {
        self.stack_size = val;
        self
    }

    pub fn name_prefix(&mut self, val: impl Into<String>) -> &mut Self {
        let name = val.into();
        self.name_prefix = Some(name);
        self
    }

    pub fn thread_count(
        &mut self,
        min_thread_count: usize,
        core_thread_count: usize,
        max_thread_count: usize,
    ) -> &mut Self {
        self.min_thread_count = min_thread_count;
        self.core_thread_count = core_thread_count;
        self.max_thread_count = max_thread_count;
        self
    }

    pub fn max_tasks(&mut self, tasks: usize) -> &mut Self {
        self.max_tasks = tasks;
        self
    }

    pub fn before_stop<F>(&mut self, f: F) -> &mut Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.before_stop = Some(Arc::new(f));
        self
    }

    pub fn after_start<F>(&mut self, f: F) -> &mut Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.after_start = Some(Arc::new(f));
        self
    }

    pub fn before_pause<F>(&mut self, f: F) -> &mut Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.before_pause = Some(Arc::new(f));
        self
    }

    pub fn build_future_pool(&mut self) -> FuturePool {
        let pool = self.build_single_level_pool();
        let name = self.name_prefix.as_deref().unwrap_or("yatp_pool");
        FuturePool::from_pool(pool, name, self.core_thread_count, self.max_tasks)
    }

    pub fn build_single_level_pool(&mut self) -> ThreadPool<TaskCell> {
        let (builder, runner) = self.create_builder();
        builder.build_with_queue_and_runner(
            yatp::queue::QueueType::SingleLevel,
            yatp::pool::CloneRunnerBuilder(runner),
        )
    }

    pub fn build_multi_level_pool(&mut self) -> ThreadPool<TaskCell> {
        let (builder, read_pool_runner) = self.create_builder();
        let name = self.name_prefix.as_deref().unwrap_or("yatp_pool");
        let multilevel_builder =
            multilevel::Builder::new(multilevel::Config::default().name(Some(name)));
        let runner_builder =
            multilevel_builder.runner_builder(CloneRunnerBuilder(read_pool_runner));
        builder
            .build_with_queue_and_runner(QueueType::Multilevel(multilevel_builder), runner_builder)
    }

    pub fn build_keyspace_fair_pool(
        &mut self,
    ) -> (ThreadPool<TaskCell>, Arc<dyn FairnessRecorder<u32>>) {
        let (builder, read_pool_runner) = self.create_builder();
        let name = self.name_prefix.as_deref().unwrap_or("yatp_pool");
        let queue = Arc::new(YatpKeyspaceFairQueue::new());
        let recorder = queue.get_fairness_recorder();
        let custom_builder = CustomBuilder::new(CustomConfig::default().name(Some(name)), queue);
        let runner_builder = custom_builder.runner_builder(CloneRunnerBuilder(read_pool_runner));
        (
            builder.build_with_queue_and_runner(QueueType::Custom(custom_builder), runner_builder),
            recorder,
        )
    }

    fn create_builder(&mut self) -> (yatp::Builder, YatpPoolRunner<T>) {
        let name = self.name_prefix.as_deref().unwrap_or("yatp_pool");
        let mut builder = yatp::Builder::new(thd_name!(name));
        builder
            .stack_size(self.stack_size)
            .min_thread_count(self.min_thread_count)
            .core_thread_count(self.core_thread_count)
            .max_thread_count(self.max_thread_count);

        let after_start = self.after_start.take();
        let before_stop = self.before_stop.take();
        let before_pause = self.before_pause.take();
        let schedule_wait_duration =
            metrics::YATP_POOL_SCHEDULE_WAIT_DURATION_VEC.with_label_values(&[name]);
        let read_pool_runner = YatpPoolRunner::new(
            Default::default(),
            self.ticker.clone(),
            after_start,
            before_stop,
            before_pause,
            schedule_wait_duration,
        );
        (builder, read_pool_runner)
    }
}

/// Per-keyspace inner queue used by [`YatpKeyspaceFairQueue`].
///
/// The outer [`MultiGroupFairQueue`] decides which keyspace should run next by
/// virtual time. Once a keyspace is selected, this inner queue chooses a task
/// inside that keyspace with YATP-style multilevel feedback scheduling.
///
/// Tasks are assigned to levels by [`multilevel::TaskLevelManager`], using the
/// same default thresholds as YATP's built-in multilevel queue: level 1 after
/// 5ms accumulated running time, level 2 after 100ms, and a 10s elapsed-map
/// cleanup interval. Pop selection follows the built-in queue's initial level
/// preference: level 0 is selected with 80% probability, while the remaining
/// levels are selected with a 4:1 chance ratio. If the selected level is empty,
/// pop scans the following levels and returns the first available task.
///
/// This is intentionally a lightweight group-local queue, not a full copy of
/// YATP's built-in multilevel queue. It has no worker-local queues, and it does
/// not run the built-in dynamic `maybe_adjust_chance` logic that adjusts
/// `level0_chance` and the lowest-priority global steal batch size. The outer
/// fair queue already provides keyspace fairness; this type preserves the
/// usual multilevel priority ordering within one selected keyspace.
///
/// Concurrency follows the [`GroupInnerQueue`] contract: after `push` returns,
/// the task is counted by `len` until it is popped. The count is used by the
/// outer fair queue as a readiness hint for this keyspace, so queue operations
/// should stay short and non-blocking.
struct MultiLevelInnerQueue {
    /// Tracks cumulative task running time and updates each task's level.
    level_manager: multilevel::TaskLevelManager,
    /// One concurrent FIFO queue per YATP multilevel priority level.
    levels: [SegQueue<TaskCell>; multilevel::LEVEL_NUM],
    /// Count of tasks covered by this queue; it may include an in-progress push
    /// before the task is visible in levels.
    len: AtomicUsize,
}

impl Default for MultiLevelInnerQueue {
    fn default() -> Self {
        let cfg = multilevel::Config::default();
        Self::new_with_config(cfg.get_level_time_threshold(), cfg.get_cleanup_interval())
    }
}

impl MultiLevelInnerQueue {
    fn new_with_config(
        level_time_threshold: [Duration; multilevel::LEVEL_NUM - 1],
        cleanup_interval: Option<Duration>,
    ) -> Self {
        Self {
            level_manager: multilevel::TaskLevelManager::new(
                level_time_threshold,
                cleanup_interval,
            ),
            levels: array::from_fn(|_| SegQueue::new()),
            len: AtomicUsize::new(0),
        }
    }
}

impl GroupInnerQueue<TaskCell> for MultiLevelInnerQueue {
    fn push(&self, mut task_cell: TaskCell) {
        self.level_manager.adjust_task_level(&mut task_cell);
        let level = task_cell.mut_extras().current_level() as usize;
        // Count before publishing into the level queue. If the task were
        // published first, a racing pop could take it and decrement len before
        // this push increments it.
        self.len.fetch_add(1, Ordering::AcqRel);
        self.levels[level].push(task_cell);
    }

    fn pop(&self) -> Option<TaskCell> {
        let expected_level = self.next_level();
        for level in expected_level..expected_level + multilevel::LEVEL_NUM {
            if let Some(task_cell) = self.levels[level % multilevel::LEVEL_NUM].pop() {
                self.len.fetch_sub(1, Ordering::AcqRel);
                return Some(task_cell);
            }
        }
        None
    }

    fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }
}

impl MultiLevelInnerQueue {
    const CHANCE_RATIO: u32 = 4;
    const LEVEL0_CHANCE: f64 = 0.8;

    fn next_level(&self) -> usize {
        let mut rng = thread_rng();
        if rng.gen::<f64>() < Self::LEVEL0_CHANCE {
            0
        } else {
            (1..multilevel::LEVEL_NUM - 1)
                .find(|_| rng.gen_ratio(Self::CHANCE_RATIO, Self::CHANCE_RATIO + 1))
                .unwrap_or(multilevel::LEVEL_NUM - 1)
        }
    }
}

fn now_coarse_secs() -> u64 {
    #[cfg(test)]
    if let Some(now_secs) = MOCK_NOW_COARSE_SECS.get() {
        return now_secs;
    }
    Instant::now_coarse().second().max(0) as u64
}

/// YATP custom queue used by the unified read pool when keyspace fairness is
/// enabled.
///
/// The read-pool submit path stores a `u32` keyspace id in each task's YATP
/// metadata with [`set_task_keyspace_id`]. `push` decodes that id and routes
/// the task into a per-keyspace [`MultiLevelInnerQueue`]. Tasks without valid
/// keyspace metadata are assigned to keyspace `0`.
///
/// `pop` delegates fair keyspace selection to the wrapped
/// [`MultiGroupFairQueue`] and then pops one task from the selected keyspace's
/// inner multilevel queue. This type is only the YATP [`YatpTaskQueue`]
/// adapter; the generic fairness and bounded consistency rules are documented
/// on [`MultiGroupFairQueue`].
///
/// Virtual time is accounted in microseconds. This queue does not charge
/// virtual time by itself. Instead,
/// [`YatpPoolBuilder::build_keyspace_fair_pool`] returns a [`FairnessRecorder`]
/// to the read pool, and `ObserveReadPoolTaskFuture` charges configured
/// precharge plus measured CPU time or wall time in microseconds.
/// `KEYSPACE_FAIR_MAX_VT_LAG` is therefore a microsecond lag window.
///
/// The queue owns the lifecycle of per-keyspace queues. Empty keyspaces that
/// have been inactive for `MAX_KEYSPACE_INACTIVE_SECS` are removed
/// opportunistically from `push`, throttled by `KEYSPACE_FAIR_CLEANUP_INTERVAL`
/// so the hot path usually performs only a relaxed timestamp read.
struct YatpKeyspaceFairQueue {
    /// Per-keyspace fair queue. Virtual time is measured in microseconds.
    inner: Arc<MultiGroupFairQueue<u32, TaskCell, MultiLevelInnerQueue>>,
    /// Last second when inactive-keyspace cleanup was attempted.
    last_cleanup_secs: AtomicU64,
}

impl YatpKeyspaceFairQueue {
    const MAX_KEYSPACE_INACTIVE_SECS: u64 = 120;
    const KEYSPACE_FAIR_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);
    const KEYSPACE_FAIR_MAX_VT_LAG: u64 = 1_000_000;
    const KEYSPACE_GROUP_COUNT_WARN_THRESHOLD: usize = 1000;

    pub fn new() -> Self {
        Self {
            inner: Arc::new(MultiGroupFairQueue::new(
                Self::KEYSPACE_FAIR_MAX_VT_LAG,
                MultiLevelInnerQueue::default,
            )),
            last_cleanup_secs: AtomicU64::new(now_coarse_secs()),
        }
    }

    pub fn get_fairness_recorder(&self) -> Arc<dyn FairnessRecorder<u32>> {
        self.inner.clone()
    }

    fn remove_inactive_groups_if_needed(&self) {
        let now_secs = now_coarse_secs();
        let last_cleanup_secs = self.last_cleanup_secs.load(Ordering::Relaxed);
        if now_secs.saturating_sub(last_cleanup_secs)
            < Self::KEYSPACE_FAIR_CLEANUP_INTERVAL.as_secs()
        {
            return;
        }
        if self
            .last_cleanup_secs
            .compare_exchange(
                last_cleanup_secs,
                now_secs,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_err()
        {
            return;
        }
        let group_count_before_cleanup = self.inner.group_count();
        self.inner
            .remove_inactive_groups(Self::MAX_KEYSPACE_INACTIVE_SECS);

        if group_count_before_cleanup > Self::KEYSPACE_GROUP_COUNT_WARN_THRESHOLD {
            let group_count_after_cleanup = self.inner.group_count();
            warn!(
                "too many keyspace groups in keyspace fair read pool";
                "group_count" => group_count_before_cleanup,
                "removed_group_count" => group_count_before_cleanup
                    .saturating_sub(group_count_after_cleanup),
                "remaining_group_count" => group_count_after_cleanup,
                "threshold" => Self::KEYSPACE_GROUP_COUNT_WARN_THRESHOLD,
            );
        }
    }
}

impl YatpTaskQueue<TaskCell> for YatpKeyspaceFairQueue {
    fn push(&self, mut task_cell: TaskCell) {
        self.remove_inactive_groups_if_needed();
        let keyspace_id = task_keyspace_id(&mut task_cell);
        self.inner.push(keyspace_id, task_cell);
    }

    fn pop(&self) -> PopResult<TaskCell> {
        match self.inner.pop() {
            Some(mut task_cell) => {
                let schedule_time = task_cell
                    .mut_extras()
                    .schedule_time()
                    .unwrap_or_else(std::time::Instant::now);
                PopResult::Ready(queue::Pop {
                    task_cell,
                    schedule_time,
                    from_local: false,
                })
            }
            None => PopResult::Empty,
        }
    }

    fn drain(&self) {
        self.inner.drain();
    }

    fn has_ready_task(&self) -> bool {
        !self.inner.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{atomic::Ordering, mpsc};

    use futures::compat::Future01CompatExt;

    use super::*;
    use crate::{fairness::set_now_coarse_seconds_for_test, timer::GLOBAL_TIMER_HANDLE};

    struct MockNowGuard;

    impl Drop for MockNowGuard {
        fn drop(&mut self) {
            set_now_coarse_secs_for_test(None);
            set_now_coarse_seconds_for_test(None);
        }
    }

    fn mock_now_coarse_secs(now_secs: u64) -> MockNowGuard {
        set_mock_now_coarse_secs(now_secs);
        MockNowGuard
    }

    fn set_mock_now_coarse_secs(now_secs: u64) {
        set_now_coarse_secs_for_test(Some(now_secs));
        set_now_coarse_seconds_for_test(Some(now_secs));
    }

    fn new_test_task(task_id: u64, keyspace_id: Option<u32>) -> TaskCell {
        new_test_task_with_fixed_level(task_id, keyspace_id, None)
    }

    fn new_test_task_with_fixed_level(
        task_id: u64,
        keyspace_id: Option<u32>,
        fixed_level: Option<u8>,
    ) -> TaskCell {
        let mut extras = Extras::new_multilevel(task_id, fixed_level);
        if let Some(keyspace_id) = keyspace_id {
            set_task_keyspace_id(&mut extras, keyspace_id);
        }
        TaskCell::new(std::future::pending(), extras)
    }

    fn pop_task_id(queue: &YatpKeyspaceFairQueue) -> u64 {
        match queue.pop() {
            PopResult::Ready(mut task) => task.task_cell.mut_extras().task_id(),
            PopResult::Pending { .. } => panic!("keyspace fair queue should not delay tasks"),
            PopResult::Empty => panic!("keyspace fair queue should have a ready task"),
        }
    }

    fn pop_task_id_and_keyspace(queue: &YatpKeyspaceFairQueue) -> (u64, u32) {
        match queue.pop() {
            PopResult::Ready(mut task) => {
                let task_id = task.task_cell.mut_extras().task_id();
                let keyspace_id = task_keyspace_id(&mut task.task_cell);
                (task_id, keyspace_id)
            }
            PopResult::Pending { .. } => panic!("keyspace fair queue should not delay tasks"),
            PopResult::Empty => panic!("keyspace fair queue should have a ready task"),
        }
    }

    fn pop_inner_queue_task_id(queue: &MultiLevelInnerQueue) -> u64 {
        queue.pop().unwrap().mut_extras().task_id()
    }

    fn assert_inner_queue_task_level(queue: &MultiLevelInnerQueue, expected_level: usize) {
        for level in 0..multilevel::LEVEL_NUM {
            assert_eq!(
                queue.levels[level].is_empty(),
                level != expected_level,
                "level {} emptiness mismatch, expected task in level {}",
                level,
                expected_level
            );
        }
    }

    struct TestMultiLevelTaskQueue {
        inner: Arc<MultiLevelInnerQueue>,
    }

    impl YatpTaskQueue<TaskCell> for TestMultiLevelTaskQueue {
        fn push(&self, task_cell: TaskCell) {
            self.inner.push(task_cell);
        }

        fn pop(&self) -> PopResult<TaskCell> {
            match self.inner.pop() {
                Some(task_cell) => PopResult::Ready(queue::Pop {
                    task_cell,
                    schedule_time: std::time::Instant::now(),
                    from_local: false,
                }),
                None => PopResult::Empty,
            }
        }

        fn drain(&self) {
            while self.inner.pop().is_some() {}
        }

        fn has_ready_task(&self) -> bool {
            self.inner.len() > 0
        }
    }

    fn record_running_time_with_yatp_runner(
        inner: Arc<MultiLevelInnerQueue>,
        name: &str,
        task_id: u64,
        sleep_duration: Duration,
    ) {
        let queue = Arc::new(TestMultiLevelTaskQueue {
            inner: inner.clone(),
        });
        let custom_builder = CustomBuilder::new(CustomConfig::default().name(Some(name)), queue);
        let runner = YatpPoolRunner::new(
            FutureRunner::default(),
            TickerWrapper::new(DefaultTicker),
            None,
            None,
            None,
            metrics::YATP_POOL_SCHEDULE_WAIT_DURATION_VEC.with_label_values(&[name]),
        );
        let runner_builder = custom_builder.runner_builder(CloneRunnerBuilder(runner));
        let mut builder = yatp::Builder::new(thd_name!(name));
        builder
            .min_thread_count(1)
            .core_thread_count(1)
            .max_thread_count(1);
        let pool =
            builder.build_with_queue_and_runner(QueueType::Custom(custom_builder), runner_builder);
        let (tx, rx) = mpsc::channel();

        pool.spawn(TaskCell::new(
            async move {
                std::thread::sleep(sleep_duration);
                tx.send(()).unwrap();
            },
            Extras::new_multilevel(task_id, None),
        ));
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(pool);
    }

    fn assert_accumulated_running_time_adjusts_level(
        level_time_threshold: [Duration; multilevel::LEVEL_NUM - 1],
        expected_level: usize,
    ) {
        const TASK_ID: u64 = 1;
        const RUNNING_TIME: Duration = Duration::from_millis(20);
        let name = format!(
            "test_multi_level_inner_queue_adjusts_level_to_{}",
            expected_level
        );
        let inner = Arc::new(MultiLevelInnerQueue::new_with_config(
            level_time_threshold,
            None,
        ));

        record_running_time_with_yatp_runner(inner.clone(), &name, TASK_ID, RUNNING_TIME);
        inner.push(new_test_task(TASK_ID, None));

        assert_inner_queue_task_level(&inner, expected_level);
        assert_eq!(pop_inner_queue_task_id(&inner), TASK_ID);
    }

    #[test]
    fn test_task_keyspace_id_metadata_roundtrip() {
        let mut extras = Extras::new_multilevel(1, None);

        set_task_keyspace_id(&mut extras, 42);

        assert_eq!(extras.metadata(), 42u32.to_be_bytes());
        assert_eq!(task_keyspace_id_from_metadata(extras.metadata()), 42);
    }

    #[test]
    fn test_task_keyspace_id_falls_back_to_default_for_invalid_metadata() {
        assert_eq!(
            task_keyspace_id_from_metadata(&[]),
            DEFAULT_TASK_KEYSPACE_ID
        );
        assert_eq!(
            task_keyspace_id_from_metadata(&[1, 2, 3]),
            DEFAULT_TASK_KEYSPACE_ID
        );
        assert_eq!(
            task_keyspace_id_from_metadata(&[1, 0, 0, 0, 42]),
            DEFAULT_TASK_KEYSPACE_ID
        );
    }

    #[test]
    fn test_keyspace_fair_queue_routes_missing_metadata_to_default_keyspace() {
        let queue = YatpKeyspaceFairQueue::new();
        let recorder = queue.get_fairness_recorder();

        queue.push(new_test_task(1, None));
        queue.push(new_test_task(2, Some(2)));
        recorder.increase_vt(DEFAULT_TASK_KEYSPACE_ID, 10);

        assert_eq!(pop_task_id(&queue), 2);
        assert_eq!(pop_task_id(&queue), 1);
        assert!(queue.pop().is_empty());
    }

    #[test]
    fn test_keyspace_fair_queue_recorder_changes_next_popped_keyspace() {
        let queue = YatpKeyspaceFairQueue::new();
        let recorder = queue.get_fairness_recorder();

        queue.push(new_test_task(1, Some(1)));
        queue.push(new_test_task(2, Some(2)));
        recorder.increase_vt(1, 10);

        assert_eq!(pop_task_id(&queue), 2);
        assert_eq!(pop_task_id(&queue), 1);
        assert!(queue.pop().is_empty());
    }

    #[test]
    fn test_keyspace_fair_queue_selects_victim_after_concurrent_noisy_tasks_are_charged() {
        const NOISY_KEYSPACE_ID: u32 = 1;
        const VICTIM_KEYSPACE_ID: u32 = 2;
        const WORKER_COUNT: u64 = 8;
        const NOISY_TASK_CHARGE_US: u64 = 10;

        let queue = YatpKeyspaceFairQueue::new();
        let recorder = queue.get_fairness_recorder();

        for task_id in 0..=WORKER_COUNT {
            queue.push(new_test_task(task_id, Some(NOISY_KEYSPACE_ID)));
        }
        queue.push(new_test_task(100, Some(VICTIM_KEYSPACE_ID)));
        recorder.increase_vt(VICTIM_KEYSPACE_ID, 1);

        // Simulate workers popping before any popped noisy task reports its CPU
        // charge. The noisy keyspace can overshoot within this worker window.
        let mut popped_noisy_tasks = 0;
        for _ in 0..WORKER_COUNT {
            let (_, keyspace_id) = pop_task_id_and_keyspace(&queue);
            if keyspace_id == NOISY_KEYSPACE_ID {
                popped_noisy_tasks += 1;
            }
        }
        assert_eq!(popped_noisy_tasks, WORKER_COUNT);

        for _ in 0..popped_noisy_tasks {
            recorder.increase_vt(NOISY_KEYSPACE_ID, NOISY_TASK_CHARGE_US);
        }

        // Once the popped noisy tasks are charged, the remaining queued noisy
        // task should no longer starve the victim keyspace.
        assert_eq!(pop_task_id_and_keyspace(&queue), (100, VICTIM_KEYSPACE_ID));
    }

    #[test]
    fn test_multi_level_inner_queue_push_pop_updates_len() {
        let queue = MultiLevelInnerQueue::default();

        assert_eq!(queue.len(), 0);

        queue.push(new_test_task(1, None));
        assert_eq!(queue.len(), 1);

        assert_eq!(pop_inner_queue_task_id(&queue), 1);
        assert_eq!(queue.len(), 0);
        assert!(queue.pop().is_none());
    }

    #[test]
    fn test_multi_level_inner_queue_pushes_task_to_fixed_level() {
        let queue = MultiLevelInnerQueue::default();
        let fixed_level = (multilevel::LEVEL_NUM - 1) as u8;

        queue.push(new_test_task_with_fixed_level(1, None, Some(fixed_level)));

        assert_inner_queue_task_level(&queue, fixed_level as usize);
        assert_eq!(pop_inner_queue_task_id(&queue), 1);
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn test_multi_level_inner_queue_adjusts_level_by_accumulated_running_time() {
        assert_accumulated_running_time_adjusts_level(
            [Duration::from_secs(10), Duration::from_secs(20)],
            0,
        );
        assert_accumulated_running_time_adjusts_level(
            [Duration::from_millis(1), Duration::from_secs(10)],
            1,
        );
        assert_accumulated_running_time_adjusts_level(
            [Duration::from_millis(1), Duration::from_millis(2)],
            2,
        );
    }

    #[test]
    fn test_keyspace_fair_queue_removes_inactive_keyspaces_by_cleanup_interval() {
        let _mock_now = mock_now_coarse_secs(0);
        let queue = YatpKeyspaceFairQueue::new();

        queue.push(new_test_task(1, Some(1)));
        assert_eq!(pop_task_id(&queue), 1);
        assert_eq!(queue.inner.group_count(), 1);

        set_mock_now_coarse_secs(
            YatpKeyspaceFairQueue::KEYSPACE_FAIR_CLEANUP_INTERVAL.as_secs() - 1,
        );
        queue.push(new_test_task(2, Some(2)));
        assert_eq!(queue.inner.group_count(), 2);
        assert_eq!(queue.last_cleanup_secs.load(Ordering::Relaxed), 0);

        set_mock_now_coarse_secs(YatpKeyspaceFairQueue::MAX_KEYSPACE_INACTIVE_SECS + 1);
        queue.push(new_test_task(3, Some(3)));
        assert_eq!(queue.inner.group_count(), 2);
        assert_eq!(
            queue.last_cleanup_secs.load(Ordering::Relaxed),
            YatpKeyspaceFairQueue::MAX_KEYSPACE_INACTIVE_SECS + 1
        );
    }

    #[test]
    fn test_keyspace_fair_queue_removes_only_after_idle_timeout_exceeded() {
        let _mock_now = mock_now_coarse_secs(0);
        let queue = YatpKeyspaceFairQueue::new();

        queue.push(new_test_task(1, Some(1)));
        assert_eq!(pop_task_id(&queue), 1);
        assert_eq!(queue.inner.group_count(), 1);

        set_mock_now_coarse_secs(YatpKeyspaceFairQueue::MAX_KEYSPACE_INACTIVE_SECS);
        queue.push(new_test_task(2, Some(2)));
        assert_eq!(queue.inner.group_count(), 2);

        set_mock_now_coarse_secs(YatpKeyspaceFairQueue::MAX_KEYSPACE_INACTIVE_SECS + 61);
        queue.push(new_test_task(3, Some(3)));
        assert_eq!(queue.inner.group_count(), 2);
        assert_eq!(
            queue.last_cleanup_secs.load(Ordering::Relaxed),
            YatpKeyspaceFairQueue::MAX_KEYSPACE_INACTIVE_SECS + 61
        );
    }

    #[test]
    fn test_record_schedule_wait_duration() {
        let name = "test_record_schedule_wait_duration";
        let pool = YatpPoolBuilder::new(DefaultTicker)
            .name_prefix(name)
            .build_single_level_pool();
        let (tx, rx) = mpsc::channel();
        for _ in 0..3 {
            let tx = tx.clone();
            pool.spawn(async move {
                GLOBAL_TIMER_HANDLE
                    .delay(std::time::Instant::now() + Duration::from_millis(100))
                    .compat()
                    .await
                    .unwrap();
                tx.send(()).unwrap();
            });
        }
        for _ in 0..3 {
            rx.recv().unwrap();
        }
        // Drop the pool so the local metrics are flushed.
        drop(pool);
        let histogram = metrics::YATP_POOL_SCHEDULE_WAIT_DURATION_VEC.with_label_values(&[name]);
        assert_eq!(histogram.get_sample_count() as u32, 6, "{:?}", histogram);
    }
}
