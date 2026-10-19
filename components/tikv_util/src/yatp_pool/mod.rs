// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

mod context;
mod future_pool;
mod metrics;
mod poll_fairness;
mod task_metrics;
mod tokio_pool;

use std::{
    array,
    cell::RefCell,
    collections::{BTreeMap, HashMap, VecDeque},
    convert::TryInto,
    mem::size_of,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Instant as StdInstant,
};

use cpu_time::ThreadTime;
use crossbeam::queue::SegQueue;
use fail::fail_point;
pub use future_pool::{Full, FuturePool};
use lazy_static::lazy_static;
pub use metrics::{YATP_POOL_KEYSPACE_TASK_SLICE_TIMING_BUCKETS, create_keyspace_metrics};
use parking_lot::{Mutex, RwLock};
pub use poll_fairness::KeyspaceFairnessRecorder;
use prometheus::{Counter, Histogram, IntGauge, local::LocalHistogram};
use rand::prelude::*;
pub use task_metrics::KeyspaceTaskObserver;
pub use tokio_pool::{ScalableTokioHandle, ScalableTokioRuntime};
use yatp::{
    ThreadPool,
    pool::{CloneRunnerBuilder, Local, Runner},
    queue::{
        self, CustomBuilder, CustomConfig, Extras, PopResult, QueueType, TaskCell as YatpTaskCell,
        TaskQueue as YatpTaskQueue, multilevel,
    },
    task::future::{Runner as FutureRunner, TaskCell},
};

pub use crate::yatp_pool::context::YatpDispatchContext;
use crate::{
    fairness::{FairnessRecorder, GroupInnerQueue, MultiGroupFairQueue},
    thread_group::GroupProperties,
    time::{Duration, Instant, LazyInstant},
    yatp_pool::context::YatpDispatchPrepareContext,
};

pub(crate) const TICK_INTERVAL: Duration = Duration::from_secs(1);
const FAIR_CPU_CHECKPOINT_MIN_INTERVAL: Duration = Duration::from_millis(1);
const TASK_METADATA_KEYSPACE_ID_LEN: usize = size_of::<u32>();
const TASK_METADATA_WITH_SQL_CLASS_LEN: usize = 2 * size_of::<u32>();
const TASK_METADATA_FLAG_FAIR_CPU_GATED: u8 = 0b0000_0001;
const TASK_METADATA_FLAG_FAIR_CPU_HAS_DEADLINE: u8 = 0b0000_0010;
const TASK_METADATA_WITH_FAIR_CPU_ADMISSION_LEN: usize =
    size_of::<u32>() + size_of::<u8>() + size_of::<u8>() + size_of::<u64>();
const TASK_METADATA_WITH_SQL_CLASS_ADMISSION_LEN: usize =
    TASK_METADATA_WITH_FAIR_CPU_ADMISSION_LEN + size_of::<u32>();
const TASK_METADATA_WITH_SQL_DIGEST_LEN: usize = TASK_METADATA_WITH_SQL_CLASS_LEN + 32;
const TASK_METADATA_WITH_SQL_DIGEST_ADMISSION_LEN: usize =
    TASK_METADATA_WITH_SQL_CLASS_ADMISSION_LEN + 32;
const DEFAULT_TASK_KEYSPACE_ID: u32 = 0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FairCpuAdmissionMetadata {
    pub task_type: u8,
    pub deadline: Option<StdInstant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskMetadata {
    pub keyspace_id: u32,
    /// SQL workload class within the keyspace. Zero is the default class.
    pub sql_class_id: u32,
    /// Stable SQL fingerprint, retained even before dynamic CPU control starts.
    /// Missing or invalid request tags have no fingerprint.
    pub sql_digest: Option<[u8; 32]>,
    pub fair_cpu_admission: Option<FairCpuAdmissionMetadata>,
}

lazy_static! {
    static ref PROCESS_EPOCH: StdInstant = StdInstant::now();
}

fn encode_deadline(deadline: StdInstant) -> u64 {
    deadline
        .saturating_duration_since(*PROCESS_EPOCH)
        .as_nanos() as u64
}

fn decode_deadline(deadline_ns: u64) -> StdInstant {
    *PROCESS_EPOCH + Duration::from_nanos(deadline_ns)
}

pub fn set_task_meta(extras: &mut Extras, meta: &TaskMetadata) {
    match meta.fair_cpu_admission {
        Some(fair_cpu_admission) => {
            let capacity = if meta.sql_digest.is_some() {
                TASK_METADATA_WITH_SQL_DIGEST_ADMISSION_LEN
            } else {
                TASK_METADATA_WITH_SQL_CLASS_ADMISSION_LEN
            };
            let mut metadata = Vec::with_capacity(capacity);
            metadata.extend_from_slice(&meta.keyspace_id.to_be_bytes());
            let mut flags = TASK_METADATA_FLAG_FAIR_CPU_GATED;
            let deadline_ns = fair_cpu_admission.deadline.map_or(0, |deadline| {
                flags |= TASK_METADATA_FLAG_FAIR_CPU_HAS_DEADLINE;
                encode_deadline(deadline)
            });
            metadata.push(flags);
            metadata.push(fair_cpu_admission.task_type);
            metadata.extend_from_slice(&deadline_ns.to_be_bytes());
            metadata.extend_from_slice(&meta.sql_class_id.to_be_bytes());
            if let Some(digest) = meta.sql_digest {
                metadata.extend_from_slice(&digest);
            }
            extras.set_metadata(metadata);
        }
        None => {
            let mut metadata = meta.keyspace_id.to_be_bytes().to_vec();
            if meta.sql_class_id != 0 || meta.sql_digest.is_some() {
                metadata.extend_from_slice(&meta.sql_class_id.to_be_bytes());
            }
            if let Some(digest) = meta.sql_digest {
                metadata.extend_from_slice(&digest);
            }
            extras.set_metadata(metadata);
        }
    }
}

fn task_metadata_from_metadata(metadata: &[u8]) -> TaskMetadata {
    let keyspace_id = if metadata.len() == TASK_METADATA_KEYSPACE_ID_LEN
        || metadata.len() == TASK_METADATA_WITH_SQL_CLASS_LEN
        || metadata.len() == TASK_METADATA_WITH_FAIR_CPU_ADMISSION_LEN
        || metadata.len() == TASK_METADATA_WITH_SQL_CLASS_ADMISSION_LEN
        || metadata.len() == TASK_METADATA_WITH_SQL_DIGEST_LEN
        || metadata.len() == TASK_METADATA_WITH_SQL_DIGEST_ADMISSION_LEN
    {
        u32::from_be_bytes([metadata[0], metadata[1], metadata[2], metadata[3]])
    } else {
        DEFAULT_TASK_KEYSPACE_ID
    };
    let has_admission = metadata.len() == TASK_METADATA_WITH_FAIR_CPU_ADMISSION_LEN
        || metadata.len() == TASK_METADATA_WITH_SQL_CLASS_ADMISSION_LEN
        || metadata.len() == TASK_METADATA_WITH_SQL_DIGEST_ADMISSION_LEN;
    let flags = if has_admission { metadata[4] } else { 0 };
    let is_fair_cpu_gated = flags & TASK_METADATA_FLAG_FAIR_CPU_GATED != 0;
    let has_deadline = flags & TASK_METADATA_FLAG_FAIR_CPU_HAS_DEADLINE != 0;
    let fair_cpu_admission = if has_admission && is_fair_cpu_gated {
        Some(FairCpuAdmissionMetadata {
            task_type: metadata[5],
            deadline: has_deadline.then(|| {
                decode_deadline(u64::from_be_bytes([
                    metadata[6],
                    metadata[7],
                    metadata[8],
                    metadata[9],
                    metadata[10],
                    metadata[11],
                    metadata[12],
                    metadata[13],
                ]))
            }),
        })
    } else {
        None
    };
    let sql_class_id = match metadata.len() {
        TASK_METADATA_WITH_SQL_CLASS_LEN | TASK_METADATA_WITH_SQL_DIGEST_LEN => {
            u32::from_be_bytes(metadata[4..8].try_into().unwrap())
        }
        TASK_METADATA_WITH_SQL_CLASS_ADMISSION_LEN
        | TASK_METADATA_WITH_SQL_DIGEST_ADMISSION_LEN => {
            u32::from_be_bytes(metadata[14..18].try_into().unwrap())
        }
        _ => 0,
    };
    let sql_digest = match metadata.len() {
        TASK_METADATA_WITH_SQL_DIGEST_LEN | TASK_METADATA_WITH_SQL_DIGEST_ADMISSION_LEN => {
            Some(metadata[metadata.len() - 32..].try_into().unwrap())
        }
        _ => None,
    };
    TaskMetadata {
        keyspace_id,
        sql_class_id,
        sql_digest,
        fair_cpu_admission,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FairCpuBudgetAction {
    Continue,
    YieldToScheduler,
}

pub trait FairCpuPermit: Send + 'static {
    /// Consume actual CPU used since the previous dispatch checkpoint.
    ///
    /// This operation must not allocate memory or wait. Returning
    /// [`FairCpuBudgetAction::YieldToScheduler`] asks the DAG executor to yield
    /// after the current `next_batch()` completes. Any CPU used after the last
    /// executor checkpoint is consumed when the YATP dispatch guard drops.
    fn consume(&mut self, cpu_delta_us: u64) -> FairCpuBudgetAction;
}

pub enum FairAdmitOutcome {
    Bypassed,
    Admitted(Box<dyn FairCpuPermit>),
}

thread_local! {
    static FAIR_CPU_PERMIT: RefCell<Option<Box<dyn FairCpuPermit>>> = const { RefCell::new(None) };
    static FAIR_CPU_DISPATCH: RefCell<Option<FairCpuDispatch>> = const { RefCell::new(None) };
}

fn install_fair_cpu_permit(permit: Box<dyn FairCpuPermit>) {
    FAIR_CPU_PERMIT.with(|slot| {
        let old = slot.borrow_mut().replace(permit);
        debug_assert!(
            old.is_none(),
            "stale fair CPU permit should be swept before install"
        );
        drop(old);
    });
}

fn take_fair_cpu_permit() -> Option<Box<dyn FairCpuPermit>> {
    FAIR_CPU_PERMIT.with(|slot| slot.borrow_mut().take())
}

fn has_fair_cpu_permit() -> bool {
    FAIR_CPU_PERMIT.with(|slot| slot.borrow().is_some())
}

/// Whether the current YATP task is running with fair CPU dispatch accounting.
#[inline]
pub fn is_fair_cpu_dispatch_active() -> bool {
    FAIR_CPU_DISPATCH.with(|slot| slot.borrow().is_some())
}

struct FairCpuDispatch {
    cpu_timer: ThreadTime,
    consumed_cpu_us: u64,
    last_checkpoint_at: StdInstant,
}

impl FairCpuDispatch {
    fn new() -> Self {
        Self {
            cpu_timer: ThreadTime::now(),
            consumed_cpu_us: 0,
            last_checkpoint_at: StdInstant::now(),
        }
    }

    /// Returns CPU consumed since the previous completed checkpoint.
    fn take_cpu_delta_us(&mut self) -> u64 {
        let total_cpu_us = self.cpu_timer.elapsed().as_micros() as u64;
        let cpu_delta_us = total_cpu_us.saturating_sub(self.consumed_cpu_us);
        self.consumed_cpu_us = total_cpu_us;
        cpu_delta_us
    }

    /// Returns accumulated CPU only after the minimum checkpoint interval.
    ///
    /// The wall-clock comparison avoids the more expensive thread CPU clock,
    /// token-bucket, and metrics path when safe points are very frequent.
    fn take_cpu_delta_us_if_due(&mut self, now: StdInstant) -> Option<u64> {
        if now.saturating_duration_since(self.last_checkpoint_at) < FAIR_CPU_CHECKPOINT_MIN_INTERVAL
        {
            return None;
        }
        self.last_checkpoint_at = now;
        Some(self.take_cpu_delta_us())
    }
}

fn consume_fair_cpu_delta(cpu_delta_us: u64) -> FairCpuBudgetAction {
    if cpu_delta_us == 0 {
        return FairCpuBudgetAction::Continue;
    }
    FAIR_CPU_PERMIT.with(|slot| {
        slot.borrow_mut()
            .as_deref_mut()
            .map(|permit| permit.consume(cpu_delta_us))
            .unwrap_or(FairCpuBudgetAction::Continue)
    })
}

/// Consume CPU used by the current YATP dispatch when its checkpoint interval
/// has elapsed.
///
/// The function is a no-op outside a fair-gated YATP dispatch. Calls made less
/// than one millisecond after the previous completed checkpoint return before
/// reading the thread CPU clock or touching the shared token bucket. Callers
/// should yield to YATP when it returns
/// [`FairCpuBudgetAction::YieldToScheduler`].
pub fn fair_cpu_checkpoint(now: &mut LazyInstant) -> FairCpuBudgetAction {
    let cpu_delta_us = FAIR_CPU_DISPATCH.with(|slot| {
        let mut slot = slot.borrow_mut();
        let Some(dispatch) = slot.as_mut() else {
            return 0;
        };
        dispatch.take_cpu_delta_us_if_due(now.now()).unwrap_or(0)
    });
    consume_fair_cpu_delta(cpu_delta_us)
}

/// Yields the current YATP task when its fair CPU dispatch budget is
/// exhausted.
///
/// This function is a no-op when called outside a fair-gated YATP dispatch.
///
/// Returns whether the task yielded. Callers must not reuse `now` after this
/// function returns `true`, because the await may resume in a new poll.
pub async fn yield_if_fair_cpu_exhausted(now: &mut LazyInstant) -> bool {
    if !matches!(
        fair_cpu_checkpoint(now),
        FairCpuBudgetAction::YieldToScheduler
    ) {
        return false;
    }
    yatp::task::future::yield_to_scheduler().await;
    true
}

/// Unconditionally consumes CPU remaining at the end of a dispatch.
///
/// Tail settlement bypasses the time limit so dispatches shorter than one
/// millisecond cannot lose their final CPU usage.
fn settle_fair_cpu_tail() {
    let cpu_delta_us = FAIR_CPU_DISPATCH.with(|slot| {
        slot.borrow_mut()
            .as_mut()
            .map(FairCpuDispatch::take_cpu_delta_us)
            .unwrap_or(0)
    });
    // The dispatch is ending, so a scheduling action cannot be used here.
    let _ = consume_fair_cpu_delta(cpu_delta_us);
}

struct FairCpuGuard;

impl FairCpuGuard {
    fn new() -> Self {
        FAIR_CPU_DISPATCH.with(|slot| {
            let old = slot.borrow_mut().replace(FairCpuDispatch::new());
            debug_assert!(old.is_none(), "fair CPU dispatch must not be nested");
        });
        Self
    }
}

impl Drop for FairCpuGuard {
    fn drop(&mut self) {
        settle_fair_cpu_tail();
        FAIR_CPU_DISPATCH.with(|slot| {
            slot.borrow_mut().take();
        });
        drop(take_fair_cpu_permit());
    }
}

fn maybe_fair_cpu_guard() -> Option<FairCpuGuard> {
    has_fair_cpu_permit().then(FairCpuGuard::new)
}

fn clear_stale_fair_cpu_permit() {
    debug_assert!(FAIR_CPU_DISPATCH.with(|slot| slot.borrow().is_none()));
    drop(take_fair_cpu_permit());
}

fn fair_cpu_metadata(task_cell: &mut TaskCell) -> Option<(u8, Option<StdInstant>)> {
    let metadata = task_metadata(task_cell);
    metadata
        .fair_cpu_admission
        .map(|admission| (admission.task_type, admission.deadline))
}

fn task_keyspace_id_from_metadata(metadata: &[u8]) -> u32 {
    task_metadata_from_metadata(metadata).keyspace_id
}

fn task_keyspace_id(task_cell: &mut TaskCell) -> u32 {
    task_keyspace_id_from_metadata(task_cell.mut_extras().metadata())
}

fn task_metadata(task_cell: &mut TaskCell) -> TaskMetadata {
    task_metadata_from_metadata(task_cell.mut_extras().metadata())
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

pub enum FairQueueAdmissionResult {
    Ready,
    Bypassed,
    Pending { retry_at: std::time::Instant },
}

pub trait FairQueueAdmissionController: Send + Sync + 'static {
    fn precheck(&self) -> FairQueueAdmissionResult;

    /// Whether the keyspace needs static or dynamic SQL subqueues. This
    /// startup-configured choice must remain stable for the controller's
    /// lifetime, including while dynamic SQL accounting is inactive.
    fn has_class_limits(&self, _keyspace_id: u32) -> bool {
        false
    }

    /// Returns the currently limited SQL fingerprint. The queue keeps its
    /// pending tasks partitioned by this snapshot, so tasks admitted before
    /// activation are covered without creating a queue for every fingerprint.
    fn limited_sql_digest(&self, _keyspace_id: u32) -> Option<[u8; 32]> {
        None
    }

    /// Checks one SQL class without blocking runnable siblings or keyspaces.
    /// This check must not reserve tokens or wait; consumption is recorded by
    /// the permit returned from `admit`.
    /// `sql_digest` is the limited fingerprint for its partition, or `None`
    /// for other tasks. Static class and parent checks apply to both.
    fn precheck_class(
        &self,
        _keyspace_id: u32,
        _sql_class_id: u32,
        _sql_digest: Option<[u8; 32]>,
    ) -> FairQueueAdmissionResult {
        FairQueueAdmissionResult::Ready
    }

    fn admit(
        &self,
        keyspace_id: u32,
        sql_class_id: u32,
        sql_digest: Option<[u8; 32]>,
        task_type: u8,
        deadline: Option<StdInstant>,
    ) -> FairAdmitOutcome;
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
        let _ctx_guard = YatpDispatchContext::install(&mut task_cell);
        let extras = task_cell.mut_extras();
        if let Some(schedule_time) = extras.schedule_time() {
            self.schedule_wait_duration
                .observe(schedule_time.elapsed().as_secs_f64());
        }
        let _fair_cpu_guard = maybe_fair_cpu_guard();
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

/// Task ordering within a keyspace selected by the outer fair queue.
#[derive(Clone, Copy, Default)]
pub enum KeyspaceQueuePolicy {
    /// Prefer tasks with less accumulated query execution time.
    #[default]
    Multilevel,
    /// Run ready task slices in enqueue order, ignoring priority and query
    /// history.
    Fifo,
}

pub struct YatpPoolBuilder<T: PoolTicker> {
    name_prefix: Option<String>,
    ticker: TickerWrapper<T>,
    after_start: Option<Arc<dyn Fn() + Send + Sync>>,
    before_stop: Option<Arc<dyn Fn() + Send + Sync>>,
    before_pause: Option<Arc<dyn Fn() + Send + Sync>>,
    keyspace_metrics: Option<Arc<KeyspaceMetrics>>,
    keyspace_queue_policy: KeyspaceQueuePolicy,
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
            keyspace_metrics: None,
            keyspace_queue_policy: KeyspaceQueuePolicy::default(),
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

    /// Sets metrics used by the keyspace-fair pool.
    pub fn keyspace_metrics(&mut self, metrics: Option<Arc<KeyspaceMetrics>>) -> &mut Self {
        self.keyspace_metrics = metrics;
        self
    }

    /// Selects task ordering inside each keyspace. Defaults to multilevel.
    /// This does not affect keyspace fairness, admission or poll accounting.
    pub fn keyspace_queue_policy(&mut self, policy: KeyspaceQueuePolicy) -> &mut Self {
        self.keyspace_queue_policy = policy;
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
        admission_controller: Option<Arc<dyn FairQueueAdmissionController>>,
    ) -> (ThreadPool<TaskCell>, Arc<YatpKeyspaceFairQueue>) {
        let (builder, read_pool_runner) = self.create_builder();
        let name = self.name_prefix.as_deref().unwrap_or("yatp_pool");
        let queue = Arc::new(YatpKeyspaceFairQueue::new(
            self.keyspace_metrics.clone(),
            admission_controller,
            self.keyspace_queue_policy,
        ));
        let keyspace_fair_queue = queue.clone();
        let custom_builder = CustomBuilder::new(CustomConfig::default().name(Some(name)), queue);
        let runner_builder = custom_builder.runner_builder(CloneRunnerBuilder(read_pool_runner));
        (
            builder.build_with_queue_and_runner(QueueType::Custom(custom_builder), runner_builder),
            keyspace_fair_queue,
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

/// Task cell stored inside [`YatpKeyspaceFairQueue`].
///
/// The wrapper keeps queue-local bookkeeping with the task while preserving the
/// original YATP future [`TaskCell`] for execution.
struct KeyspaceFairTaskCell {
    task_cell: TaskCell,
    fair_queue_popped_task_count_at_push: u64,
    // current_pop_waits only presents when task cell is pop
    current_pop_waits: Option<u64>,
}

impl KeyspaceFairTaskCell {
    fn new(task_cell: TaskCell, fair_queue_popped_task_count_at_push: u64) -> Self {
        Self {
            task_cell,
            fair_queue_popped_task_count_at_push,
            current_pop_waits: None,
        }
    }

    fn into_task_cell(self) -> TaskCell {
        self.task_cell
    }

    #[inline]
    fn set_current_pop_waits(&mut self, current_pop_waits: u64) {
        self.current_pop_waits = Some(current_pop_waits);
    }
}

impl YatpTaskCell for KeyspaceFairTaskCell {
    fn mut_extras(&mut self) -> &mut Extras {
        self.task_cell.mut_extras()
    }
}

/// Per-keyspace inner queue used by [`YatpKeyspaceFairQueue`].
///
/// The outer [`MultiGroupFairQueue`] decides which keyspace should run next by
/// virtual time. Once a keyspace is selected, this inner queue chooses a task
/// inside that keyspace using the configured policy. For keyspaces with SQL
/// class limits, each priority level has class subqueues so a throttled class
/// does not hide runnable siblings. Other keyspaces retain a lock-free queue.
/// FIFO selects the oldest eligible task and does not track query execution
/// history. Yielded or woken tasks join its tail.
///
/// With multilevel scheduling, tasks are assigned to levels by
/// [`multilevel::TaskLevelManager`], using the same default thresholds as
/// YATP's built-in multilevel queue: level 1 after 5ms accumulated running
/// time, level 2 after 100ms, and a 10s elapsed-map cleanup interval. Pop
/// selection follows the built-in queue's initial level preference: level 0 is
/// selected with 80% probability, while the remaining levels are selected with
/// a 4:1 chance ratio. If the selected level has no eligible task, pop scans
/// the following levels and returns the first available task.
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
/// must not wait for admission. Each classified priority level serializes its
/// short push/pop operations with a mutex.
struct KeyspaceInnerQueue {
    /// Metric handles for the keyspace represented by this inner queue.
    metrics: Option<Arc<KeyspaceInnerMetricsHandle>>,
    /// Number of task slices popped from the keyspace fair queue for
    /// scheduling.
    fair_queue_popped_task_count: Arc<AtomicU64>,
    /// Fixed time origin captured when this inner queue is created. It is the
    /// encoding origin for `last_task_slice_pop_time_nanos`.
    task_slice_time_origin: StdInstant,
    /// Latest task-slice pop time as nanoseconds after the origin, plus one.
    /// Zero means this keyspace has not popped a slice yet.
    last_task_slice_pop_time_nanos: AtomicU64,
    queues: KeyspaceTaskQueues,
    /// Count of tasks covered by this queue; it may include an in-progress push
    /// before the task is visible in its queue.
    len: AtomicUsize,
}

enum KeyspaceTaskQueues {
    Fifo(KeyspaceLevelQueue),
    Multilevel {
        level_manager: multilevel::TaskLevelManager,
        levels: [KeyspaceLevelQueue; multilevel::LEVEL_NUM],
    },
}

enum KeyspaceLevelQueue {
    Legacy(SegQueue<KeyspaceFairTaskCell>),
    Classified(SqlClassTaskQueues),
}

impl KeyspaceLevelQueue {
    fn new(has_class_limits: bool) -> Self {
        if has_class_limits {
            Self::Classified(SqlClassTaskQueues::default())
        } else {
            Self::Legacy(SegQueue::new())
        }
    }

    fn push(&self, task: KeyspaceFairTaskCell) {
        match self {
            Self::Legacy(queue) => queue.push(task),
            Self::Classified(queue) => queue.push(task),
        }
    }

    fn pop_ready(
        &self,
        keyspace_id: u32,
        controller: Option<&dyn FairQueueAdmissionController>,
        global_retry_at: Option<StdInstant>,
        earliest_retry: &mut Option<StdInstant>,
    ) -> Option<KeyspaceFairTaskCell> {
        match self {
            Self::Legacy(queue) => global_retry_at.is_none().then(|| queue.pop()).flatten(),
            Self::Classified(queue) => {
                queue.pop_ready(keyspace_id, controller, global_retry_at, earliest_retry)
            }
        }
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        match self {
            Self::Legacy(queue) => queue.is_empty(),
            Self::Classified(queue) => queue.is_empty(),
        }
    }
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct SqlClassQueueKey {
    sql_class_id: u32,
    limited_sql: bool,
    // Ungated cleanup tasks must remain runnable even when their class is
    // exhausted. Separate queues also prevent a gated head from hiding them.
    cpu_gated: bool,
}

struct SqlClassTask {
    task: KeyspaceFairTaskCell,
    sequence: u64,
    deadline: Option<StdInstant>,
}

#[derive(Default)]
struct SqlClassQueue {
    tasks: VecDeque<SqlClassTask>,
    // Only an expired deadline requires scanning past a blocked class head.
    // Tracking the minimum avoids rescanning a long throttled queue on every
    // dispatch, and wakes the scheduler even if the bucket refills much later.
    deadlines: BTreeMap<StdInstant, usize>,
}

#[derive(Default)]
struct SqlClassQueuesState {
    // Each static class has at most two SQL partitions, regardless of the
    // number of distinct fingerprints seen while accounting is inactive.
    classes: HashMap<SqlClassQueueKey, SqlClassQueue>,
    limited_sql_digest: Option<[u8; 32]>,
    next_sequence: u64,
}

impl SqlClassQueuesState {
    fn push_task(&mut self, metadata: TaskMetadata, task: SqlClassTask) {
        let key = SqlClassQueueKey {
            sql_class_id: metadata.sql_class_id,
            limited_sql: self.limited_sql_digest.is_some()
                && metadata.sql_digest == self.limited_sql_digest,
            cpu_gated: metadata.fair_cpu_admission.is_some(),
        };
        let class = self.classes.entry(key).or_default();
        if let Some(deadline) = task.deadline {
            *class.deadlines.entry(deadline).or_default() += 1;
        }
        class.tasks.push_back(task);
    }

    fn update_limited_sql_digest(&mut self, limited_sql_digest: Option<[u8; 32]>) {
        if self.limited_sql_digest == limited_sql_digest {
            return;
        }
        self.limited_sql_digest = limited_sql_digest;
        // Existing queued tasks retain their original identities and sequence.
        // Repartition only when the limited fingerprint changes, preserving
        // FIFO across merged partitions and rebuilding their deadline indexes.
        let mut tasks: Vec<_> = self
            .classes
            .drain()
            .flat_map(|(_, class)| class.tasks)
            .collect();
        tasks.sort_unstable_by_key(|task| task.sequence);
        for mut task in tasks {
            let metadata = task_metadata(&mut task.task.task_cell);
            self.push_task(metadata, task);
        }
    }
}

/// One priority level, partitioned by SQL class. Selection preserves enqueue
/// order across eligible classes; classes never gain independent outer shares.
#[derive(Default)]
struct SqlClassTaskQueues {
    state: Mutex<SqlClassQueuesState>,
}

fn record_earliest_retry(earliest: &mut Option<StdInstant>, retry_at: StdInstant) {
    *earliest = Some(earliest.map_or(retry_at, |previous| previous.min(retry_at)));
}

impl SqlClassTaskQueues {
    fn push(&self, mut task: KeyspaceFairTaskCell) {
        let metadata = task_metadata(&mut task.task_cell);
        let deadline = metadata.fair_cpu_admission.and_then(|meta| meta.deadline);
        let mut state = self.state.lock();
        let sequence = state.next_sequence;
        state.next_sequence = state.next_sequence.wrapping_add(1);
        state.push_task(
            metadata,
            SqlClassTask {
                task,
                sequence,
                deadline,
            },
        );
    }

    fn pop_ready(
        &self,
        keyspace_id: u32,
        controller: Option<&dyn FairQueueAdmissionController>,
        global_retry_at: Option<StdInstant>,
        earliest_retry: &mut Option<StdInstant>,
    ) -> Option<KeyspaceFairTaskCell> {
        let mut state = self.state.lock();
        state.update_limited_sql_digest(
            controller.and_then(|controller| controller.limited_sql_digest(keyspace_id)),
        );
        let now = StdInstant::now();
        let mut selected: Option<(SqlClassQueueKey, usize, u64)> = None;
        for (key, class) in &state.classes {
            if class.tasks.is_empty() {
                continue;
            }
            let pending = global_retry_at.or_else(|| {
                if !key.cpu_gated {
                    return None;
                }
                controller.and_then(|controller| {
                    let sql_digest = if key.limited_sql {
                        state.limited_sql_digest
                    } else {
                        None
                    };
                    match controller.precheck_class(keyspace_id, key.sql_class_id, sql_digest) {
                        FairQueueAdmissionResult::Pending { retry_at } => Some(retry_at),
                        FairQueueAdmissionResult::Ready | FairQueueAdmissionResult::Bypassed => {
                            None
                        }
                    }
                })
            });
            let index = if let Some(retry_at) = pending {
                let first_deadline = class.deadlines.first_key_value().map(|(time, _)| *time);
                if first_deadline.is_some_and(|deadline| deadline <= now) {
                    // A later request can expire before the head. Dispatch it
                    // once to finish its timeout without waiting for global,
                    // parent, or child tokens.
                    class
                        .tasks
                        .iter()
                        .position(|task| task.deadline.is_some_and(|deadline| deadline <= now))
                } else {
                    record_earliest_retry(
                        earliest_retry,
                        first_deadline.map_or(retry_at, |deadline| deadline.min(retry_at)),
                    );
                    None
                }
            } else {
                Some(0)
            };
            if let Some(index) = index {
                let sequence = class.tasks[index].sequence;
                if selected.is_none_or(|(_, _, previous)| sequence < previous) {
                    selected = Some((*key, index, sequence));
                }
            }
        }
        let (key, index, _) = selected?;
        let class = state.classes.get_mut(&key).unwrap();
        let task = class.tasks.remove(index).unwrap();
        if let Some(deadline) = task.deadline {
            let count = class.deadlines.get_mut(&deadline).unwrap();
            *count -= 1;
            if *count == 0 {
                class.deadlines.remove(&deadline);
            }
        }
        Some(task.task)
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.state
            .lock()
            .classes
            .values()
            .all(|class| class.tasks.is_empty())
    }
}

impl KeyspaceInnerQueue {
    fn new_with_config(
        metrics: Option<Arc<KeyspaceInnerMetricsHandle>>,
        fair_queue_popped_task_count: Arc<AtomicU64>,
        policy: KeyspaceQueuePolicy,
        has_class_limits: bool,
        level_time_threshold: [Duration; multilevel::LEVEL_NUM - 1],
        cleanup_interval: Option<Duration>,
    ) -> Self {
        Self {
            metrics,
            fair_queue_popped_task_count,
            task_slice_time_origin: StdInstant::now(),
            last_task_slice_pop_time_nanos: AtomicU64::new(0),
            queues: match policy {
                KeyspaceQueuePolicy::Fifo => {
                    KeyspaceTaskQueues::Fifo(KeyspaceLevelQueue::new(has_class_limits))
                }
                KeyspaceQueuePolicy::Multilevel => KeyspaceTaskQueues::Multilevel {
                    level_manager: multilevel::TaskLevelManager::new(
                        level_time_threshold,
                        cleanup_interval,
                    ),
                    levels: array::from_fn(|_| KeyspaceLevelQueue::new(has_class_limits)),
                },
            },
            len: AtomicUsize::new(0),
        }
    }
}

impl GroupInnerQueue<KeyspaceFairTaskCell> for KeyspaceInnerQueue {
    fn push(&self, mut task_cell: KeyspaceFairTaskCell) {
        let queue = match &self.queues {
            KeyspaceTaskQueues::Fifo(queue) => queue,
            KeyspaceTaskQueues::Multilevel {
                level_manager,
                levels,
            } => {
                level_manager.adjust_task_level(&mut task_cell);
                &levels[task_cell.mut_extras().current_level() as usize]
            }
        };
        // Count before publishing into the queue. If the task were
        // published first, a racing pop could take it and decrement len before
        // this push increments it.
        let queue_len = self.len.fetch_add(1, Ordering::AcqRel);
        if let Some(metrics) = self.metrics.as_ref() {
            metrics.observe_fair_queue_length(queue_len);
        }
        queue.push(task_cell);
    }

    fn pop(&self) -> Option<KeyspaceFairTaskCell> {
        self.pop_ready(0, None, None, &mut None)
    }

    fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }
}

impl KeyspaceInnerQueue {
    fn pop_ready(
        &self,
        keyspace_id: u32,
        controller: Option<&dyn FairQueueAdmissionController>,
        global_retry_at: Option<StdInstant>,
        earliest_retry: &mut Option<StdInstant>,
    ) -> Option<KeyspaceFairTaskCell> {
        let mut task_cell = match &self.queues {
            KeyspaceTaskQueues::Fifo(queue) => {
                queue.pop_ready(keyspace_id, controller, global_retry_at, earliest_retry)
            }
            KeyspaceTaskQueues::Multilevel { levels, .. } => {
                let expected_level = Self::next_level();
                (expected_level..expected_level + multilevel::LEVEL_NUM).find_map(|level| {
                    levels[level % multilevel::LEVEL_NUM].pop_ready(
                        keyspace_id,
                        controller,
                        global_retry_at,
                        earliest_retry,
                    )
                })
            }
        }?;
        self.len.fetch_sub(1, Ordering::AcqRel);
        let popped_before_current = self
            .fair_queue_popped_task_count
            .fetch_add(1, Ordering::Relaxed);
        task_cell.set_current_pop_waits(
            popped_before_current.saturating_sub(task_cell.fair_queue_popped_task_count_at_push),
        );
        if let Some(metrics) = self.metrics.as_ref() {
            let enqueue_time = task_cell.mut_extras().schedule_time();
            let schedule_interval =
                self.task_slice_schedule_interval(enqueue_time, StdInstant::now());

            metrics.observe_fair_queue_popped_task_slice(&mut task_cell);
            if let Some(schedule_interval) = schedule_interval {
                metrics.observe_fair_queue_task_slice_schedule_interval(schedule_interval);
            }
        }
        Some(task_cell)
    }
}

impl KeyspaceInnerQueue {
    const CHANCE_RATIO: u32 = 4;
    const LEVEL0_CHANCE: f64 = 0.8;

    fn next_level() -> usize {
        let mut rng = thread_rng();
        if rng.gen::<f64>() < Self::LEVEL0_CHANCE {
            0
        } else {
            (1..multilevel::LEVEL_NUM - 1)
                .find(|_| rng.gen_ratio(Self::CHANCE_RATIO, Self::CHANCE_RATIO + 1))
                .unwrap_or(multilevel::LEVEL_NUM - 1)
        }
    }

    #[inline]
    fn task_slice_schedule_interval(
        &self,
        enqueue_time: Option<StdInstant>,
        pop_time: StdInstant,
    ) -> Option<Duration> {
        let encode_time = |time: StdInstant| {
            time.saturating_duration_since(self.task_slice_time_origin)
                .as_nanos()
                .min((u64::MAX - 1) as u128) as u64
                + 1
        };
        let pop_time_nanos = encode_time(pop_time);
        let previous_pop_time_nanos = self
            .last_task_slice_pop_time_nanos
            .fetch_max(pop_time_nanos, Ordering::Relaxed);
        let enqueue_time_nanos = enqueue_time.map(encode_time);
        let interval_start_nanos = enqueue_time_nanos.unwrap_or(0).max(previous_pop_time_nanos);
        if interval_start_nanos == 0 {
            None
        } else {
            Some(Duration::from_nanos(
                pop_time_nanos.saturating_sub(interval_start_nanos),
            ))
        }
    }
}

pub struct KeyspaceMetrics {
    /// Gauge tracking the current number of keyspace groups in the pool.
    fair_queue_keyspace_count_gauge: IntGauge,
    // keyspace metrics handles
    handles: RwLock<HashMap<u32, Arc<KeyspaceInnerMetricsHandle>>>,
    // per-slot locks serialize metric create/unregister for mapped keyspaces.
    slots: [Mutex<()>; KeyspaceMetrics::KEYSPACE_METRICS_SLOT_COUNT],
    // create KeyspaceInnerMetrics function
    create_keyspace_metrics: Box<dyn Fn(u32) -> KeyspaceInnerMetrics + Send + Sync>,
    // unregister KeyspaceInnerMetrics function
    unregister_keyspace_metrics: Box<dyn Fn(u32) + Send + Sync>,
    /// Last second when inactive inner metrics cleanup was attempted.
    last_inactive_metrics_cleanup_secs: AtomicU64,
}

impl KeyspaceMetrics {
    const KEYSPACE_METRICS_SLOT_COUNT: usize = 4096;
    const MAX_KEYSPACE_METRICS_INACTIVE_SECS: u64 = 600;
    const KEYSPACE_METRICS_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);

    pub fn new(
        fair_queue_keyspace_count_gauge: IntGauge,
        create_keyspace_metrics: impl Fn(u32) -> KeyspaceInnerMetrics + Send + Sync + 'static,
        unregister_keyspace_metrics: impl Fn(u32) + Send + Sync + 'static,
    ) -> Arc<Self> {
        fair_queue_keyspace_count_gauge.set(0);
        Arc::new(Self {
            fair_queue_keyspace_count_gauge,
            handles: RwLock::new(HashMap::new()),
            slots: array::from_fn(|_| Mutex::new(())),
            create_keyspace_metrics: Box::new(create_keyspace_metrics),
            unregister_keyspace_metrics: Box::new(unregister_keyspace_metrics),
            last_inactive_metrics_cleanup_secs: AtomicU64::new(now_coarse_secs()),
        })
    }

    #[inline]
    pub fn set_fair_queue_keyspace_count(&self, cnt: usize) {
        self.fair_queue_keyspace_count_gauge.set(cnt as i64);
    }

    #[inline]
    pub fn get_keyspace_metrics(
        self: &Arc<Self>,
        keyspace_id: u32,
    ) -> Arc<KeyspaceInnerMetricsHandle> {
        if let Some(metrics) = self.handles.read().get(&keyspace_id) {
            metrics.renew_active();
            return metrics.clone();
        }

        let _slot_guard = self.lock_metrics_slot(keyspace_id);
        if let Some(metrics) = self.handles.read().get(&keyspace_id) {
            metrics.renew_active();
            return metrics.clone();
        }

        let metrics = Arc::new(KeyspaceInnerMetricsHandle::new(self.clone(), keyspace_id));
        metrics.renew_active();
        let mut guard = self.handles.write();
        guard.insert(keyspace_id, metrics.clone());
        metrics
    }

    pub fn clear_inactive_keyspace_metrics_if_needed(&self) -> usize {
        let now_secs = now_coarse_secs();
        let last_cleanup_secs = self
            .last_inactive_metrics_cleanup_secs
            .load(Ordering::Relaxed);
        if now_secs.saturating_sub(last_cleanup_secs)
            < Self::KEYSPACE_METRICS_CLEANUP_INTERVAL.as_secs()
        {
            return 0;
        }
        if self
            .last_inactive_metrics_cleanup_secs
            .compare_exchange(
                last_cleanup_secs,
                now_secs,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_err()
        {
            return 0;
        }
        self.clear_inactive_keyspace_metrics(now_secs, Self::MAX_KEYSPACE_METRICS_INACTIVE_SECS)
    }

    fn clear_inactive_keyspace_metrics(&self, now_secs: u64, inactive_secs: u64) -> usize {
        let inactive_keyspaces = {
            let metrics = self.handles.read();
            metrics
                .iter()
                .filter_map(|(keyspace_id, metrics)| {
                    (Arc::strong_count(metrics) == 1
                        && metrics.secs_since_last_active(now_secs) > inactive_secs)
                        .then_some(*keyspace_id)
                })
                .collect::<Vec<_>>()
        };
        if inactive_keyspaces.is_empty() {
            return 0;
        }

        let mut removed_keyspace_count = 0;
        for keyspace_id in inactive_keyspaces {
            let _slot_guard = self.lock_metrics_slot(keyspace_id);
            let removed = {
                let mut metrics = self.handles.write();
                let should_remove = match metrics.get(&keyspace_id) {
                    Some(metrics) => {
                        Arc::strong_count(metrics) == 1
                            && metrics.secs_since_last_active(now_secs) > inactive_secs
                    }
                    None => false,
                };
                if should_remove {
                    metrics.remove(&keyspace_id);
                    true
                } else {
                    false
                }
            };

            if removed {
                (self.unregister_keyspace_metrics)(keyspace_id);
                removed_keyspace_count += 1;
            }
        }
        removed_keyspace_count
    }

    #[inline]
    fn lock_metrics_slot(&self, keyspace_id: u32) -> parking_lot::MutexGuard<'_, ()> {
        self.slots[Self::keyspace_metrics_slot(keyspace_id)].lock()
    }

    #[inline]
    fn keyspace_metrics_slot(keyspace_id: u32) -> usize {
        keyspace_id as usize % Self::KEYSPACE_METRICS_SLOT_COUNT
    }
}

pub struct KeyspaceInnerMetrics {
    /// The queue-length histogram.
    fair_queue_keyspace_queue_len: Histogram,
    /// The task-slice wait count histogram.
    fair_queue_keyspace_task_slice_waits: Histogram,
    /// Enqueue-to-dispatch duration, including the first dispatch.
    keyspace_task_dispatch_wait_duration: Histogram,
    /// The scheduling interval since the previous pop or current enqueue.
    fair_queue_keyspace_task_slice_schedule_interval: Histogram,
    /// The CPU time of one task slice.
    keyspace_task_slice_cpu_duration: Histogram,
    /// The task wall-time counter.
    keyspace_task_wall_time_counter: Counter,
    /// Total time inside all polls of a completed task.
    keyspace_task_active_wall_duration: Histogram,
}

impl KeyspaceInnerMetrics {
    /// Creates the complete per-keyspace metric set. Metric enablement is
    /// controlled by installing `KeyspaceMetrics` on the pool.
    pub fn new(
        fair_queue_keyspace_queue_len: Histogram,
        fair_queue_keyspace_task_slice_waits: Histogram,
        keyspace_task_dispatch_wait_duration: Histogram,
        fair_queue_keyspace_task_slice_schedule_interval: Histogram,
        keyspace_task_slice_cpu_duration: Histogram,
        keyspace_task_wall_time_counter: Counter,
        keyspace_task_active_wall_duration: Histogram,
    ) -> Self {
        Self {
            fair_queue_keyspace_queue_len,
            fair_queue_keyspace_task_slice_waits,
            keyspace_task_dispatch_wait_duration,
            fair_queue_keyspace_task_slice_schedule_interval,
            keyspace_task_slice_cpu_duration,
            keyspace_task_wall_time_counter,
            keyspace_task_active_wall_duration,
        }
    }
}

/// Metrics handle for one concrete keyspace.
pub struct KeyspaceInnerMetricsHandle {
    last_active_seconds: AtomicU64,
    metrics: KeyspaceInnerMetrics,
}

impl KeyspaceInnerMetricsHandle {
    fn new(parent: Arc<KeyspaceMetrics>, keyspace_id: u32) -> Self {
        let metrics = (parent.create_keyspace_metrics)(keyspace_id);
        Self {
            last_active_seconds: AtomicU64::new(now_coarse_secs()),
            metrics,
        }
    }

    #[inline]
    pub fn observe_fair_queue_length(&self, queue_len: usize) {
        self.renew_active();
        self.metrics
            .fair_queue_keyspace_queue_len
            .observe(queue_len as f64);
    }

    #[inline]
    pub fn observe_fair_queue_task_slice_waits(&self, task_slice_waits: u64) {
        self.renew_active();
        self.metrics
            .fair_queue_keyspace_task_slice_waits
            .observe(task_slice_waits as f64);
    }

    #[inline]
    fn observe_fair_queue_popped_task_slice(&self, task_cell: &mut KeyspaceFairTaskCell) {
        task_cell
            .current_pop_waits
            .inspect(|&waits| self.observe_fair_queue_task_slice_waits(waits));
    }

    #[inline]
    pub fn observe_fair_queue_task_slice_schedule_interval(&self, interval: Duration) {
        self.renew_active();
        self.metrics
            .fair_queue_keyspace_task_slice_schedule_interval
            .observe(interval.as_secs_f64());
    }

    #[inline]
    pub fn observe_task_slice_cpu_duration(&self, cpu_duration: Duration) {
        self.renew_active();
        self.metrics
            .keyspace_task_slice_cpu_duration
            .observe(cpu_duration.as_secs_f64());
    }

    #[inline]
    pub fn observe_task_wall_time(&self, wall_time: Duration) {
        self.renew_active();
        self.metrics
            .keyspace_task_wall_time_counter
            .inc_by(wall_time.as_secs_f64());
    }

    fn observe_dispatch_wait(&self, duration: Duration) {
        self.renew_active();
        self.metrics
            .keyspace_task_dispatch_wait_duration
            .observe(duration.as_secs_f64());
    }

    fn observe_task_active_wall_duration(&self, duration: Duration) {
        self.renew_active();
        self.metrics
            .keyspace_task_active_wall_duration
            .observe(duration.as_secs_f64());
    }

    #[inline]
    fn renew_active(&self) {
        self.last_active_seconds
            .store(now_coarse_secs(), Ordering::Relaxed);
    }

    #[inline]
    fn secs_since_last_active(&self, now_secs: u64) -> u64 {
        now_secs.saturating_sub(self.last_active_seconds.load(Ordering::Relaxed))
    }
}

fn now_coarse_secs() -> u64 {
    fail_point!("yatp_keyspace_now_secs", |now| now
        .unwrap()
        .parse()
        .unwrap());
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
/// metadata with [`set_task_meta`]. `push` decodes that id and routes
/// the task into a per-keyspace [`KeyspaceInnerQueue`]. Tasks without valid
/// keyspace metadata are assigned to keyspace `0`.
///
/// `pop` delegates fair keyspace selection to the wrapped
/// [`MultiGroupFairQueue`] and then pops one task from the selected keyspace's
/// inner queue. This type is only the YATP [`YatpTaskQueue`]
/// adapter; the generic fairness and bounded consistency rules are documented
/// on [`MultiGroupFairQueue`].
///
/// Virtual time is accounted in microseconds. This queue does not charge
/// virtual time by itself. Instead,
/// [`YatpKeyspaceFairQueue::get_fairness_recorder`] returns a
/// [`FairnessRecorder`] to the read pool, and `ObserveReadPoolTaskFuture`
/// charges configured precharge plus measured CPU time or wall time in
/// microseconds.
/// `KEYSPACE_FAIR_MAX_VT_LAG` is therefore a microsecond lag window.
///
/// The queue owns the lifecycle of per-keyspace queues. Periodic maintenance
/// refreshes group-count metrics and removes empty keyspaces that have been
/// inactive for `MAX_KEYSPACE_INACTIVE_SECS`, with inactive cleanup
/// additionally throttled by `KEYSPACE_FAIR_INACTIVE_CLEANUP_INTERVAL`.
///
/// SQL class queues track request deadlines and allow expired tasks to finish
/// timeout cleanup even while global, parent, or child CPU admission is
/// blocked. Callers must check the deadline before doing request work. Legacy
/// queues do not track deadlines and keep waiting for the global gate to
/// reopen.
pub struct YatpKeyspaceFairQueue {
    /// Per-keyspace fair queue. Virtual time is measured in microseconds.
    inner: Arc<MultiGroupFairQueue<u32, KeyspaceFairTaskCell, KeyspaceInnerQueue>>,
    /// Metrics used by keyspace-level read-pool observability.
    keyspace_metrics: Option<Arc<KeyspaceMetrics>>,
    /// Number of task slices popped from the keyspace fair queue for
    /// scheduling.
    fair_queue_popped_task_count: Arc<AtomicU64>,
    /// Last second when periodic queue maintenance was attempted.
    last_maintenance_secs: AtomicU64,
    admission_controller: Option<Arc<dyn FairQueueAdmissionController>>,
    /// Keeps the global-pending fast path until a policy queue is created.
    /// Remaining true after inactive cleanup only causes an extra scan.
    has_created_classified_group: Arc<AtomicBool>,
    /// Last second when inactive-keyspace cleanup was attempted.
    last_inactive_cleanup_secs: AtomicU64,
}

impl YatpKeyspaceFairQueue {
    const MAX_KEYSPACE_INACTIVE_SECS: u64 = 120;
    const KEYSPACE_FAIR_MAINTENANCE_INTERVAL: Duration = Duration::from_secs(10);
    const KEYSPACE_FAIR_INACTIVE_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);
    const KEYSPACE_FAIR_MAX_VT_LAG: u64 = 1_000_000;
    const KEYSPACE_GROUP_COUNT_WARN_THRESHOLD: usize = 1000;

    fn new(
        keyspace_metrics: Option<Arc<KeyspaceMetrics>>,
        admission_controller: Option<Arc<dyn FairQueueAdmissionController>>,
        policy: KeyspaceQueuePolicy,
    ) -> Self {
        let inner_keyspace_metrics = keyspace_metrics.clone();
        let fair_queue_popped_task_count = Arc::new(AtomicU64::new(0));
        let inner_fair_queue_popped_task_count = fair_queue_popped_task_count.clone();
        let inner_admission_controller = admission_controller.clone();
        let has_created_classified_group = Arc::new(AtomicBool::new(false));
        let inner_has_created_classified_group = has_created_classified_group.clone();
        let now_secs = now_coarse_secs();
        Self {
            inner: Arc::new(MultiGroupFairQueue::new(
                Self::KEYSPACE_FAIR_MAX_VT_LAG,
                move |keyspace_id| {
                    let cfg = multilevel::Config::default();
                    let metrics = inner_keyspace_metrics
                        .as_ref()
                        .map(|metrics| metrics.get_keyspace_metrics(keyspace_id));
                    let has_class_limits = inner_admission_controller
                        .as_ref()
                        .is_some_and(|controller| controller.has_class_limits(keyspace_id));
                    if has_class_limits {
                        inner_has_created_classified_group.store(true, Ordering::Release);
                    }
                    KeyspaceInnerQueue::new_with_config(
                        metrics,
                        inner_fair_queue_popped_task_count.clone(),
                        policy,
                        has_class_limits,
                        cfg.get_level_time_threshold(),
                        cfg.get_cleanup_interval(),
                    )
                },
            )),
            keyspace_metrics,
            fair_queue_popped_task_count,
            last_maintenance_secs: AtomicU64::new(now_secs),
            last_inactive_cleanup_secs: AtomicU64::new(now_secs),
            admission_controller,
            has_created_classified_group,
        }
    }

    pub fn get_fairness_recorder(&self) -> Arc<dyn FairnessRecorder<u32>> {
        self.inner.clone()
    }

    /// Runs periodic queue maintenance when the maintenance interval has
    /// elapsed.
    pub fn maintain_queue_if_needed(&self) {
        let now_secs = now_coarse_secs();
        let last_maintenance_secs = self.last_maintenance_secs.load(Ordering::Relaxed);
        if now_secs.saturating_sub(last_maintenance_secs)
            < Self::KEYSPACE_FAIR_MAINTENANCE_INTERVAL.as_secs()
        {
            return;
        }
        if self
            .last_maintenance_secs
            .compare_exchange(
                last_maintenance_secs,
                now_secs,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_err()
        {
            return;
        }

        self.remove_inactive_groups_if_needed(now_secs);
        if let Some(keyspace_metrics) = self.keyspace_metrics.as_ref() {
            keyspace_metrics.set_fair_queue_keyspace_count(self.inner.group_count());
        }
    }

    fn remove_inactive_groups_if_needed(&self, now_secs: u64) {
        let last_inactive_cleanup_secs = self.last_inactive_cleanup_secs.load(Ordering::Relaxed);
        if now_secs.saturating_sub(last_inactive_cleanup_secs)
            < Self::KEYSPACE_FAIR_INACTIVE_CLEANUP_INTERVAL.as_secs()
        {
            return;
        }
        if self
            .last_inactive_cleanup_secs
            .compare_exchange(
                last_inactive_cleanup_secs,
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

    fn admit_popped_task(&self, task_cell: &mut TaskCell) {
        clear_stale_fair_cpu_permit();
        let Some(controller) = self.admission_controller.as_ref() else {
            return;
        };
        let metadata = task_metadata(task_cell);
        let Some((task_type, deadline)) = fair_cpu_metadata(task_cell) else {
            return;
        };
        match controller.admit(
            metadata.keyspace_id,
            metadata.sql_class_id,
            metadata.sql_digest,
            task_type,
            deadline,
        ) {
            FairAdmitOutcome::Admitted(permit) => install_fair_cpu_permit(permit),
            FairAdmitOutcome::Bypassed => {}
        }
    }
}

impl YatpTaskQueue<TaskCell> for YatpKeyspaceFairQueue {
    fn push(&self, mut task_cell: TaskCell) {
        let keyspace_id = task_keyspace_id(&mut task_cell);
        let task_cell = KeyspaceFairTaskCell::new(
            task_cell,
            self.fair_queue_popped_task_count.load(Ordering::Relaxed),
        );
        self.inner.push(keyspace_id, task_cell);
    }

    fn pop(&self) -> PopResult<TaskCell> {
        if self.inner.is_empty() {
            return PopResult::Empty;
        }
        let global_retry_at =
            self.admission_controller
                .as_ref()
                .and_then(|controller| match controller.precheck() {
                    FairQueueAdmissionResult::Pending { retry_at } => Some(retry_at),
                    FairQueueAdmissionResult::Ready | FairQueueAdmissionResult::Bypassed => None,
                });
        if let Some(retry_at) = global_retry_at {
            if !self.has_created_classified_group.load(Ordering::Acquire) {
                return PopResult::Pending { retry_at };
            }
        }
        // Policy queues must still expose expired tasks and earlier deadlines
        // while the global gate is closed. Non-expired tasks remain blocked.
        let mut earliest_retry = global_retry_at;
        let task = self.inner.pop_with(|keyspace_id, queue| {
            queue.pop_ready(
                keyspace_id,
                self.admission_controller.as_deref(),
                global_retry_at,
                &mut earliest_retry,
            )
        });
        match task {
            Some(task) => {
                YatpDispatchContext::prepare(YatpDispatchPrepareContext {
                    fair_queue_waited_task_slices: task.current_pop_waits,
                });
                let mut task_cell = task.into_task_cell();
                self.admit_popped_task(&mut task_cell);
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
            None => match earliest_retry {
                Some(retry_at) => PopResult::Pending { retry_at },
                None => PopResult::Empty,
            },
        }
    }

    fn drain(&self) {
        self.inner.drain();
    }

    fn has_ready_task(&self) -> bool {
        // This is intentionally only a queue-length hint. Under fair global CPU
        // gating, the head task may still be blocked by the global bucket and
        // `pop` may return Pending. Making this admission-aware would require
        // running the precheck here, which would make this hot readiness hint
        // heavier and couple it to token state. The extra preemption/reschedule
        // churn is accepted for now.
        !self.inner.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    };

    use futures::compat::Future01CompatExt;
    use prometheus::HistogramVec;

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
            set_task_meta(
                &mut extras,
                &TaskMetadata {
                    keyspace_id,
                    sql_class_id: 0,
                    sql_digest: None,
                    fair_cpu_admission: None,
                },
            );
        }
        TaskCell::new(std::future::pending(), extras)
    }

    fn new_test_keyspace_fair_task(task_id: u64, keyspace_id: Option<u32>) -> KeyspaceFairTaskCell {
        KeyspaceFairTaskCell::new(new_test_task(task_id, keyspace_id), 0)
    }

    fn new_test_keyspace_fair_task_with_fixed_level(
        task_id: u64,
        keyspace_id: Option<u32>,
        fixed_level: Option<u8>,
    ) -> KeyspaceFairTaskCell {
        KeyspaceFairTaskCell::new(
            new_test_task_with_fixed_level(task_id, keyspace_id, fixed_level),
            0,
        )
    }

    fn new_test_task_with_fair_cpu_admission(
        task_id: u64,
        keyspace_id: u32,
        task_type: u8,
    ) -> TaskCell {
        let mut extras = Extras::new_multilevel(task_id, None);
        set_task_meta(
            &mut extras,
            &TaskMetadata {
                keyspace_id,
                sql_class_id: 0,
                sql_digest: None,
                fair_cpu_admission: Some(FairCpuAdmissionMetadata {
                    task_type,
                    deadline: Some(StdInstant::now() + Duration::from_secs(5)),
                }),
            },
        );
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

    fn pop_fair_queue_waited_task_slices(queue: &YatpKeyspaceFairQueue) -> Option<u64> {
        match queue.pop() {
            PopResult::Ready(mut task) => {
                let _ctx_guard = YatpDispatchContext::install(&mut task.task_cell);
                YatpDispatchContext::with_tls(|ctx| ctx.unwrap().fair_queue_waited_task_slices())
            }
            PopResult::Pending { .. } => panic!("keyspace fair queue should not delay tasks"),
            PopResult::Empty => panic!("keyspace fair queue should have a ready task"),
        }
    }

    fn pop_inner_queue_task_id(queue: &KeyspaceInnerQueue) -> u64 {
        queue.pop().unwrap().task_cell.mut_extras().task_id()
    }

    fn no_keyspace_inner_metrics() -> Option<Arc<KeyspaceInnerMetricsHandle>> {
        None
    }

    fn new_test_fair_queue_popped_task_count() -> Arc<AtomicU64> {
        Arc::new(AtomicU64::new(0))
    }

    fn new_test_inner_queue() -> KeyspaceInnerQueue {
        let cfg = multilevel::Config::default();
        KeyspaceInnerQueue::new_with_config(
            no_keyspace_inner_metrics(),
            new_test_fair_queue_popped_task_count(),
            KeyspaceQueuePolicy::default(),
            false,
            cfg.get_level_time_threshold(),
            cfg.get_cleanup_interval(),
        )
    }

    #[test]
    fn test_task_slice_schedule_interval() {
        let queue = new_test_inner_queue();
        let origin = queue.task_slice_time_origin;

        assert_eq!(
            queue.task_slice_schedule_interval(
                Some(origin + Duration::from_millis(10)),
                origin + Duration::from_millis(20),
            ),
            Some(Duration::from_millis(10))
        );
        assert_eq!(
            queue.task_slice_schedule_interval(
                Some(origin + Duration::from_millis(25)),
                origin + Duration::from_millis(30),
            ),
            Some(Duration::from_millis(5))
        );
        assert_eq!(
            queue.task_slice_schedule_interval(
                Some(origin + Duration::from_millis(15)),
                origin + Duration::from_millis(40),
            ),
            Some(Duration::from_millis(10))
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn new_test_keyspace_metrics(
        pool_name: &'static str,
        group_count: IntGauge,
        queue_length: HistogramVec,
        queue_task_slice_waits: HistogramVec,
        task_dispatch_wait_duration: HistogramVec,
        task_slice_schedule_interval: HistogramVec,
        task_slice_cpu_duration: HistogramVec,
        task_wall_time: prometheus::CounterVec,
        queue_length_resolve_count: Option<Arc<AtomicUsize>>,
        metrics_remove_count: Option<Arc<AtomicUsize>>,
    ) -> Arc<KeyspaceMetrics> {
        let task_active_wall_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_task_active_wall_duration_seconds",
                "Active wall time inside all polls of a completed task",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let remove_task_active_wall_duration = task_active_wall_duration.clone();
        let remove_queue_length = queue_length.clone();
        let remove_queue_task_slice_waits = queue_task_slice_waits.clone();
        let remove_task_dispatch_wait_duration = task_dispatch_wait_duration.clone();
        let remove_task_slice_schedule_interval = task_slice_schedule_interval.clone();
        let remove_task_slice_cpu_duration = task_slice_cpu_duration.clone();
        let remove_task_wall_time = task_wall_time.clone();
        KeyspaceMetrics::new(
            group_count,
            move |keyspace_id| {
                if let Some(count) = &queue_length_resolve_count {
                    count.fetch_add(1, Ordering::Relaxed);
                }
                let keyspace_id = keyspace_id.to_string();
                KeyspaceInnerMetrics::new(
                    queue_length.with_label_values(&[pool_name, &keyspace_id]),
                    queue_task_slice_waits.with_label_values(&[pool_name, &keyspace_id]),
                    task_dispatch_wait_duration.with_label_values(&[pool_name, &keyspace_id]),
                    task_slice_schedule_interval.with_label_values(&[pool_name, &keyspace_id]),
                    task_slice_cpu_duration.with_label_values(&[pool_name, &keyspace_id]),
                    task_wall_time.with_label_values(&[pool_name, &keyspace_id]),
                    task_active_wall_duration.with_label_values(&[pool_name, &keyspace_id]),
                )
            },
            move |keyspace_id| {
                if let Some(count) = &metrics_remove_count {
                    count.fetch_add(1, Ordering::Relaxed);
                }
                let keyspace_id = keyspace_id.to_string();
                let labels = [pool_name, keyspace_id.as_str()];
                let _ = remove_queue_length.remove_label_values(&labels);
                let _ = remove_queue_task_slice_waits.remove_label_values(&labels);
                let _ = remove_task_dispatch_wait_duration.remove_label_values(&labels);
                let _ = remove_task_slice_schedule_interval.remove_label_values(&labels);
                let _ = remove_task_slice_cpu_duration.remove_label_values(&labels);
                let _ = remove_task_wall_time.remove_label_values(&labels);
                let _ = remove_task_active_wall_duration.remove_label_values(&labels);
            },
        )
    }

    fn assert_inner_queue_task_level(queue: &KeyspaceInnerQueue, expected_level: usize) {
        let KeyspaceTaskQueues::Multilevel { levels, .. } = &queue.queues else {
            panic!("expected multilevel queue");
        };
        for level in 0..multilevel::LEVEL_NUM {
            assert_eq!(
                levels[level].is_empty(),
                level != expected_level,
                "level {} emptiness mismatch, expected task in level {}",
                level,
                expected_level
            );
        }
    }

    struct TestMultiLevelTaskQueue {
        inner: Arc<KeyspaceInnerQueue>,
    }

    #[derive(Default)]
    struct TestAdmissionController {
        pending: AtomicBool,
        prechecks: AtomicUsize,
        admits: Mutex<Vec<(u32, u8)>>,
    }

    impl TestAdmissionController {
        fn new() -> Self {
            Self::default()
        }

        fn set_pending(&self, pending: bool) {
            self.pending.store(pending, Ordering::SeqCst);
        }

        fn precheck_count(&self) -> usize {
            self.prechecks.load(Ordering::SeqCst)
        }

        fn admits(&self) -> Vec<(u32, u8)> {
            self.admits.lock().unwrap().clone()
        }
    }

    impl FairQueueAdmissionController for TestAdmissionController {
        fn precheck(&self) -> FairQueueAdmissionResult {
            self.prechecks.fetch_add(1, Ordering::SeqCst);
            if self.pending.load(Ordering::SeqCst) {
                return FairQueueAdmissionResult::Pending {
                    retry_at: std::time::Instant::now() + Duration::from_secs(1),
                };
            }

            FairQueueAdmissionResult::Ready
        }

        fn admit(
            &self,
            keyspace_id: u32,
            _sql_class_id: u32,
            _sql_digest: Option<[u8; 32]>,
            task_type: u8,
            _deadline: Option<StdInstant>,
        ) -> FairAdmitOutcome {
            self.admits.lock().unwrap().push((keyspace_id, task_type));
            FairAdmitOutcome::Bypassed
        }
    }

    struct TestFairCpuPermit {
        consumed_cpu_us: Arc<AtomicU64>,
        action: FairCpuBudgetAction,
    }

    impl FairCpuPermit for TestFairCpuPermit {
        fn consume(&mut self, cpu_delta_us: u64) -> FairCpuBudgetAction {
            self.consumed_cpu_us
                .fetch_add(cpu_delta_us, Ordering::SeqCst);
            self.action
        }
    }

    struct TestChargingAdmissionController {
        first_dispatch_cpu_us: Arc<AtomicU64>,
        admission_count: AtomicUsize,
    }

    impl FairQueueAdmissionController for TestChargingAdmissionController {
        fn precheck(&self) -> FairQueueAdmissionResult {
            FairQueueAdmissionResult::Ready
        }

        fn admit(
            &self,
            _keyspace_id: u32,
            _sql_class_id: u32,
            _sql_digest: Option<[u8; 32]>,
            _task_type: u8,
            _deadline: Option<StdInstant>,
        ) -> FairAdmitOutcome {
            let consumed_cpu_us = if self.admission_count.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first_dispatch_cpu_us.clone()
            } else {
                Arc::new(AtomicU64::new(0))
            };
            FairAdmitOutcome::Admitted(Box::new(TestFairCpuPermit {
                consumed_cpu_us,
                action: FairCpuBudgetAction::Continue,
            }))
        }
    }

    fn burn_thread_cpu(duration: Duration) {
        let timer = ThreadTime::now();
        while timer.elapsed() < duration {
            std::hint::black_box(());
        }
    }

    #[test]
    fn test_fair_cpu_checkpoint_is_rate_limited() {
        let mut dispatch = FairCpuDispatch::new();
        let dispatch_started_at = dispatch.last_checkpoint_at;

        burn_thread_cpu(Duration::from_micros(100));
        assert_eq!(
            dispatch.take_cpu_delta_us_if_due(
                dispatch_started_at + FAIR_CPU_CHECKPOINT_MIN_INTERVAL - Duration::from_nanos(1)
            ),
            None
        );

        let cpu_delta_us = dispatch
            .take_cpu_delta_us_if_due(dispatch_started_at + FAIR_CPU_CHECKPOINT_MIN_INTERVAL)
            .expect("checkpoint should be due");
        assert!(cpu_delta_us > 0);

        burn_thread_cpu(Duration::from_micros(100));
        assert_eq!(
            dispatch
                .take_cpu_delta_us_if_due(dispatch_started_at + FAIR_CPU_CHECKPOINT_MIN_INTERVAL),
            None
        );
    }

    #[test]
    fn test_fair_cpu_guard_charges_short_dispatch_tail() {
        clear_stale_fair_cpu_permit();
        assert!(!is_fair_cpu_dispatch_active());
        let consumed_cpu_us = Arc::new(AtomicU64::new(0));
        install_fair_cpu_permit(Box::new(TestFairCpuPermit {
            consumed_cpu_us: consumed_cpu_us.clone(),
            action: FairCpuBudgetAction::Continue,
        }));
        let guard = FairCpuGuard::new();
        assert!(is_fair_cpu_dispatch_active());

        burn_thread_cpu(Duration::from_micros(100));
        drop(guard);
        assert!(consumed_cpu_us.load(Ordering::SeqCst) > 0);
        assert!(!has_fair_cpu_permit());
        assert!(!is_fair_cpu_dispatch_active());
        assert!(FAIR_CPU_DISPATCH.with(|slot| slot.borrow().is_none()));
    }

    #[test]
    fn test_sql_class_cpu_checkpoint_and_tail_do_not_charge_twice() {
        clear_stale_fair_cpu_permit();
        let consumed_cpu_us = Arc::new(AtomicU64::new(0));
        install_fair_cpu_permit(Box::new(TestFairCpuPermit {
            consumed_cpu_us: consumed_cpu_us.clone(),
            action: FairCpuBudgetAction::Continue,
        }));
        let guard = FairCpuGuard::new();

        // Cross the checkpoint interval using measured CPU, so no wall-clock
        // sleep or assumption about the thread's scheduling is needed.
        burn_thread_cpu(Duration::from_millis(2));
        assert_eq!(
            fair_cpu_checkpoint(&mut LazyInstant::default()),
            FairCpuBudgetAction::Continue,
        );
        let checkpoint_cpu_us = consumed_cpu_us.load(Ordering::SeqCst);
        assert!(checkpoint_cpu_us > 0);
        assert_eq!(
            checkpoint_cpu_us,
            FAIR_CPU_DISPATCH.with(|slot| slot.borrow().as_ref().unwrap().consumed_cpu_us),
        );

        // Tail settlement must add only the CPU since that checkpoint. Compare
        // against the dispatch's exact sample instead of a timing tolerance.
        burn_thread_cpu(Duration::from_micros(100));
        settle_fair_cpu_tail();
        let total_cpu_us =
            FAIR_CPU_DISPATCH.with(|slot| slot.borrow().as_ref().unwrap().consumed_cpu_us);
        assert!(total_cpu_us > checkpoint_cpu_us);
        assert_eq!(consumed_cpu_us.load(Ordering::SeqCst), total_cpu_us);

        drop(guard);
        assert!(!has_fair_cpu_permit());
        assert!(!is_fair_cpu_dispatch_active());
    }

    #[test]
    fn test_wall_reschedule_reconciles_dispatch_cpu() {
        let first_dispatch_cpu_us = Arc::new(AtomicU64::new(0));
        let controller = Arc::new(TestChargingAdmissionController {
            first_dispatch_cpu_us: first_dispatch_cpu_us.clone(),
            admission_count: AtomicUsize::new(0),
        });
        let (start_tx, start_rx) = crate::mpsc::bounded(1);
        let mut builder = YatpPoolBuilder::new(DefaultTicker);
        builder
            .name_prefix("test-wall-reschedule-tail-charge")
            .thread_count(1, 1, 1)
            // Queue both tasks before the worker starts polling. Blocking in
            // precheck can hold YATP's parking lock and deadlock pool.spawn.
            .after_start(move || start_rx.recv_timeout(Duration::from_secs(5)).unwrap());
        let (pool, _queue) = builder.build_keyspace_fair_pool(Some(controller));
        let (tx, rx) = mpsc::channel();

        let resumed_after_reschedule = Arc::new(AtomicBool::new(false));
        let target_resumed = resumed_after_reschedule.clone();
        let inner = async move {
            burn_thread_cpu(Duration::from_millis(1));
            let mut now = crate::time::LazyInstant::default();
            assert!(
                crate::task_reschedule::reschedule_if_time_slice_exhausted(&mut now).await,
                "the synthetic poll start should request wall rescheduling"
            );
            target_resumed.store(true, Ordering::SeqCst);
            tx.send(()).unwrap();
        };
        let mut inner = Box::pin(inner);
        let mut poll_count = 0;
        let future = std::future::poll_fn(move |cx| {
            let poll_started_at = if poll_count == 0 {
                StdInstant::now()
                    .checked_sub(Duration::from_millis(4))
                    .unwrap()
            } else {
                StdInstant::now()
            };
            poll_count += 1;
            let _context = crate::task_reschedule::PollRescheduleContextGuard::new(
                poll_started_at,
                Duration::from_micros(crate::task_reschedule::DEFAULT_MAX_TIME_SLICE_US),
            );
            std::future::Future::poll(inner.as_mut(), cx)
        });
        let mut extras = Extras::new_multilevel(1, None);
        set_task_meta(
            &mut extras,
            &TaskMetadata {
                keyspace_id: 42,
                sql_class_id: 0,
                sql_digest: None,
                fair_cpu_admission: Some(FairCpuAdmissionMetadata {
                    task_type: 7,
                    deadline: None,
                }),
            },
        );
        pool.spawn(TaskCell::new(future, extras));

        // Keep another task ready so `reschedule` really returns the target to
        // the scheduler instead of being repolled inside the same dispatch.
        let (competitor_tx, competitor_rx) = mpsc::channel();
        let mut competitor_extras = Extras::new_multilevel(2, None);
        set_task_meta(
            &mut competitor_extras,
            &TaskMetadata {
                keyspace_id: 42,
                sql_class_id: 0,
                sql_digest: None,
                fair_cpu_admission: None,
            },
        );
        pool.spawn(TaskCell::new(
            async move {
                competitor_tx
                    .send(resumed_after_reschedule.load(Ordering::SeqCst))
                    .unwrap();
            },
            competitor_extras,
        ));
        start_tx.send(()).unwrap();

        assert!(
            !competitor_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            "the ready competitor must run before the target resumes"
        );
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(pool);
        assert!(
            first_dispatch_cpu_us.load(Ordering::SeqCst) > 0,
            "the dispatch ended by wall rescheduling must reconcile its CPU"
        );
    }

    #[test]
    fn test_fair_cpu_checkpoint_propagates_yield_action() {
        clear_stale_fair_cpu_permit();
        install_fair_cpu_permit(Box::new(TestFairCpuPermit {
            consumed_cpu_us: Arc::new(AtomicU64::new(0)),
            action: FairCpuBudgetAction::YieldToScheduler,
        }));
        let guard = FairCpuGuard::new();
        FAIR_CPU_DISPATCH.with(|slot| {
            slot.borrow_mut()
                .as_mut()
                .expect("fair CPU dispatch should be active")
                .last_checkpoint_at = StdInstant::now()
                .checked_sub(FAIR_CPU_CHECKPOINT_MIN_INTERVAL)
                .unwrap();
        });

        burn_thread_cpu(Duration::from_micros(100));
        let mut now = LazyInstant::default();
        assert_eq!(
            fair_cpu_checkpoint(&mut now),
            FairCpuBudgetAction::YieldToScheduler
        );
        drop(guard);
    }

    impl YatpTaskQueue<TaskCell> for TestMultiLevelTaskQueue {
        fn push(&self, task_cell: TaskCell) {
            self.inner.push(KeyspaceFairTaskCell::new(task_cell, 0));
        }

        fn pop(&self) -> PopResult<TaskCell> {
            match self.inner.pop() {
                Some(task_cell) => PopResult::Ready(queue::Pop {
                    task_cell: task_cell.into_task_cell(),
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
        inner: Arc<KeyspaceInnerQueue>,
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
        let inner = Arc::new(KeyspaceInnerQueue::new_with_config(
            no_keyspace_inner_metrics(),
            new_test_fair_queue_popped_task_count(),
            KeyspaceQueuePolicy::default(),
            false,
            level_time_threshold,
            None,
        ));

        record_running_time_with_yatp_runner(inner.clone(), &name, TASK_ID, RUNNING_TIME);
        inner.push(new_test_keyspace_fair_task(TASK_ID, None));

        assert_inner_queue_task_level(&inner, expected_level);
        assert_eq!(pop_inner_queue_task_id(&inner), TASK_ID);
    }

    #[test]
    fn test_task_keyspace_id_metadata_roundtrip() {
        let mut extras = Extras::new_multilevel(1, None);

        set_task_meta(
            &mut extras,
            &TaskMetadata {
                keyspace_id: 42,
                sql_class_id: 0,
                sql_digest: None,
                fair_cpu_admission: None,
            },
        );

        assert_eq!(extras.metadata(), 42u32.to_be_bytes());
        assert_eq!(task_keyspace_id_from_metadata(extras.metadata()), 42);

        let deadline = StdInstant::now() + Duration::from_secs(5);
        set_task_meta(
            &mut extras,
            &TaskMetadata {
                keyspace_id: 44,
                sql_class_id: 0,
                sql_digest: None,
                fair_cpu_admission: Some(FairCpuAdmissionMetadata {
                    task_type: 7,
                    deadline: Some(deadline),
                }),
            },
        );

        assert_eq!(task_keyspace_id_from_metadata(extras.metadata()), 44);
        let metadata = task_metadata_from_metadata(extras.metadata());
        assert_eq!(metadata.keyspace_id, 44);
        assert_eq!(
            metadata.fair_cpu_admission,
            Some(FairCpuAdmissionMetadata {
                task_type: 7,
                deadline: Some(deadline),
            })
        );

        set_task_meta(
            &mut extras,
            &TaskMetadata {
                keyspace_id: 45,
                sql_class_id: 0,
                sql_digest: None,
                fair_cpu_admission: Some(FairCpuAdmissionMetadata {
                    task_type: 8,
                    deadline: None,
                }),
            },
        );

        let metadata = task_metadata_from_metadata(extras.metadata());
        assert_eq!(metadata.keyspace_id, 45);
        assert_eq!(
            metadata.fair_cpu_admission,
            Some(FairCpuAdmissionMetadata {
                task_type: 8,
                deadline: None,
            })
        );
    }

    #[test]
    fn test_sql_class_metadata_roundtrip_preserves_legacy_default() {
        let mut extras = Extras::new_multilevel(1, None);
        for admission in [
            None,
            Some(FairCpuAdmissionMetadata {
                task_type: 1,
                deadline: Some(StdInstant::now() + Duration::from_secs(5)),
            }),
        ] {
            let expected = TaskMetadata {
                keyspace_id: 42,
                sql_class_id: 9,
                sql_digest: None,
                fair_cpu_admission: admission,
            };
            set_task_meta(&mut extras, &expected);
            assert_eq!(task_metadata_from_metadata(extras.metadata()), expected);
        }

        let legacy = &extras.metadata()[..TASK_METADATA_WITH_FAIR_CPU_ADMISSION_LEN];
        let metadata = task_metadata_from_metadata(legacy);
        assert_eq!(metadata.keyspace_id, 42);
        assert_eq!(metadata.sql_class_id, 0);
        assert_eq!(metadata.sql_digest, None);
        assert!(metadata.fair_cpu_admission.is_some());
    }

    #[test]
    fn test_sql_class_digest_metadata_roundtrip_with_and_without_admission() {
        let mut extras = Extras::new_multilevel(1, None);
        for sql_class_id in [0, 7] {
            for fair_cpu_admission in [
                None,
                class_admission(None),
                class_admission(Some(StdInstant::now() + Duration::from_secs(5))),
            ] {
                let metadata = TaskMetadata {
                    keyspace_id: 42,
                    sql_class_id,
                    sql_digest: Some([0xab; 32]),
                    fair_cpu_admission,
                };
                set_task_meta(&mut extras, &metadata);
                assert_eq!(task_metadata_from_metadata(extras.metadata()), metadata);
                let legacy_len = if fair_cpu_admission.is_some() {
                    TASK_METADATA_WITH_SQL_CLASS_ADMISSION_LEN
                } else {
                    TASK_METADATA_WITH_SQL_CLASS_LEN
                };
                let legacy = task_metadata_from_metadata(&extras.metadata()[..legacy_len]);
                assert_eq!(legacy.sql_digest, None);
                assert_eq!(legacy.sql_class_id, sql_class_id);
                assert_eq!(legacy.fair_cpu_admission, fair_cpu_admission);
            }
        }
    }

    #[derive(Default)]
    struct TestClassAdmissionController {
        global_retry_at: Mutex<Option<StdInstant>>,
        blocked: Mutex<HashMap<(u32, u32), StdInstant>>,
        limited_digests: Mutex<HashMap<u32, [u8; 32]>>,
        digest_retry_at: Mutex<Option<StdInstant>>,
        admits: Mutex<Vec<(u32, u32)>>,
        admitted_digests: Mutex<Vec<Option<[u8; 32]>>>,
    }

    impl FairQueueAdmissionController for TestClassAdmissionController {
        fn has_class_limits(&self, keyspace_id: u32) -> bool {
            matches!(keyspace_id, 1 | 2)
        }

        fn precheck(&self) -> FairQueueAdmissionResult {
            match *self.global_retry_at.lock().unwrap() {
                Some(retry_at) => FairQueueAdmissionResult::Pending { retry_at },
                None => FairQueueAdmissionResult::Ready,
            }
        }

        fn limited_sql_digest(&self, keyspace_id: u32) -> Option<[u8; 32]> {
            self.limited_digests
                .lock()
                .unwrap()
                .get(&keyspace_id)
                .copied()
        }

        fn precheck_class(
            &self,
            keyspace_id: u32,
            sql_class_id: u32,
            sql_digest: Option<[u8; 32]>,
        ) -> FairQueueAdmissionResult {
            if sql_digest.is_some() && sql_digest == self.limited_sql_digest(keyspace_id) {
                if let Some(retry_at) = *self.digest_retry_at.lock().unwrap() {
                    return FairQueueAdmissionResult::Pending { retry_at };
                }
            }
            match self
                .blocked
                .lock()
                .unwrap()
                .get(&(keyspace_id, sql_class_id))
            {
                Some(retry_at) => FairQueueAdmissionResult::Pending {
                    retry_at: *retry_at,
                },
                None => FairQueueAdmissionResult::Ready,
            }
        }

        fn admit(
            &self,
            keyspace_id: u32,
            sql_class_id: u32,
            sql_digest: Option<[u8; 32]>,
            _task_type: u8,
            _deadline: Option<StdInstant>,
        ) -> FairAdmitOutcome {
            self.admits
                .lock()
                .unwrap()
                .push((keyspace_id, sql_class_id));
            self.admitted_digests.lock().unwrap().push(sql_digest);
            FairAdmitOutcome::Bypassed
        }
    }

    fn new_class_task(
        task_id: u64,
        keyspace_id: u32,
        sql_class_id: u32,
        admission: Option<FairCpuAdmissionMetadata>,
    ) -> TaskCell {
        new_class_task_with_fixed_level(task_id, keyspace_id, sql_class_id, admission, None)
    }

    fn new_class_task_with_fixed_level(
        task_id: u64,
        keyspace_id: u32,
        sql_class_id: u32,
        admission: Option<FairCpuAdmissionMetadata>,
        fixed_level: Option<u8>,
    ) -> TaskCell {
        let mut extras = Extras::new_multilevel(task_id, fixed_level);
        set_task_meta(
            &mut extras,
            &TaskMetadata {
                keyspace_id,
                sql_class_id,
                sql_digest: None,
                fair_cpu_admission: admission,
            },
        );
        TaskCell::new(std::future::pending(), extras)
    }

    fn class_admission(deadline: Option<StdInstant>) -> Option<FairCpuAdmissionMetadata> {
        Some(FairCpuAdmissionMetadata {
            task_type: 1,
            deadline,
        })
    }

    fn new_digest_task(
        task_id: u64,
        keyspace_id: u32,
        sql_class_id: u32,
        sql_digest: Option<[u8; 32]>,
        deadline: Option<StdInstant>,
    ) -> TaskCell {
        let mut task = new_class_task_with_fixed_level(
            task_id,
            keyspace_id,
            sql_class_id,
            class_admission(deadline),
            Some(0),
        );
        let mut metadata = task_metadata(&mut task);
        metadata.sql_digest = sql_digest;
        set_task_meta(task.mut_extras(), &metadata);
        task
    }

    #[test]
    fn test_sql_class_dynamic_digest_activation_covers_queued_tasks() {
        for policy in [KeyspaceQueuePolicy::Fifo, KeyspaceQueuePolicy::Multilevel] {
            let controller = Arc::new(TestClassAdmissionController::default());
            let retry_at = StdInstant::now() + Duration::from_secs(60);
            *controller.digest_retry_at.lock().unwrap() = Some(retry_at);
            controller.blocked.lock().unwrap().insert((1, 8), retry_at);
            let queue = YatpKeyspaceFairQueue::new(None, Some(controller.clone()), policy);
            // Capture stable identities before dynamic accounting activates.
            for (task_id, keyspace, class, digest) in [
                (1, 1, 7, Some([1; 32])),
                (2, 1, 7, Some([2; 32])),
                (3, 1, 7, None),
                (4, 1, 8, Some([1; 32])),
                (5, 2, 7, Some([1; 32])),
                (6, 1, 8, Some([2; 32])),
            ] {
                queue.push(new_digest_task(task_id, keyspace, class, digest, None));
            }
            queue.get_fairness_recorder().increase_vt(2, 10);
            controller
                .limited_digests
                .lock()
                .unwrap()
                .insert(1, [1; 32]);

            assert_eq!(pop_task_id(&queue), 2);
            assert_eq!(pop_task_id(&queue), 3);
            assert_eq!(pop_task_id(&queue), 5);
            assert_eq!(
                controller.admitted_digests.lock().unwrap().as_slice(),
                &[Some([2; 32]), None, Some([1; 32])]
            );
            assert!(
                matches!(queue.pop(), PopResult::Pending { retry_at: actual } if actual == retry_at)
            );
            assert_eq!(queue.inner.len(), 3);

            // An unrelated static class cap remains effective in the default
            // partition. Removing it releases only its non-target request.
            controller.blocked.lock().unwrap().clear();
            assert_eq!(pop_task_id(&queue), 6);
            assert!(matches!(queue.pop(), PopResult::Pending { .. }));
            assert_eq!(queue.inner.len(), 2);
            queue.drain();
        }
    }

    #[test]
    fn test_sql_class_dynamic_digest_switch_and_removal_preserve_fifo() {
        for policy in [KeyspaceQueuePolicy::Fifo, KeyspaceQueuePolicy::Multilevel] {
            let controller = Arc::new(TestClassAdmissionController::default());
            *controller.digest_retry_at.lock().unwrap() =
                Some(StdInstant::now() + Duration::from_secs(60));
            controller
                .limited_digests
                .lock()
                .unwrap()
                .insert(1, [1; 32]);
            let queue = YatpKeyspaceFairQueue::new(None, Some(controller.clone()), policy);
            for (task_id, digest) in [
                (1, Some([1; 32])),
                (2, Some([2; 32])),
                (3, Some([1; 32])),
                (4, Some([2; 32])),
                (5, Some([3; 32])),
                (6, None),
            ] {
                queue.push(new_digest_task(task_id, 1, 0, digest, None));
            }
            assert_eq!(pop_task_id(&queue), 2);
            controller
                .limited_digests
                .lock()
                .unwrap()
                .insert(1, [2; 32]);
            assert_eq!(pop_task_id(&queue), 1);
            controller.limited_digests.lock().unwrap().clear();
            for expected in 3..=6 {
                assert_eq!(pop_task_id(&queue), expected);
            }
            assert!(queue.pop().is_empty());
        }
    }

    #[test]
    fn test_sql_class_dynamic_digest_repartition_preserves_deadline_cleanup() {
        let controller = Arc::new(TestClassAdmissionController::default());
        let now = StdInstant::now();
        let deadline = now + Duration::from_secs(5);
        *controller.digest_retry_at.lock().unwrap() = Some(now + Duration::from_secs(60));
        let queue =
            YatpKeyspaceFairQueue::new(None, Some(controller.clone()), KeyspaceQueuePolicy::Fifo);
        for (task_id, digest, deadline) in [
            (1, Some([1; 32]), None),
            (2, Some([2; 32]), None),
            (3, Some([1; 32]), Some(now)),
            (4, Some([1; 32]), Some(deadline)),
            (5, Some([1; 32]), Some(now)),
        ] {
            queue.push(new_digest_task(task_id, 1, 7, digest, deadline));
        }
        controller
            .limited_digests
            .lock()
            .unwrap()
            .insert(1, [1; 32]);
        for expected in [2, 3, 5] {
            assert_eq!(pop_task_id(&queue), expected);
        }
        assert!(matches!(queue.pop(), PopResult::Pending { retry_at } if retry_at == deadline));
        controller
            .limited_digests
            .lock()
            .unwrap()
            .insert(1, [2; 32]);
        assert_eq!(pop_task_id(&queue), 1);
        assert_eq!(pop_task_id(&queue), 4);
        assert!(queue.pop().is_empty());
    }

    #[test]
    fn test_sql_class_dynamic_digest_queue_count_is_independent_of_fingerprint_count() {
        let queue = SqlClassTaskQueues::default();
        for id in 0..256_u32 {
            let mut digest = [0; 32];
            digest[..4].copy_from_slice(&id.to_be_bytes());
            queue.push(KeyspaceFairTaskCell::new(
                new_digest_task(u64::from(id), 1, 0, Some(digest), None),
                0,
            ));
        }
        let mut state = queue.state.lock();
        assert_eq!(state.classes.len(), 1);
        for id in 0..256_u32 {
            let mut digest = [0; 32];
            digest[..4].copy_from_slice(&id.to_be_bytes());
            state.update_limited_sql_digest(Some(digest));
            assert_eq!(state.classes.len(), 2);
            assert_eq!(
                state
                    .classes
                    .values()
                    .map(|class| class.tasks.len())
                    .sum::<usize>(),
                256
            );
        }
        state.update_limited_sql_digest(None);
        assert_eq!(state.classes.len(), 1);
        assert_eq!(state.classes.values().next().unwrap().tasks.len(), 256);
    }

    #[test]
    fn test_unconfigured_keyspace_keeps_fifo_without_class_admission() {
        let controller = Arc::new(TestClassAdmissionController::default());
        controller
            .blocked
            .lock()
            .unwrap()
            .insert((3, 7), StdInstant::now() + Duration::from_secs(60));
        let queue = YatpKeyspaceFairQueue::new(None, Some(controller), KeyspaceQueuePolicy::Fifo);
        queue.push(new_class_task(1, 3, 7, class_admission(None)));
        queue.push(new_class_task(2, 3, 8, class_admission(None)));
        assert_eq!(pop_task_id(&queue), 1);
        assert_eq!(pop_task_id(&queue), 2);
        assert!(queue.pop().is_empty());
    }

    #[test]
    fn test_exhausted_sql_class_preserves_sibling_and_keyspace_progress() {
        for policy in [KeyspaceQueuePolicy::Fifo, KeyspaceQueuePolicy::Multilevel] {
            let controller = Arc::new(TestClassAdmissionController::default());
            let retry_at = StdInstant::now() + Duration::from_secs(10);
            controller.blocked.lock().unwrap().insert((1, 7), retry_at);
            let queue = YatpKeyspaceFairQueue::new(None, Some(controller.clone()), policy);

            queue.push(new_class_task(1, 1, 7, class_admission(None)));
            queue.push(new_class_task(2, 1, 8, class_admission(None)));
            queue.push(new_class_task(3, 2, 7, class_admission(None)));
            queue.get_fairness_recorder().increase_vt(2, 10);

            assert_eq!(pop_task_id(&queue), 2);
            assert_eq!(pop_task_id(&queue), 3);
            assert_eq!(queue.inner.len(), 1);
            assert!(
                matches!(queue.pop(), PopResult::Pending { retry_at: actual } if actual == retry_at)
            );
            assert_eq!(
                controller.admits.lock().unwrap().as_slice(),
                &[(1, 8), (2, 7)]
            );

            controller.blocked.lock().unwrap().clear();
            assert_eq!(pop_task_id(&queue), 1);
            assert!(queue.pop().is_empty());
        }
    }

    #[test]
    fn test_exhausted_sql_class_does_not_block_other_priority_levels() {
        let controller = Arc::new(TestClassAdmissionController::default());
        let retry_at = StdInstant::now() + Duration::from_secs(60);
        controller.blocked.lock().unwrap().insert((1, 7), retry_at);
        let queue = YatpKeyspaceFairQueue::new(
            None,
            Some(controller.clone()),
            KeyspaceQueuePolicy::Multilevel,
        );

        // The exhausted class occupies both priority levels. The low-priority
        // sibling must run regardless of the randomly preferred initial level.
        for (task_id, class_id, level) in [(1, 7, 0), (2, 7, 2), (3, 8, 2)] {
            queue.push(new_class_task_with_fixed_level(
                task_id,
                1,
                class_id,
                class_admission(None),
                Some(level),
            ));
        }
        assert_eq!(pop_task_id(&queue), 3);
        assert_eq!(queue.inner.len(), 2);
        assert!(
            matches!(queue.pop(), PopResult::Pending { retry_at: actual } if actual == retry_at)
        );

        controller.blocked.lock().unwrap().clear();
        let mut remaining = [pop_task_id(&queue), pop_task_id(&queue)];
        remaining.sort_unstable();
        assert_eq!(remaining, [1, 2]);
        assert!(queue.pop().is_empty());
    }

    #[test]
    fn test_sql_classes_preserve_fifo_and_do_not_add_outer_fair_shares() {
        let queue = YatpKeyspaceFairQueue::new(
            None,
            Some(Arc::new(TestClassAdmissionController::default())),
            KeyspaceQueuePolicy::Fifo,
        );
        for (task_id, class_id) in [(1, 7), (2, 8), (3, 7), (4, 0)] {
            queue.push(new_class_task(task_id, 1, class_id, class_admission(None)));
        }
        queue.push(new_class_task(5, 2, 0, None));
        assert_eq!(queue.inner.group_count(), 2);
        queue.get_fairness_recorder().increase_vt(1, 10);
        assert_eq!(pop_task_id(&queue), 5);
        for expected in 1..=4 {
            assert_eq!(pop_task_id(&queue), expected);
        }
    }

    #[test]
    fn test_sql_class_pending_returns_earliest_bucket_or_request_deadline() {
        let controller = Arc::new(TestClassAdmissionController::default());
        let now = StdInstant::now();
        let first_refill = now + Duration::from_secs(20);
        let second_refill = now + Duration::from_secs(10);
        controller
            .blocked
            .lock()
            .unwrap()
            .extend([((1, 7), first_refill), ((2, 8), second_refill)]);
        let queue = YatpKeyspaceFairQueue::new(None, Some(controller), KeyspaceQueuePolicy::Fifo);
        queue.push(new_class_task(1, 1, 7, class_admission(None)));
        queue.push(new_class_task(2, 2, 8, class_admission(None)));
        assert!(
            matches!(queue.pop(), PopResult::Pending { retry_at } if retry_at == second_refill)
        );

        let deadline = now + Duration::from_secs(5);
        queue.push(new_class_task(3, 1, 7, class_admission(Some(deadline))));
        assert!(matches!(queue.pop(), PopResult::Pending { retry_at } if retry_at == deadline));
        assert_eq!(queue.inner.len(), 3);
        queue.drain();
        assert_eq!(queue.inner.len(), 0);
        assert!(queue.pop().is_empty());
    }

    #[test]
    fn test_sql_class_deadline_cleanup_bypasses_global_parent_and_child_gates() {
        for policy in [KeyspaceQueuePolicy::Fifo, KeyspaceQueuePolicy::Multilevel] {
            let controller = Arc::new(TestClassAdmissionController::default());
            let now = StdInstant::now();
            let global_retry_at = now + Duration::from_secs(60);
            let deadline = now + Duration::from_secs(5);
            *controller.global_retry_at.lock().unwrap() = Some(global_retry_at);
            controller
                .blocked
                .lock()
                .unwrap()
                .extend([((1, 0), global_retry_at), ((1, 7), global_retry_at)]);
            let queue = YatpKeyspaceFairQueue::new(None, Some(controller.clone()), policy);

            // An expired request behind its blocked class head must be picked
            // even when the parent and the node-global gate also have no CPU.
            queue.push(new_class_task_with_fixed_level(
                1,
                1,
                7,
                class_admission(None),
                Some(0),
            ));
            queue.push(new_class_task_with_fixed_level(
                2,
                1,
                7,
                class_admission(Some(now)),
                Some(0),
            ));
            queue.push(new_class_task_with_fixed_level(
                3,
                1,
                7,
                class_admission(Some(deadline)),
                Some(2),
            ));
            queue.push(new_class_task(4, 1, 0, class_admission(None)));
            queue.push(new_class_task(5, 2, 0, class_admission(None)));
            queue.push(new_class_task(6, 1, 0, None));
            queue.push(new_class_task(7, 3, 0, class_admission(Some(now))));

            assert_eq!(pop_task_id(&queue), 2);
            // The lower priority deadline must wake the scheduler before the
            // global refill. No sibling, ungated, or legacy task may escape it.
            assert!(matches!(queue.pop(), PopResult::Pending { retry_at } if retry_at == deadline));
            assert_eq!(controller.admits.lock().unwrap().as_slice(), &[(1, 7)]);
            assert_eq!(queue.inner.len(), 6);
            queue.drain();
            assert!(queue.pop().is_empty());
        }
    }

    #[test]
    fn test_sql_class_global_gate_keeps_legacy_pending_fast_path() {
        let controller = Arc::new(TestClassAdmissionController::default());
        let retry_at = StdInstant::now() + Duration::from_secs(60);
        *controller.global_retry_at.lock().unwrap() = Some(retry_at);
        let queue =
            YatpKeyspaceFairQueue::new(None, Some(controller.clone()), KeyspaceQueuePolicy::Fifo);
        queue.push(new_class_task(
            1,
            3,
            0,
            class_admission(Some(StdInstant::now())),
        ));

        assert!(!queue.has_created_classified_group.load(Ordering::Acquire));
        assert!(
            matches!(queue.pop(), PopResult::Pending { retry_at: actual } if actual == retry_at)
        );
        assert!(controller.admits.lock().unwrap().is_empty());
        assert_eq!(queue.inner.len(), 1);
        queue.drain();
    }

    #[test]
    fn test_sql_class_limit_does_not_hide_ungated_or_expired_tasks() {
        for policy in [KeyspaceQueuePolicy::Fifo, KeyspaceQueuePolicy::Multilevel] {
            let controller = Arc::new(TestClassAdmissionController::default());
            let now = StdInstant::now();
            controller
                .blocked
                .lock()
                .unwrap()
                .insert((1, 0), now + Duration::from_secs(20));
            let queue = YatpKeyspaceFairQueue::new(None, Some(controller), policy);
            queue.push(new_class_task(1, 1, 0, class_admission(None)));
            queue.push(new_class_task(2, 1, 0, None));
            queue.push(new_class_task(3, 1, 0, class_admission(Some(now))));
            queue.push(new_class_task(4, 1, 0, class_admission(Some(now))));

            assert_eq!(pop_task_id(&queue), 2);
            assert_eq!(pop_task_id(&queue), 3);
            assert_eq!(pop_task_id(&queue), 4);
            assert_eq!(queue.inner.len(), 1);
            assert!(matches!(queue.pop(), PopResult::Pending { .. }));
            queue.drain();
            assert!(queue.pop().is_empty());
        }
    }

    #[test]
    fn test_sql_class_queue_concurrent_push_pop_preserves_blocked_tasks() {
        const PRODUCERS: u64 = 4;
        const TASKS_PER_PRODUCER: u64 = 64;
        let controller = Arc::new(TestClassAdmissionController::default());
        controller
            .blocked
            .lock()
            .unwrap()
            .insert((1, 7), StdInstant::now() + Duration::from_secs(60));
        let queue = Arc::new(YatpKeyspaceFairQueue::new(
            None,
            Some(controller.clone()),
            KeyspaceQueuePolicy::Fifo,
        ));
        let ready_count = Arc::new(AtomicU64::new(0));
        let popped = Arc::new(Mutex::new(Vec::new()));
        let mut threads = Vec::new();
        for producer in 0..PRODUCERS {
            let queue = queue.clone();
            threads.push(std::thread::spawn(move || {
                for index in 0..TASKS_PER_PRODUCER {
                    let task_id = producer * TASKS_PER_PRODUCER + index;
                    let class_id = if task_id.is_multiple_of(2) { 7 } else { 8 };
                    queue.push(new_class_task(task_id, 1, class_id, class_admission(None)));
                }
            }));
        }
        for _ in 0..4 {
            let queue = queue.clone();
            let ready_count = ready_count.clone();
            let popped = popped.clone();
            threads.push(std::thread::spawn(move || {
                let deadline = StdInstant::now() + Duration::from_secs(5);
                while ready_count.load(Ordering::Acquire) < PRODUCERS * TASKS_PER_PRODUCER / 2 {
                    assert!(
                        StdInstant::now() < deadline,
                        "ready class stopped making progress"
                    );
                    match queue.pop() {
                        PopResult::Ready(mut task) => {
                            let task_id = task.task_cell.mut_extras().task_id();
                            assert_eq!(task_id % 2, 1);
                            popped.lock().unwrap().push(task_id);
                            ready_count.fetch_add(1, Ordering::AcqRel);
                        }
                        PopResult::Empty | PopResult::Pending { .. } => std::thread::yield_now(),
                    }
                }
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(
            queue.inner.len(),
            (PRODUCERS * TASKS_PER_PRODUCER / 2) as usize
        );
        controller.blocked.lock().unwrap().clear();
        while !queue.inner.is_empty() {
            popped.lock().unwrap().push(pop_task_id(&queue));
        }
        let mut popped = popped.lock().unwrap();
        popped.sort_unstable();
        assert_eq!(
            *popped,
            (0..PRODUCERS * TASKS_PER_PRODUCER).collect::<Vec<_>>()
        );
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
        assert_eq!(
            task_keyspace_id_from_metadata(&[0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 0, 99]),
            DEFAULT_TASK_KEYSPACE_ID
        );
    }

    #[test]
    fn test_keyspace_fair_queue_routes_missing_metadata_to_default_keyspace() {
        let queue = YatpKeyspaceFairQueue::new(None, None, KeyspaceQueuePolicy::Multilevel);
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
        for policy in [KeyspaceQueuePolicy::Multilevel, KeyspaceQueuePolicy::Fifo] {
            let queue = YatpKeyspaceFairQueue::new(None, None, policy);
            let recorder = queue.get_fairness_recorder();

            queue.push(new_test_task(1, Some(1)));
            queue.push(new_test_task(2, Some(2)));
            recorder.increase_vt(1, 10);

            assert_eq!(pop_task_id(&queue), 2);
            assert_eq!(pop_task_id(&queue), 1);
            assert!(queue.pop().is_empty());
        }
    }

    #[test]
    fn test_keyspace_fair_queue_propagates_waited_slices_without_metrics() {
        const KEYSPACE_ID: u32 = 1;
        let queue = YatpKeyspaceFairQueue::new(None, None, KeyspaceQueuePolicy::Multilevel);

        queue.push(new_test_task(1, Some(KEYSPACE_ID)));
        queue.push(new_test_task(2, Some(KEYSPACE_ID)));
        queue.push(new_test_task(3, Some(KEYSPACE_ID)));

        assert_eq!(pop_fair_queue_waited_task_slices(&queue), Some(0));
        assert_eq!(pop_fair_queue_waited_task_slices(&queue), Some(1));
        assert_eq!(pop_fair_queue_waited_task_slices(&queue), Some(2));
        assert!(queue.pop().is_empty());
    }

    #[test]
    fn test_keyspace_fair_queue_selects_victim_after_concurrent_noisy_tasks_are_charged() {
        const NOISY_KEYSPACE_ID: u32 = 1;
        const VICTIM_KEYSPACE_ID: u32 = 2;
        const WORKER_COUNT: u64 = 8;
        const NOISY_TASK_CHARGE_US: u64 = 10;

        let queue = YatpKeyspaceFairQueue::new(None, None, KeyspaceQueuePolicy::Multilevel);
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
    fn test_keyspace_fair_queue_records_keyspace_metrics() {
        for policy in [KeyspaceQueuePolicy::Multilevel, KeyspaceQueuePolicy::Fifo] {
            assert_keyspace_fair_queue_records_keyspace_metrics(policy);
        }
    }

    fn assert_keyspace_fair_queue_records_keyspace_metrics(policy: KeyspaceQueuePolicy) {
        const POOL_NAME: &str = "test_keyspace_fair_queue_records_keyspace_metrics";
        const KEYSPACE_1: u32 = 11;
        const KEYSPACE_2: u32 = 22;

        let _mock_now = mock_now_coarse_secs(0);
        let queue_length = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_fair_queue_length",
                "test keyspace fair queue length",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let queue_task_slice_waits = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_fair_queue_task_slice_waits",
                "test keyspace fair queue task slice waits",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let task_dispatch_wait_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_fair_task_dispatch_wait_duration_seconds",
                "test keyspace dispatch wait duration",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let task_slice_schedule_interval = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_fair_queue_task_slice_schedule_interval_seconds",
                "test keyspace task slice schedule interval",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let task_slice_cpu_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_fair_queue_task_slice_cpu_duration_seconds",
                "test keyspace task cpu time",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let task_wall_time = prometheus::CounterVec::new(
            prometheus::Opts::new(
                "test_keyspace_fair_queue_task_wall_seconds_total",
                "test keyspace task wall time",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let group_count = IntGauge::new(
            "test_keyspace_fair_group_count",
            "test keyspace group count",
        )
        .unwrap();
        let histogram_resolve_count = Arc::new(AtomicUsize::new(0));
        let queue = YatpKeyspaceFairQueue::new(
            Some(new_test_keyspace_metrics(
                POOL_NAME,
                group_count.clone(),
                queue_length.clone(),
                queue_task_slice_waits.clone(),
                task_dispatch_wait_duration.clone(),
                task_slice_schedule_interval,
                task_slice_cpu_duration.clone(),
                task_wall_time.clone(),
                Some(histogram_resolve_count.clone()),
                None,
            )),
            None,
            policy,
        );
        let keyspace_1 = KEYSPACE_1.to_string();
        let keyspace_2 = KEYSPACE_2.to_string();
        let histogram_1 = queue_length.with_label_values(&[POOL_NAME, &keyspace_1]);
        let histogram_2 = queue_length.with_label_values(&[POOL_NAME, &keyspace_2]);
        let task_slice_waits_histogram_1 =
            queue_task_slice_waits.with_label_values(&[POOL_NAME, &keyspace_1]);
        let task_slice_waits_histogram_2 =
            queue_task_slice_waits.with_label_values(&[POOL_NAME, &keyspace_2]);
        let task_dispatch_wait_histogram_1 =
            task_dispatch_wait_duration.with_label_values(&[POOL_NAME, &keyspace_1]);
        let task_dispatch_wait_histogram_2 =
            task_dispatch_wait_duration.with_label_values(&[POOL_NAME, &keyspace_2]);

        assert_eq!(group_count.get(), 0);

        queue.push(new_test_task(1, Some(KEYSPACE_1)));
        queue.push(new_test_task(2, Some(KEYSPACE_1)));
        queue.push(new_test_task(3, Some(KEYSPACE_2)));

        assert_eq!(group_count.get(), 0);
        assert_eq!(histogram_1.get_sample_count(), 2);
        assert_eq!(histogram_1.get_sample_sum(), 1.0);
        assert_eq!(histogram_2.get_sample_count(), 1);
        assert_eq!(histogram_2.get_sample_sum(), 0.0);
        assert_eq!(histogram_resolve_count.load(Ordering::Relaxed), 2);

        set_mock_now_coarse_secs(
            YatpKeyspaceFairQueue::KEYSPACE_FAIR_MAINTENANCE_INTERVAL.as_secs(),
        );
        queue.push(new_test_task(4, Some(KEYSPACE_2)));
        queue.maintain_queue_if_needed();

        assert_eq!(group_count.get(), 2);
        assert_eq!(histogram_2.get_sample_count(), 2);
        assert_eq!(histogram_2.get_sample_sum(), 1.0);
        assert_eq!(histogram_resolve_count.load(Ordering::Relaxed), 2);

        for _ in 0..4 {
            pop_task_id(&queue);
        }
        assert_eq!(
            task_slice_waits_histogram_1.get_sample_count()
                + task_slice_waits_histogram_2.get_sample_count(),
            4
        );
        assert_eq!(
            task_slice_waits_histogram_1.get_sample_sum()
                + task_slice_waits_histogram_2.get_sample_sum(),
            6.0
        );
        assert_eq!(
            task_dispatch_wait_histogram_1.get_sample_count()
                + task_dispatch_wait_histogram_2.get_sample_count(),
            0
        );

        set_mock_now_coarse_secs(
            YatpKeyspaceFairQueue::MAX_KEYSPACE_INACTIVE_SECS
                + YatpKeyspaceFairQueue::KEYSPACE_FAIR_INACTIVE_CLEANUP_INTERVAL.as_secs()
                + 1,
        );
        queue.maintain_queue_if_needed();

        assert_eq!(group_count.get(), 0);

        queue.push(new_test_task(5, Some(KEYSPACE_1)));

        assert_eq!(histogram_1.get_sample_count(), 3);
        assert_eq!(histogram_1.get_sample_sum(), 1.0);
        assert_eq!(histogram_resolve_count.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_keyspace_metrics_removes_inactive_cached_metrics() {
        const POOL_NAME: &str = "test_keyspace_metrics_removes_inactive_cached_metrics";
        const KEYSPACE_ID: u32 = 42;

        let _mock_now = mock_now_coarse_secs(0);
        let queue_length = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_metrics_cleanup_queue_length",
                "test keyspace metrics cleanup queue length",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let queue_task_slice_waits = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_metrics_cleanup_task_slice_waits",
                "test keyspace metrics cleanup task slice waits",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let task_dispatch_wait_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_metrics_cleanup_task_slice_wait_duration_seconds",
                "test keyspace metrics cleanup dispatch wait duration",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let task_slice_schedule_interval = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_metrics_cleanup_task_slice_schedule_interval_seconds",
                "test keyspace task slice schedule interval",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let task_slice_cpu_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_metrics_cleanup_task_slice_cpu_duration_seconds",
                "test keyspace metrics cleanup task cpu time",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let task_wall_time = prometheus::CounterVec::new(
            prometheus::Opts::new(
                "test_keyspace_metrics_cleanup_task_wall_seconds_total",
                "test keyspace metrics cleanup task wall time",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let group_count = IntGauge::new(
            "test_keyspace_metrics_cleanup_group_count",
            "test keyspace metrics cleanup group count",
        )
        .unwrap();
        let metrics_resolve_count = Arc::new(AtomicUsize::new(0));
        let metrics_remove_count = Arc::new(AtomicUsize::new(0));
        let keyspace_metrics = new_test_keyspace_metrics(
            POOL_NAME,
            group_count,
            queue_length,
            queue_task_slice_waits,
            task_dispatch_wait_duration,
            task_slice_schedule_interval,
            task_slice_cpu_duration,
            task_wall_time,
            Some(metrics_resolve_count.clone()),
            Some(metrics_remove_count.clone()),
        );

        let metrics = keyspace_metrics.get_keyspace_metrics(KEYSPACE_ID);
        assert_eq!(metrics_resolve_count.load(Ordering::Relaxed), 1);
        assert_eq!(
            keyspace_metrics.clear_inactive_keyspace_metrics_if_needed(),
            0
        );

        set_mock_now_coarse_secs(
            KeyspaceMetrics::MAX_KEYSPACE_METRICS_INACTIVE_SECS
                + KeyspaceMetrics::KEYSPACE_METRICS_CLEANUP_INTERVAL.as_secs()
                + 1,
        );
        assert_eq!(
            keyspace_metrics.clear_inactive_keyspace_metrics_if_needed(),
            0
        );
        assert_eq!(metrics_remove_count.load(Ordering::Relaxed), 0);

        drop(metrics);
        assert_eq!(
            keyspace_metrics.clear_inactive_keyspace_metrics_if_needed(),
            0
        );

        set_mock_now_coarse_secs(
            KeyspaceMetrics::MAX_KEYSPACE_METRICS_INACTIVE_SECS
                + KeyspaceMetrics::KEYSPACE_METRICS_CLEANUP_INTERVAL.as_secs() * 2
                + 1,
        );
        assert_eq!(
            keyspace_metrics.clear_inactive_keyspace_metrics_if_needed(),
            1
        );
        assert_eq!(metrics_remove_count.load(Ordering::Relaxed), 1);

        let _metrics = keyspace_metrics.get_keyspace_metrics(KEYSPACE_ID);
        assert_eq!(metrics_resolve_count.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_keyspace_fair_pool_records_task_dispatch_wait_duration() {
        const POOL_NAME: &str = "test_keyspace_fair_pool_records_task_dispatch_wait_duration";
        const KEYSPACE_ID: u32 = 33;
        const TASK_COUNT: u64 = 3;

        let queue_length = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_fair_pool_queue_length",
                "test keyspace fair pool queue length",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let queue_task_slice_waits = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_fair_pool_queue_task_slice_waits",
                "test keyspace fair pool queue task slice waits",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let task_dispatch_wait_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_fair_pool_task_dispatch_wait_duration_seconds",
                "test keyspace fair pool dispatch wait duration",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let task_slice_schedule_interval = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_fair_pool_task_slice_schedule_interval_seconds",
                "test keyspace fair pool task slice schedule interval",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let task_slice_cpu_duration = HistogramVec::new(
            prometheus::HistogramOpts::new(
                "test_keyspace_fair_pool_task_slice_cpu_duration_seconds",
                "test keyspace fair pool task cpu time",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let task_wall_time = prometheus::CounterVec::new(
            prometheus::Opts::new(
                "test_keyspace_fair_pool_task_wall_seconds_total",
                "test keyspace fair pool task wall time",
            ),
            &["name", "keyspace_id"],
        )
        .unwrap();
        let group_count = IntGauge::new(
            "test_keyspace_fair_pool_group_count",
            "test keyspace fair pool group count",
        )
        .unwrap();
        let keyspace_metrics = new_test_keyspace_metrics(
            POOL_NAME,
            group_count,
            queue_length.clone(),
            queue_task_slice_waits.clone(),
            task_dispatch_wait_duration.clone(),
            task_slice_schedule_interval.clone(),
            task_slice_cpu_duration,
            task_wall_time,
            None,
            None,
        );
        let mut builder = YatpPoolBuilder::new(DefaultTicker);
        let (pool, _) = builder
            .name_prefix(POOL_NAME)
            .keyspace_metrics(Some(keyspace_metrics.clone()))
            .build_keyspace_fair_pool(None);
        let (tx, rx) = mpsc::channel();

        for task_id in 0..TASK_COUNT {
            let tx = tx.clone();
            let mut extras = Extras::new_multilevel(task_id, None);
            set_task_meta(
                &mut extras,
                &TaskMetadata {
                    keyspace_id: KEYSPACE_ID,
                    sql_class_id: 0,
                    sql_digest: None,
                    fair_cpu_admission: None,
                },
            );
            let mut observer =
                KeyspaceTaskObserver::new(keyspace_metrics.get_keyspace_metrics(KEYSPACE_ID));
            pool.spawn(TaskCell::new(
                futures::future::poll_fn(move |_| {
                    observer.on_poll_start();
                    observer.on_poll_end(Duration::ZERO, Duration::ZERO, true);
                    tx.send(()).unwrap();
                    std::task::Poll::Ready(())
                }),
                extras,
            ));
        }
        drop(tx);
        for _ in 0..TASK_COUNT {
            rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        drop(pool);

        let keyspace_id = KEYSPACE_ID.to_string();
        let task_slice_waits_histogram =
            queue_task_slice_waits.with_label_values(&[POOL_NAME, &keyspace_id]);
        let task_dispatch_wait_histogram =
            task_dispatch_wait_duration.with_label_values(&[POOL_NAME, &keyspace_id]);
        assert_eq!(task_slice_waits_histogram.get_sample_count(), TASK_COUNT);
        assert_eq!(task_dispatch_wait_histogram.get_sample_count(), TASK_COUNT);
        assert_eq!(
            task_slice_schedule_interval
                .with_label_values(&[POOL_NAME, &keyspace_id])
                .get_sample_count(),
            TASK_COUNT
        );
    }

    #[test]
    fn test_keyspace_fair_queue_admission_pending_does_not_pop() {
        let controller = Arc::new(TestAdmissionController::new());
        controller.set_pending(true);
        let queue = YatpKeyspaceFairQueue::new(
            None,
            Some(controller.clone()),
            KeyspaceQueuePolicy::Multilevel,
        );

        queue.push(new_test_task(1, Some(42)));

        match queue.pop() {
            PopResult::Pending { .. } => {}
            PopResult::Ready(_) => panic!("pending admission should not pop a task"),
            PopResult::Empty => panic!("queue should still have a pending task"),
        }
        assert_eq!(controller.precheck_count(), 1);
        assert!(controller.admits().is_empty());

        controller.set_pending(false);
        assert_eq!(pop_task_id(&queue), 1);
        assert_eq!(controller.precheck_count(), 2);
    }

    #[test]
    fn test_keyspace_fair_queue_empty_does_not_precheck_admission() {
        let controller = Arc::new(TestAdmissionController::new());
        controller.set_pending(true);
        let queue = YatpKeyspaceFairQueue::new(
            None,
            Some(controller.clone()),
            KeyspaceQueuePolicy::Multilevel,
        );

        match queue.pop() {
            PopResult::Empty => {}
            PopResult::Pending { .. } => panic!("empty queue should not wait for admission"),
            PopResult::Ready(_) => panic!("empty queue should not pop a task"),
        }
        assert_eq!(controller.precheck_count(), 0);

        queue.push(new_test_task(1, Some(42)));
        match queue.pop() {
            PopResult::Pending { .. } => {}
            PopResult::Ready(_) => panic!("pending admission should still gate a queued task"),
            PopResult::Empty => panic!("queue should have a gated task"),
        }
        assert_eq!(controller.precheck_count(), 1);
    }

    #[test]
    fn test_keyspace_fair_queue_admits_fair_cpu_marked_task() {
        let controller = Arc::new(TestAdmissionController::new());
        let queue = YatpKeyspaceFairQueue::new(
            None,
            Some(controller.clone()),
            KeyspaceQueuePolicy::Multilevel,
        );

        queue.push(new_test_task_with_fair_cpu_admission(1, 42, 7));

        assert_eq!(pop_task_id(&queue), 1);
        assert_eq!(controller.precheck_count(), 1);
        assert_eq!(controller.admits(), vec![(42, 7)]);
    }

    #[test]
    fn test_keyspace_fair_queue_does_not_admit_unmarked_task() {
        let controller = Arc::new(TestAdmissionController::new());
        let queue = YatpKeyspaceFairQueue::new(
            None,
            Some(controller.clone()),
            KeyspaceQueuePolicy::Multilevel,
        );

        queue.push(new_test_task(1, Some(42)));

        assert_eq!(pop_task_id(&queue), 1);
        assert_eq!(controller.precheck_count(), 1);
        assert!(controller.admits().is_empty());
    }

    #[test]
    fn test_fifo_inner_queue_preserves_enqueue_order_on_requeue() {
        let queue = KeyspaceInnerQueue::new_with_config(
            None,
            new_test_fair_queue_popped_task_count(),
            KeyspaceQueuePolicy::Fifo,
            false,
            [Duration::ZERO; 2],
            None,
        );
        // Mixed priorities and repeated query IDs must not reorder FIFO slices.
        for (task_id, level) in [(1, Some(2)), (2, Some(0)), (1, Some(1)), (3, None)] {
            queue.push(new_test_keyspace_fair_task_with_fixed_level(
                task_id, None, level,
            ));
        }
        assert_eq!(queue.len(), 4);
        let mut task = queue.pop().unwrap();
        assert_eq!(task.mut_extras().task_id(), 1);
        assert_eq!(queue.len(), 3);
        queue.push(task);
        assert_eq!(queue.len(), 4);
        for (index, expected_id) in [2, 1, 3, 1].iter().copied().enumerate() {
            assert_eq!(pop_inner_queue_task_id(&queue), expected_id);
            assert_eq!(queue.len(), 3 - index);
        }
        assert!(queue.pop().is_none());
    }

    #[test]
    fn test_fifo_inner_queue_does_not_demote_queries_after_execution() {
        let queue = Arc::new(KeyspaceInnerQueue::new_with_config(
            None,
            new_test_fair_queue_popped_task_count(),
            KeyspaceQueuePolicy::Fifo,
            false,
            [Duration::ZERO; 2],
            None,
        ));
        record_running_time_with_yatp_runner(
            queue.clone(),
            "test_fifo_query_history",
            1,
            Duration::ZERO,
        );
        queue.push(new_test_keyspace_fair_task(1, None));
        let mut task = queue.pop().unwrap();
        assert_eq!(task.mut_extras().current_level(), 0);
        // FIFO never attaches the shared query elapsed-time record.
        assert_eq!(task.mut_extras().running_time(), None);
    }

    #[test]
    fn test_multi_level_inner_queue_push_pop_updates_len() {
        let queue = new_test_inner_queue();

        assert_eq!(queue.len(), 0);

        queue.push(new_test_keyspace_fair_task(1, None));
        assert_eq!(queue.len(), 1);

        assert_eq!(pop_inner_queue_task_id(&queue), 1);
        assert_eq!(queue.len(), 0);
        assert!(queue.pop().is_none());
    }

    #[test]
    fn test_multi_level_inner_queue_pushes_task_to_fixed_level() {
        let queue = new_test_inner_queue();
        let fixed_level = (multilevel::LEVEL_NUM - 1) as u8;

        queue.push(new_test_keyspace_fair_task_with_fixed_level(
            1,
            None,
            Some(fixed_level),
        ));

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
        let queue = YatpKeyspaceFairQueue::new(None, None, KeyspaceQueuePolicy::Multilevel);

        queue.push(new_test_task(1, Some(1)));
        assert_eq!(pop_task_id(&queue), 1);
        assert_eq!(queue.inner.group_count(), 1);

        set_mock_now_coarse_secs(
            YatpKeyspaceFairQueue::KEYSPACE_FAIR_INACTIVE_CLEANUP_INTERVAL.as_secs() - 1,
        );
        queue.maintain_queue_if_needed();
        assert_eq!(queue.inner.group_count(), 1);
        assert_eq!(queue.last_inactive_cleanup_secs.load(Ordering::Relaxed), 0);

        set_mock_now_coarse_secs(YatpKeyspaceFairQueue::MAX_KEYSPACE_INACTIVE_SECS + 1);
        queue.maintain_queue_if_needed();
        assert_eq!(queue.inner.group_count(), 0);
        assert_eq!(
            queue.last_inactive_cleanup_secs.load(Ordering::Relaxed),
            YatpKeyspaceFairQueue::MAX_KEYSPACE_INACTIVE_SECS + 1
        );
    }

    #[test]
    fn test_keyspace_fair_queue_removes_only_after_idle_timeout_exceeded() {
        let _mock_now = mock_now_coarse_secs(0);
        let queue = YatpKeyspaceFairQueue::new(None, None, KeyspaceQueuePolicy::Multilevel);

        queue.push(new_test_task(1, Some(1)));
        assert_eq!(pop_task_id(&queue), 1);
        assert_eq!(queue.inner.group_count(), 1);

        set_mock_now_coarse_secs(YatpKeyspaceFairQueue::MAX_KEYSPACE_INACTIVE_SECS);
        queue.maintain_queue_if_needed();
        assert_eq!(queue.inner.group_count(), 1);

        set_mock_now_coarse_secs(YatpKeyspaceFairQueue::MAX_KEYSPACE_INACTIVE_SECS + 61);
        queue.maintain_queue_if_needed();
        assert_eq!(queue.inner.group_count(), 0);
        assert_eq!(
            queue.last_inactive_cleanup_secs.load(Ordering::Relaxed),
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
