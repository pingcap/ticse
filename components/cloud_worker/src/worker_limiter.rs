// Copyright 2024 PingCAP, Inc.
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
    error::Error,
    sync::{
        Arc, Condvar, Mutex, Once,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use dashmap::DashMap;
use kvengine::DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE;
use slog_global::warn;
use tikv_util::{
    config::{ReadableDuration, ReadableSize},
    defer,
    sys::SysQuota,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio_util::sync::CancellationToken;

use crate::metrics::{
    COPROCESSOR_CAPACITY, WORKER_LIMITER_REQUEST_WAIT_HISTOGRAM,
    WORKER_LIMITER_WAITING_REQUESTS_COUNTER_VEC,
};

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct CoprocessorLimiterConfig {
    /// Combined permit wait for single HTTP DAGs. Zero selects immediate
    /// admission.
    pub wait_timeout: ReadableDuration,
    pub global_concurrency_factor: f64,
    pub keyspace_concurrency_factor: f64,
    pub vector_index_concurrency_factor: f64,
}

impl Default for CoprocessorLimiterConfig {
    fn default() -> Self {
        Self {
            wait_timeout: ReadableDuration::millis(100),
            global_concurrency_factor: 96.0,
            keyspace_concurrency_factor: 32.0,
            vector_index_concurrency_factor: 1.0,
        }
    }
}

impl CoprocessorLimiterConfig {
    pub fn validate(&mut self) -> Result<(), Box<dyn Error>> {
        if !self.global_concurrency_factor.is_finite() || self.global_concurrency_factor <= 0.0 {
            return Err("global concurrency factor must be finite and greater than 0".into());
        }
        if !self.keyspace_concurrency_factor.is_finite() {
            return Err("keyspace concurrency factor must be finite".into());
        }
        if !self.vector_index_concurrency_factor.is_finite()
            || self.vector_index_concurrency_factor <= 0.0
        {
            return Err("vector index concurrency factor must be finite and greater than 0".into());
        }
        if self.global_concurrency_factor > 256.0 {
            return Err("global concurrency factor must be less than 256".into());
        }
        // An upgrade can land a new code default for keyspace that exceeds the
        // OPS-overridden global, or legacy config can still set keyspace <= 0.
        // Clamping instead of returning Err lets cop-worker keep starting; the
        // WARN log flags the cluster so OPS can set an explicit keyspace
        // override.
        if self.keyspace_concurrency_factor > self.global_concurrency_factor
            || self.keyspace_concurrency_factor <= 0.0
        {
            warn!(
                "keyspace_concurrency_factor is non-positive or exceeds global_concurrency_factor, clamping";
                "configured_keyspace" => self.keyspace_concurrency_factor,
                "global" => self.global_concurrency_factor,
            );
            self.keyspace_concurrency_factor = self.global_concurrency_factor;
        }
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct CompactionLimiterConfig {
    pub global_concurrency_factor: f64,
    pub max_queue_size: usize,
    pub wait_timeout: ReadableDuration,
    /// Output bytes one compaction may keep uploading at once. Default 64 MiB,
    /// the default `max_blob_table_size`. Raising it means re-checking
    /// `global_concurrency_factor * reservation` against the pod budget.
    pub max_inflight_upload_size: ReadableSize,
}

impl Default for CompactionLimiterConfig {
    fn default() -> Self {
        Self {
            global_concurrency_factor: 6.0,
            max_queue_size: 32,
            wait_timeout: ReadableDuration::secs(5),
            max_inflight_upload_size: ReadableSize(DEFAULT_MAX_INFLIGHT_UPLOAD_SIZE),
        }
    }
}

impl CompactionLimiterConfig {
    pub fn validate(&self) -> Result<(), Box<dyn Error>> {
        if !self.global_concurrency_factor.is_finite() || self.global_concurrency_factor <= 0.0 {
            return Err("global concurrency factor must be finite and greater than 0".into());
        }
        if self.global_concurrency_factor > 10.0 {
            return Err("global concurrency factor must be less than 10".into());
        }
        if self.max_queue_size == 0 {
            return Err("max queue size must be greater than 0".into());
        }
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct WriteSstLimiterConfig {
    pub global_concurrency_factor: f64,
    pub max_queue_size: usize,
    pub wait_timeout: ReadableDuration,
}

impl Default for WriteSstLimiterConfig {
    fn default() -> Self {
        Self {
            global_concurrency_factor: 6.0,
            max_queue_size: 32,
            wait_timeout: ReadableDuration::secs(5),
        }
    }
}

impl WriteSstLimiterConfig {
    pub fn validate(&self) -> Result<(), Box<dyn Error>> {
        if self.global_concurrency_factor > 10.0 {
            return Err("global concurrency factor must be less than 10".into());
        }
        if self.max_queue_size == 0 {
            return Err("max queue size must be greater than 0".into());
        }
        Ok(())
    }
}

/// Restart-only transaction upload admission, independent of other worker
/// pools.
#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default, rename_all = "kebab-case")]
pub struct TxnChunkLimiterConfig {
    pub global_concurrency_factor: f64,
    pub keyspace_concurrency_factor: f64,
    pub max_queue_size: usize,
    pub wait_timeout: ReadableDuration,
}

impl Default for TxnChunkLimiterConfig {
    fn default() -> Self {
        Self {
            global_concurrency_factor: 24.0,
            keyspace_concurrency_factor: 8.0,
            max_queue_size: 32,
            wait_timeout: ReadableDuration::secs(30),
        }
    }
}

impl TxnChunkLimiterConfig {
    /// Validate factors against the process CPU quota, queue accounting, and
    /// representable permit-wait deadlines.
    pub fn validate(&self) -> Result<(), Box<dyn Error>> {
        self.validate_with_cpu_quota(SysQuota::cpu_cores_quota())
    }

    fn validate_with_cpu_quota(&self, cpu_quota: f64) -> Result<(), Box<dyn Error>> {
        for factor in [
            self.global_concurrency_factor,
            self.keyspace_concurrency_factor,
        ] {
            if !factor.is_finite() || factor <= 0.0 {
                return Err(
                    "txn chunk concurrency factors must be finite and greater than 0".into(),
                );
            }
            let permits = (cpu_quota * factor).floor();
            // Check before the limiter's saturating float-to-usize conversion. Use
            // an integer comparison because MAX_PERMITS can round up as f64.
            if !permits.is_finite()
                || permits < 0.0
                || permits as u128 > Semaphore::MAX_PERMITS as u128
            {
                return Err("txn chunk effective concurrency exceeds semaphore capacity".into());
            }
        }
        if self.keyspace_concurrency_factor > self.global_concurrency_factor {
            return Err("txn chunk keyspace concurrency factor must not exceed global".into());
        }
        if self.max_queue_size == 0 || self.max_queue_size as u128 > i64::MAX as u128 {
            return Err("txn chunk max queue size must be in 1..=i64::MAX".into());
        }
        // ReadableDuration parses through floating-point microseconds and
        // saturates at u64::MAX for infinity or out-of-range input.
        if self.wait_timeout.0.is_zero()
            || self.wait_timeout.0.as_micros() >= u64::MAX as u128
            || std::time::Instant::now()
                .checked_add(self.wait_timeout.0)
                .is_none()
        {
            return Err("txn chunk wait timeout must be positive and finite".into());
        }
        Ok(())
    }
}

/// The type of worker, used for metrics and configuration
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkerType {
    Coprocessor,
    Compaction,
    WriteSst,
    TxnChunk,
}

impl WorkerType {
    /// Get the string representation of the worker type
    pub fn as_str(&self) -> &'static str {
        match self {
            WorkerType::Coprocessor => "coprocessor",
            WorkerType::Compaction => "compaction",
            WorkerType::WriteSst => "write_sst",
            WorkerType::TxnChunk => "txn_chunk",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkerPhase {
    Accepting,
    Draining,
    Drained,
}

struct LifecycleState {
    phase: WorkerPhase,
    outstanding: usize,
}

struct LifecycleInner {
    state: Mutex<LifecycleState>,
    changed: Condvar,
    // Signals admission closure (`Draining` or `Drained`), not drain completion.
    closed: CancellationToken,
    #[cfg(feature = "testexport")]
    permit_failpoint: String,
}

/// Worker-wide admission boundary, independent of transport and concurrency.
/// Accepted execution owns a guard until its last async work and bookkeeping
/// finish; shutdown must keep its runtimes and service owners alive until then.
#[derive(Clone)]
pub(crate) struct WorkerLifecycle(Arc<LifecycleInner>);

impl Default for WorkerLifecycle {
    fn default() -> Self {
        #[cfg(feature = "testexport")]
        static NEXT_INSTANCE: AtomicI64 = AtomicI64::new(0);
        Self(Arc::new(LifecycleInner {
            state: Mutex::new(LifecycleState {
                phase: WorkerPhase::Accepting,
                outstanding: 0,
            }),
            changed: Condvar::new(),
            closed: CancellationToken::new(),
            #[cfg(feature = "testexport")]
            permit_failpoint: format!(
                "worker_acquire_permit/{}",
                NEXT_INSTANCE.fetch_add(1, Ordering::Relaxed)
            ),
        }))
    }
}

impl WorkerLifecycle {
    /// Close when the worker owner exits, including on drop or startup panic.
    /// Ordinary shared lifecycle handles do not close admission on drop.
    pub fn close_on_drop(&self) -> WorkerLifecycleGuard {
        WorkerLifecycleGuard(self.clone())
    }

    /// Serialize admission with irreversible closure.
    pub fn try_admit(&self) -> Option<AcceptedWork> {
        let mut state = self.0.state.lock().unwrap();
        if state.phase != WorkerPhase::Accepting {
            return None;
        }
        state.outstanding += 1;
        Some(AcceptedWork {
            lifecycle: self.clone(),
        })
    }

    /// Whether new work can be admitted; never becomes true after closure.
    pub fn is_accepting(&self) -> bool {
        self.0.state.lock().unwrap().phase == WorkerPhase::Accepting
    }

    /// Wake permit waiters without cancelling already accepted execution.
    pub fn close(&self) {
        let mut state = self.0.state.lock().unwrap();
        if state.phase == WorkerPhase::Accepting {
            state.phase = WorkerPhase::Draining;
        }
        drop(state);
        self.0.changed.notify_all();
        self.0.closed.cancel();
    }

    /// Block a maintenance thread until closure or timeout; return true if
    /// closed. Idle maintenance does not count as accepted execution.
    pub fn wait_closed_timeout(&self, timeout: Duration) -> bool {
        let state = self.0.state.lock().unwrap();
        let (state, _) = self
            .0
            .changed
            .wait_timeout_while(state, timeout, |state| {
                state.phase == WorkerPhase::Accepting
            })
            .unwrap();
        state.phase != WorkerPhase::Accepting
    }

    /// Wait for admission closure, not for accepted execution to finish.
    pub async fn closed(&self) {
        self.0.closed.cancelled().await;
    }

    /// Only call from synchronous shutdown, while all execution runtimes live.
    /// There is no timeout: elapsed time does not prove detached work has
    /// stopped.
    pub fn wait_drained(&self) {
        let mut state = self.0.state.lock().unwrap();
        assert!(state.phase != WorkerPhase::Accepting);
        while state.outstanding != 0 {
            state = self.0.changed.wait(state).unwrap();
        }
        state.phase = WorkerPhase::Drained;
    }

    /// All concurrency queues of one worker share this failpoint.
    #[cfg(feature = "testexport")]
    pub fn permit_failpoint(&self) -> &str {
        &self.0.permit_failpoint
    }
}

/// Owned only by the worker entry point, never by background loops or requests.
#[must_use = "dropping the guard closes the worker lifecycle"]
pub(crate) struct WorkerLifecycleGuard(WorkerLifecycle);

impl Drop for WorkerLifecycleGuard {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Ownership of accepted work, not of an HTTP connection or execution slot.
pub(crate) struct AcceptedWork {
    lifecycle: WorkerLifecycle,
}

impl Drop for AcceptedWork {
    fn drop(&mut self) {
        let mut state = self.lifecycle.0.state.lock().unwrap();
        state.outstanding -= 1;
        // Before closure there are no drain waiters; leave maintenance asleep.
        if state.outstanding == 0 && state.phase != WorkerPhase::Accepting {
            self.lifecycle.0.changed.notify_all();
        }
    }
}

pub struct Permit {
    _global_permit: OwnedSemaphorePermit,
    _keyspace_permit: OwnedSemaphorePermit,
    _work: AcceptedWork,
}

/// Why a request could not acquire a worker permit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PermitError {
    Closed,
    QueueFull,
}

#[derive(Clone)]
pub(crate) struct WorkerLimiter {
    keyspace_concurrency_factor: f64,
    wait_timeout: Duration,
    max_queue_size: u64,

    wait_histogram: prometheus::Histogram,
    global_limit: usize,
    global_semaphore: Arc<Semaphore>,
    keyspace_semaphores: Arc<DashMap<u32, Arc<Semaphore>>>,
    vector_index_semaphore: Arc<Semaphore>,
    worker_type: WorkerType,
    waiting_count: Arc<AtomicI64>,
    lifecycle: WorkerLifecycle,
}

const MIN_CONCURRENCY: usize = 2;

fn concurrency(cpu_quota: f64, factor: f64) -> usize {
    MIN_CONCURRENCY.max((cpu_quota * factor) as usize)
}

impl WorkerLimiter {
    /// Production runs one worker per process. The registry retains the first
    /// limiter even when tests restart a worker in the same process.
    pub(crate) fn register_coprocessor_capacity(&self) {
        static REGISTER: Once = Once::new();
        REGISTER.call_once(|| {
            if let Err(err) = prometheus::register(Box::new(self.clone())) {
                warn!("failed to register coprocessor capacity"; "error" => ?err);
            }
        });
    }

    pub fn new(
        global_concurrency_factor: f64,
        keyspace_concurrency_factor: f64,
        vector_index_concurrency_factor: f64,
        wait_timeout: Duration,
        max_queue_size: u64,
        worker_type: WorkerType,
    ) -> Self {
        let cpu_cores = SysQuota::cpu_cores_quota();
        let global_concurrency = concurrency(cpu_cores, global_concurrency_factor);
        let global_semaphore = Arc::new(Semaphore::new(global_concurrency));
        let vector_index_concurrency = concurrency(cpu_cores, vector_index_concurrency_factor);
        let vector_index_semaphore = Arc::new(Semaphore::new(vector_index_concurrency));
        Self {
            keyspace_concurrency_factor,
            wait_timeout,
            max_queue_size,
            wait_histogram: WORKER_LIMITER_REQUEST_WAIT_HISTOGRAM
                .with_label_values(&[worker_type.as_str()]),
            global_limit: global_concurrency,
            global_semaphore,
            keyspace_semaphores: Arc::new(DashMap::new()),
            vector_index_semaphore,
            worker_type,
            waiting_count: Arc::new(AtomicI64::new(0)),
            lifecycle: WorkerLifecycle::default(),
        }
    }
}

impl WorkerLimiter {
    /// Bind independent concurrency budgets to the worker's common closure.
    pub fn with_lifecycle(mut self, lifecycle: WorkerLifecycle) -> Self {
        self.lifecycle = lifecycle;
        self
    }

    fn keyspace_semaphore(&self, keyspace_id: u32) -> Arc<Semaphore> {
        self.keyspace_semaphores
            .entry(keyspace_id)
            .or_insert_with(|| {
                let keyspace_concurrency = concurrency(
                    SysQuota::cpu_cores_quota(),
                    self.keyspace_concurrency_factor,
                );
                Arc::new(Semaphore::new(keyspace_concurrency))
            })
            .clone()
    }

    /// Share one wait budget across both semaphores. The caller owns the
    /// request deadline.
    pub(crate) async fn acquire_dag_permit(&self, keyspace_id: u32) -> Result<Permit, PermitError> {
        if self.wait_timeout.is_zero() {
            return self.try_acquire_permit(keyspace_id);
        }
        let Some(expiry) = tokio::time::Instant::now().checked_add(self.wait_timeout) else {
            // An unrepresentable wait is still bounded by the request deadline.
            return self.acquire_permit(keyspace_id).await;
        };
        match tokio::time::timeout_at(expiry, self.acquire_permit(keyspace_id)).await {
            // Tokio polls the acquisition first when both futures are ready.
            Ok(Ok(permit)) if tokio::time::Instant::now() < expiry => Ok(permit),
            Ok(Err(err)) => Err(err),
            Ok(Ok(_)) | Err(_) => Err(self.queue_full_error()),
        }
    }

    /// Admit a DAG without joining either semaphore queue.
    fn try_acquire_permit(&self, keyspace_id: u32) -> Result<Permit, PermitError> {
        #[cfg(feature = "testexport")]
        fail::fail_point!(self.lifecycle.permit_failpoint(), |_| Err(
            self.queue_full_error()
        ));

        let _timer = self.wait_histogram.start_timer();
        let classify = |err| match err {
            tokio::sync::TryAcquireError::NoPermits => self.queue_full_error(),
            tokio::sync::TryAcquireError::Closed => PermitError::Closed,
        };
        let keyspace = self
            .keyspace_semaphore(keyspace_id)
            .try_acquire_owned()
            .map_err(classify)?;
        let global = self
            .global_semaphore
            .clone()
            .try_acquire_owned()
            .map_err(classify)?;
        Ok(Permit {
            _keyspace_permit: keyspace,
            _global_permit: global,
            _work: self.lifecycle.try_admit().ok_or(PermitError::Closed)?,
        })
    }

    fn queue_full_error(&self) -> PermitError {
        // A full queue can still contain waiters that have not woken up
        // since closure. Do not classify new requests as saturated then.
        if self.lifecycle.is_accepting() {
            PermitError::QueueFull
        } else {
            PermitError::Closed
        }
    }

    /// Acquire a permit for the given keyspace id.
    /// Distinguish closure from exhaustion of the bounded wait queue.
    pub(crate) async fn acquire_permit(&self, keyspace_id: u32) -> Result<Permit, PermitError> {
        #[cfg(feature = "testexport")]
        fail::fail_point!(self.lifecycle.permit_failpoint(), |_| Err(
            self.queue_full_error()
        ));

        // Overflow check.
        debug_assert!(self.max_queue_size <= i64::MAX as u64);
        // Try to increment waiting count atomically if it's below max_queue_size
        if self
            .waiting_count
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                if current >= self.max_queue_size as i64 {
                    None
                } else {
                    Some(current + 1)
                }
            })
            .is_err()
        {
            return Err(self.queue_full_error());
        }

        defer!({
            self.waiting_count.fetch_sub(1, Ordering::SeqCst);
        });

        // Record queued waits even when a timeout drops the acquisition future.
        let _timer = self.wait_histogram.start_timer();
        WORKER_LIMITER_WAITING_REQUESTS_COUNTER_VEC
            .with_label_values(&[self.worker_type.as_str()])
            .inc();
        defer!({
            WORKER_LIMITER_WAITING_REQUESTS_COUNTER_VEC
                .with_label_values(&[self.worker_type.as_str()])
                .dec();
        });

        let semaphore = self.keyspace_semaphore(keyspace_id);
        let permits = async {
            let keyspace = semaphore.acquire_owned().await?;
            let global = self.global_semaphore.clone().acquire_owned().await?;
            Ok::<_, tokio::sync::AcquireError>((keyspace, global))
        };
        let (_keyspace_permit, _global_permit) = tokio::select! {
            biased;
            _ = self.lifecycle.closed() => return Err(PermitError::Closed),
            permits = permits => permits.map_err(|_| PermitError::Closed)?,
        };
        // Closure can race the final semaphore acquisition. The lifecycle lock
        // either rejects this request or makes shutdown responsible for it.
        let _work = self.lifecycle.try_admit().ok_or(PermitError::Closed)?;
        Ok(Permit {
            _global_permit,
            _keyspace_permit,
            _work,
        })
    }

    pub fn wait_timeout(&self) -> Duration {
        self.wait_timeout
    }

    pub(crate) fn try_acquire_vector_index_permit(
        &self,
    ) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        let semaphore = self.vector_index_semaphore.clone();
        semaphore.try_acquire_owned()
    }
}

/// Read semaphore state at scrape time, including permits released by
/// cancellation.
impl prometheus::core::Collector for WorkerLimiter {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        COPROCESSOR_CAPACITY.iter().flat_map(|g| g.desc()).collect()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let exhausted = self
            .keyspace_semaphores
            .iter()
            .filter(|s| s.available_permits() == 0)
            .count();
        COPROCESSOR_CAPACITY[0].set(self.global_limit as i64);
        COPROCESSOR_CAPACITY[1].set(self.global_semaphore.available_permits() as i64);
        COPROCESSOR_CAPACITY[2].set(exhausted as i64);
        COPROCESSOR_CAPACITY
            .iter()
            .flat_map(|g| g.collect())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex, atomic::Ordering},
        time::Duration,
    };

    use futures::FutureExt;
    use tikv_util::sys::SysQuota;

    use crate::worker_limiter::{
        CompactionLimiterConfig, CoprocessorLimiterConfig, PermitError, TxnChunkLimiterConfig,
        WorkerLimiter, WorkerType, WriteSstLimiterConfig,
    };

    fn dag_limiter(wait: Duration) -> WorkerLimiter {
        let mut limiter = WorkerLimiter::new(0.0, 0.0, 0.0, wait, 8, WorkerType::Coprocessor);
        limiter.wait_histogram = prometheus::Histogram::with_opts(prometheus::HistogramOpts::new(
            "permit_wait",
            "Permit wait in seconds",
        ))
        .unwrap();
        limiter
    }

    #[tokio::test]
    async fn test_dag_wait_timeout_releases_keyspace_and_allows_recovery() {
        let wait = CoprocessorLimiterConfig::default().wait_timeout.0;
        assert_eq!(wait, Duration::from_millis(100));
        let limiter = dag_limiter(wait);
        let first = limiter.acquire_dag_permit(1).await.unwrap();
        let second = limiter.acquire_dag_permit(1).await.unwrap();
        let mut waiting = Box::pin(limiter.acquire_dag_permit(2));
        assert!(futures::poll!(&mut waiting).is_pending());
        assert_eq!(waiting.await.err(), Some(PermitError::QueueFull));
        assert_eq!(limiter.wait_histogram.get_sample_count(), 3);
        assert_eq!(limiter.keyspace_semaphore(2).available_permits(), 2);
        assert_eq!(
            limiter.acquire_dag_permit(1).await.err(),
            Some(PermitError::QueueFull)
        );
        assert_eq!(limiter.wait_histogram.get_sample_count(), 4);
        let mut next = Box::pin(limiter.acquire_dag_permit(1));
        assert!(futures::poll!(&mut next).is_pending());
        drop(first);
        drop(next.await.unwrap());
        assert_eq!(limiter.wait_histogram.get_sample_count(), 5);
        drop(second);
        assert_eq!(limiter.global_semaphore.available_permits(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn test_dag_rejects_permit_ready_after_wait_timeout() {
        let wait = Duration::from_millis(100);
        let limiter = dag_limiter(wait);
        let first = limiter.acquire_dag_permit(1).await.unwrap();
        let second = limiter.acquire_dag_permit(1).await.unwrap();

        // Hold a keyspace permit while waiting for global capacity.
        let mut waiting = Box::pin(limiter.acquire_dag_permit(2));
        assert!(futures::poll!(&mut waiting).is_pending());
        assert_eq!(limiter.keyspace_semaphore(2).available_permits(), 1);

        // Make both the timer and semaphore ready before polling again.
        tokio::time::advance(wait + Duration::from_millis(1)).await;
        drop(first);
        assert_eq!(waiting.await.err(), Some(PermitError::QueueFull));
        assert_eq!(limiter.wait_histogram.get_sample_count(), 3);
        assert_eq!(limiter.waiting_count.load(Ordering::SeqCst), 0);
        assert_eq!(limiter.keyspace_semaphore(2).available_permits(), 2);
        assert_eq!(limiter.global_semaphore.available_permits(), 1);
        assert_eq!(limiter.lifecycle.0.state.lock().unwrap().outstanding, 1);
        drop(limiter.acquire_dag_permit(2).await.unwrap());
        drop(second);
    }

    #[tokio::test]
    async fn test_dag_permits_release_partial_acquisitions_and_report_capacity() {
        use prometheus::core::Collector;

        let limiter = dag_limiter(Duration::ZERO);
        let snapshot = || {
            limiter
                .collect()
                .iter()
                .map(|family| family.get_metric()[0].get_gauge().get_value() as usize)
                .collect::<Vec<_>>()
        };
        assert_eq!(snapshot(), [2, 2, 0]);
        let first = limiter.acquire_dag_permit(1).await.unwrap();
        let second = limiter.acquire_dag_permit(1).await.unwrap();
        assert_eq!(snapshot(), [2, 0, 1]);
        for id in [1, 2] {
            assert_eq!(
                limiter.acquire_dag_permit(id).await.err(),
                Some(PermitError::QueueFull)
            );
        }
        assert_eq!(
            limiter
                .keyspace_semaphores
                .get(&2)
                .unwrap()
                .available_permits(),
            2
        );
        assert_eq!(limiter.wait_histogram.get_sample_count(), 4);
        drop((first, second));
        assert_eq!(snapshot(), [2, 2, 0]);
        limiter.lifecycle.close();
        assert_eq!(
            limiter.acquire_dag_permit(1).await.err(),
            Some(PermitError::Closed)
        );
    }

    #[tokio::test]
    async fn test_worker_close_rejects_global_and_keyspace_waiters() {
        for worker_type in [
            WorkerType::Coprocessor,
            WorkerType::Compaction,
            WorkerType::WriteSst,
            WorkerType::TxnChunk,
        ] {
            // Zero factors select the fixed minimum of two permits on any host.
            let limiter = WorkerLimiter::new(0.0, 0.0, 0.0, Duration::from_secs(5), 2, worker_type);
            let first = limiter.acquire_permit(1).await.unwrap();
            let second = limiter.acquire_permit(1).await.unwrap();
            let mut keyspace_waiter = Box::pin(limiter.acquire_permit(1));
            let mut global_waiter = Box::pin(limiter.acquire_permit(2));
            assert!(futures::poll!(&mut keyspace_waiter).is_pending());
            assert!(futures::poll!(&mut global_waiter).is_pending());
            assert_eq!(
                limiter.acquire_permit(3).await.err(),
                Some(PermitError::QueueFull)
            );
            limiter.lifecycle.close();
            // The queue is still full until the existing waiters run again.
            assert_eq!(
                limiter.acquire_permit(3).await.err(),
                Some(PermitError::Closed)
            );
            assert_eq!(keyspace_waiter.await.err(), Some(PermitError::Closed));
            assert_eq!(global_waiter.await.err(), Some(PermitError::Closed));
            assert_eq!(limiter.waiting_count.load(Ordering::SeqCst), 0);
            assert_eq!(limiter.lifecycle.0.state.lock().unwrap().outstanding, 2);

            // Closing admission does not release accepted permits.
            drop((first, second));
            limiter.lifecycle.wait_drained();
            limiter.lifecycle.close();
            assert_eq!(
                limiter.acquire_permit(4).await.err(),
                Some(PermitError::Closed)
            );
        }
    }

    #[tokio::test]
    async fn test_worker_closed_semaphores_reject_without_panicking() {
        let limiter = || {
            WorkerLimiter::new(
                0.0,
                0.0,
                0.0,
                Duration::from_secs(5),
                32,
                WorkerType::Coprocessor,
            )
        };
        let global_closed = limiter();
        global_closed.global_semaphore.close();
        assert_eq!(
            global_closed.acquire_permit(1).await.err(),
            Some(PermitError::Closed)
        );
        let keyspace_closed = limiter();
        drop(keyspace_closed.acquire_permit(1).await.unwrap());
        keyspace_closed.keyspace_semaphores.get(&1).unwrap().close();
        assert_eq!(
            keyspace_closed.acquire_permit(1).await.err(),
            Some(PermitError::Closed)
        );
    }

    #[test]
    fn test_worker_close_and_admit_race_has_no_untracked_acceptance() {
        use std::{sync::Barrier, thread};

        for _ in 0..100 {
            let lifecycle = super::WorkerLifecycle::default();
            let barrier = Arc::new(Barrier::new(2));
            let admission = {
                let lifecycle = lifecycle.clone();
                let barrier = barrier.clone();
                thread::spawn(move || {
                    barrier.wait();
                    lifecycle.try_admit()
                })
            };
            barrier.wait();
            lifecycle.close();
            let accepted = admission.join().unwrap();
            assert_eq!(
                lifecycle.0.state.lock().unwrap().outstanding,
                usize::from(accepted.is_some())
            );
            assert!(lifecycle.try_admit().is_none());
            drop(accepted);
            lifecycle.wait_drained();
            assert!(!lifecycle.is_accepting());
        }
    }

    #[test]
    fn test_worker_drain_waits_for_execution_and_async_cleanup() {
        use std::{sync::mpsc, thread};

        let lifecycle = super::WorkerLifecycle::default();
        let execution = lifecycle.try_admit().unwrap();
        let cleanup = lifecycle.try_admit().unwrap();
        lifecycle.close();
        let (started, started_rx) = mpsc::channel();
        let (stopped, stopped_rx) = mpsc::channel();
        let drain = thread::spawn(move || {
            started.send(()).unwrap();
            lifecycle.wait_drained();
            stopped.send(()).unwrap();
        });
        started_rx.recv().unwrap();
        drop(execution);
        assert_eq!(stopped_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
        drop(cleanup);
        stopped_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        drain.join().unwrap();
    }

    #[test]
    fn test_worker_maintenance_wait_times_out_without_closing_admission() {
        let lifecycle = super::WorkerLifecycle::default();
        let timeout = Duration::from_millis(10);
        let start = std::time::Instant::now();
        assert!(!lifecycle.wait_closed_timeout(timeout));
        assert!(start.elapsed() >= timeout);
        assert!(lifecycle.is_accepting());
        assert!(!lifecycle.wait_closed_timeout(Duration::ZERO));

        lifecycle.close();
        assert!(lifecycle.wait_closed_timeout(Duration::ZERO));
    }

    #[test]
    fn test_worker_close_wakes_all_maintenance_waiters_before_execution_drains() {
        use std::{sync::mpsc, thread};

        let lifecycle = super::WorkerLifecycle::default();
        let execution = lifecycle.try_admit().unwrap();
        let (started, started_rx) = mpsc::channel();
        let (closed, closed_rx) = mpsc::channel();
        let waiters: Vec<_> = (0..3)
            .map(|_| {
                let lifecycle = lifecycle.clone();
                let started = started.clone();
                let closed = closed.clone();
                thread::spawn(move || {
                    started.send(()).unwrap();
                    let result = lifecycle.wait_closed_timeout(Duration::from_secs(60));
                    closed.send(result).unwrap();
                })
            })
            .collect();
        for _ in &waiters {
            started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        lifecycle.close();
        for waiter in waiters {
            assert!(closed_rx.recv_timeout(Duration::from_secs(5)).unwrap());
            waiter.join().unwrap();
        }
        assert_eq!(lifecycle.0.state.lock().unwrap().outstanding, 1);
        drop(execution);
        lifecycle.wait_drained();
    }

    #[test]
    fn test_worker_owner_guard_closes_without_cancelling_accepted_execution() {
        let lifecycle = super::WorkerLifecycle::default();
        let owner = lifecycle.close_on_drop();
        let execution = lifecycle.try_admit().unwrap();

        drop(lifecycle.clone());
        assert!(lifecycle.is_accepting());
        drop(owner);
        assert!(!lifecycle.is_accepting());
        assert!(lifecycle.try_admit().is_none());
        assert!(lifecycle.wait_closed_timeout(Duration::ZERO));
        assert_eq!(lifecycle.0.state.lock().unwrap().outstanding, 1);
        drop(execution);
        lifecycle.wait_drained();
    }

    #[test]
    fn test_worker_owner_guard_closes_on_startup_panic() {
        let lifecycle = super::WorkerLifecycle::default();
        std::panic::catch_unwind(|| {
            let _owner = lifecycle.close_on_drop();
            panic!("worker startup failed");
        })
        .unwrap_err();
        assert!(!lifecycle.is_accepting());
        lifecycle.wait_drained();
    }

    #[test]
    fn test_txn_chunk_limiter_rejects_invalid_config() {
        for factor in [
            0.0,
            -1.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MAX,
        ] {
            let mut config = TxnChunkLimiterConfig::default();
            config.global_concurrency_factor = factor;
            assert!(
                config.validate_with_cpu_quota(1.0).is_err(),
                "global {}",
                factor
            );
            config = TxnChunkLimiterConfig::default();
            config.keyspace_concurrency_factor = factor;
            assert!(
                config.validate_with_cpu_quota(1.0).is_err(),
                "keyspace {}",
                factor
            );
        }
        let mut config = TxnChunkLimiterConfig::default();
        config.keyspace_concurrency_factor = config.global_concurrency_factor + 0.1;
        assert!(config.validate().is_err());
        config = TxnChunkLimiterConfig::default();
        for bound in [0, usize::MAX] {
            config.max_queue_size = bound;
            assert!(config.validate().is_err());
        }
        config.max_queue_size = i64::MAX as usize;
        config.validate().unwrap();
        for timeout in [Duration::ZERO, Duration::MAX] {
            config.wait_timeout.0 = timeout;
            assert!(config.validate().is_err());
        }
        for value in ["0s", "NaNs", "infs", "-1s"] {
            if let Ok(config) =
                toml::from_str::<TxnChunkLimiterConfig>(&format!("wait-timeout = '{value}'"))
            {
                assert!(config.validate().is_err());
            }
        }
    }

    #[test]
    fn test_txn_chunk_limiter_effective_permit_bounds() {
        let mut config = TxnChunkLimiterConfig::default();
        for (quota, global, keyspace) in [(0.1, 2, 2), (0.5, 12, 4), (1.25, 30, 10), (2.75, 66, 22)]
        {
            config.validate_with_cpu_quota(quota).unwrap();
            assert_eq!(
                super::concurrency(quota, config.global_concurrency_factor),
                global
            );
            assert_eq!(
                super::concurrency(quota, config.keyspace_concurrency_factor),
                keyspace
            );
        }
        // The f64 representation of MAX_PERMITS rounds up past the boundary.
        config.global_concurrency_factor = tokio::sync::Semaphore::MAX_PERMITS as f64;
        assert!(config.validate_with_cpu_quota(1.0).is_err());
        config.global_concurrency_factor = config.global_concurrency_factor.next_down();
        config.validate_with_cpu_quota(1.0).unwrap();
        assert!(config.validate_with_cpu_quota(2.0).is_err());
        config.keyspace_concurrency_factor = config.global_concurrency_factor;
        config.validate_with_cpu_quota(1.0).unwrap();
        assert!(config.validate_with_cpu_quota(f64::MAX).is_err());
    }

    #[tokio::test]
    async fn test_worker_limiter_acquisition_cancellation_restores_waiting_and_permits() {
        for waiting_keyspace in [1, 3] {
            let quota = SysQuota::cpu_cores_quota();
            let limiter = WorkerLimiter::new(
                4.5 / quota,
                2.5 / quota,
                1.0,
                Duration::from_secs(10),
                8,
                WorkerType::Coprocessor,
            );
            let mut holders = Vec::new();
            for keyspace_id in [1, 1, 2, 2] {
                holders.push(
                    limiter
                        .acquire_permit(keyspace_id)
                        .now_or_never()
                        .expect("configured capacity must be immediately available")
                        .unwrap(),
                );
            }

            // Keyspace 1 waits at the first gate; keyspace 3 owns a partial
            // permit while waiting at the global gate.
            let mut waiter = Box::pin(limiter.acquire_permit(waiting_keyspace));
            assert!(futures::poll!(&mut waiter).is_pending());
            assert_eq!(limiter.waiting_count.load(Ordering::SeqCst), 1);
            let semaphore = limiter.keyspace_semaphores.get(&waiting_keyspace).unwrap();
            let expected = if waiting_keyspace == 1 { 0 } else { 1 };
            assert_eq!(semaphore.available_permits(), expected);
            drop(semaphore);

            // Dropping the acquisition future must immediately release waiting
            // accounting and any partial permit.
            drop(waiter);
            assert_eq!(limiter.waiting_count.load(Ordering::SeqCst), 0);
            let expected = if waiting_keyspace == 1 { 0 } else { 2 };
            assert_eq!(
                limiter
                    .keyspace_semaphores
                    .get(&waiting_keyspace)
                    .unwrap()
                    .available_permits(),
                expected
            );
            assert_eq!(limiter.global_semaphore.available_permits(), 0);
            holders.clear();
            assert_eq!(limiter.global_semaphore.available_permits(), 4);
            for semaphore in limiter.keyspace_semaphores.iter() {
                assert_eq!(semaphore.available_permits(), 2);
            }

            // Recovery also exercises the queue bound's internal accounting.
            for keyspace_id in [waiting_keyspace, waiting_keyspace, 2, 2] {
                let mut acquire = Box::pin(limiter.acquire_permit(keyspace_id));
                match futures::poll!(&mut acquire) {
                    std::task::Poll::Ready(Ok(permit)) => holders.push(permit),
                    _ => panic!("cancelled acquisition must leave full capacity available"),
                }
            }
            assert_eq!(limiter.waiting_count.load(Ordering::SeqCst), 0);
        }
    }

    #[test]
    fn test_coprocessor_limiter_validate_default_ok() {
        let mut config = CoprocessorLimiterConfig::default();
        let before = config.keyspace_concurrency_factor;
        config.validate().unwrap();
        assert_eq!(config.keyspace_concurrency_factor, before);
    }

    #[test]
    fn test_coprocessor_limiter_validate_clamps_keyspace_above_global() {
        // Reproduces issue #5172: OPS overrides global=8 but inherits the new keyspace
        // default from code on upgrade. Old behavior: Err on startup. New
        // behavior: clamp + log + count.
        let mut config = CoprocessorLimiterConfig {
            global_concurrency_factor: 8.0,
            keyspace_concurrency_factor: 32.0,
            ..Default::default()
        };
        config.validate().unwrap();
        assert_eq!(config.keyspace_concurrency_factor, 8.0);
    }

    #[test]
    fn test_coprocessor_limiter_validate_clamp_zero_keyspace_concurrency_factor() {
        let mut config = CoprocessorLimiterConfig {
            global_concurrency_factor: 10.0,
            keyspace_concurrency_factor: 0.0,
            ..Default::default()
        };
        config.validate().unwrap();
        assert_eq!(config.keyspace_concurrency_factor, 10.0);
    }

    #[test]
    fn test_coprocessor_limiter_validate_keeps_equal_factors() {
        let mut config = CoprocessorLimiterConfig {
            global_concurrency_factor: 8.0,
            keyspace_concurrency_factor: 8.0,
            ..Default::default()
        };
        config.validate().unwrap();
        assert_eq!(config.keyspace_concurrency_factor, 8.0);
    }

    #[test]
    fn test_coprocessor_limiter_validate_rejects_global_over_cap() {
        let mut config = CoprocessorLimiterConfig {
            global_concurrency_factor: 300.0,
            keyspace_concurrency_factor: 32.0,
            ..Default::default()
        };
        assert!(config.validate().is_err());
    }

    #[derive(Default)]
    struct ConcurrencyCounter {
        running: usize,
        max_running: usize,
        max_waiting: usize,
    }

    #[test]
    fn test_coprocessor_limiter_concurrency() {
        test_util::init_log_for_test();
        let coprocessor_limiter = WorkerLimiter::new(
            6.0,
            2.0,
            1.0,
            Duration::from_secs(u64::MAX),
            i64::MAX as u64,
            WorkerType::Coprocessor,
        );

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(4)
            .build()
            .unwrap();

        // Test coprocessor limiter
        test_limiter_concurrency(&coprocessor_limiter, &runtime);
    }

    #[test]
    fn test_compaction_limiter_concurrency() {
        let compaction_config = CompactionLimiterConfig::default();
        let compaction_limiter = WorkerLimiter::new(
            compaction_config.global_concurrency_factor,
            1_000_000.0,
            1.0,
            compaction_config.wait_timeout.0,
            compaction_config.max_queue_size as u64,
            WorkerType::Compaction,
        );

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(4)
            .build()
            .unwrap();

        // Test compaction limiter
        test_limiter_concurrency(&compaction_limiter, &runtime);
    }

    #[test]
    fn test_write_sst_limiter_concurrency() {
        let write_sst_config = WriteSstLimiterConfig::default();
        let write_sst_limiter = WorkerLimiter::new(
            write_sst_config.global_concurrency_factor,
            1_000_000.0, // Similar to compaction, keyspace factor is not critical here.
            1.0,         // vector index semaphore is not used for write_sst.
            write_sst_config.wait_timeout.0,
            write_sst_config.max_queue_size as u64,
            WorkerType::WriteSst,
        );

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(4)
            .build()
            .unwrap();

        // Test write_sst limiter
        test_limiter_concurrency(&write_sst_limiter, &runtime);
    }

    fn test_limiter_concurrency(worker_limiter: &WorkerLimiter, runtime: &tokio::runtime::Runtime) {
        let global_counter = Arc::new(Mutex::new(ConcurrencyCounter::default()));
        let vector_index_counter = Arc::new(Mutex::new(ConcurrencyCounter::default()));
        let keyspace_counters = Arc::new(Mutex::new(HashMap::new()));
        let cpu_cores = SysQuota::cpu_cores_quota() as u32;
        let mut handles = vec![];
        for i in 0..(100 * cpu_cores) {
            let global_counter = global_counter.clone();
            let keyspace_counters = keyspace_counters.clone();
            let worker_limiter = worker_limiter.clone();
            let handle = runtime.spawn(async move {
                let keyspace_id = i % 4;
                let _permit = if let Ok(permit) = worker_limiter.acquire_permit(keyspace_id).await {
                    permit
                } else {
                    // Record waiting count when permit acquisition fails
                    let waiting = worker_limiter.waiting_count.load(Ordering::SeqCst);
                    {
                        let mut guard = global_counter.lock().unwrap();
                        guard.max_waiting = guard.max_waiting.max(waiting as usize);
                    }
                    return;
                };
                {
                    let mut guard = global_counter.lock().unwrap();
                    guard.running += 1;
                    guard.max_running = guard.max_running.max(guard.running);
                }
                {
                    let mut guard = keyspace_counters.lock().unwrap();
                    let ks_counter = guard
                        .entry(keyspace_id)
                        .or_insert_with(|| ConcurrencyCounter::default());
                    ks_counter.running += 1;
                    ks_counter.max_running = ks_counter.max_running.max(ks_counter.running);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                {
                    let mut guard = keyspace_counters.lock().unwrap();
                    let ks_counter = guard.get_mut(&keyspace_id).unwrap();
                    ks_counter.running -= 1;
                }
                {
                    let mut guard = global_counter.lock().unwrap();
                    guard.running -= 1;
                }
            });
            handles.push(handle);
        }
        for _ in 0..(100 * cpu_cores) {
            let worker_limiter = worker_limiter.clone();
            let vector_index_counter = vector_index_counter.clone();
            let handle = runtime.spawn(async move {
                let Ok(_permit) = worker_limiter.try_acquire_vector_index_permit() else {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    return;
                };
                {
                    let mut guard = vector_index_counter.lock().unwrap();
                    guard.running += 1;
                    guard.max_running = guard.max_running.max(guard.running);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
                {
                    let mut guard = vector_index_counter.lock().unwrap();
                    guard.running -= 1;
                }
            });
            handles.push(handle);
        }
        for handle in handles {
            runtime.block_on(handle).unwrap();
        }
        let counter_guard = global_counter.lock().unwrap();
        assert_eq!(counter_guard.running, 0);
        assert!(
            counter_guard.max_running <= worker_limiter.global_semaphore.available_permits(),
            "Global max running ({}) should not exceed capacity ({})",
            counter_guard.max_running,
            worker_limiter.global_semaphore.available_permits()
        );
        // Assert that max waiting count never exceeds max_queue_size
        assert!(
            counter_guard.max_waiting <= worker_limiter.max_queue_size as usize,
            "max waiting count {} exceeds max queue size {}",
            counter_guard.max_waiting,
            worker_limiter.max_queue_size
        );
        let ks_counter_guard = keyspace_counters.lock().unwrap();
        for (keyspace_id, counter) in ks_counter_guard.iter() {
            assert_eq!(counter.running, 0);
            assert!(
                counter.max_running
                    <= worker_limiter
                        .keyspace_semaphores
                        .get(keyspace_id)
                        .unwrap()
                        .available_permits()
            );
        }
        let counter_guard = vector_index_counter.lock().unwrap();
        assert_eq!(counter_guard.running, 0);
        assert_eq!(
            counter_guard.max_running,
            worker_limiter.vector_index_semaphore.available_permits()
        );
    }
}
