// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    error::Error,
    sync::{
        Arc,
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
    time::Instant,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use crate::metrics::{
    WORKER_LIMITER_REQUEST_WAIT_HISTOGRAM, WORKER_LIMITER_WAITING_REQUESTS_COUNTER_VEC,
};

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct CoprocessorLimiterConfig {
    pub global_concurrency_factor: f64,
    pub keyspace_concurrency_factor: f64,
    pub vector_index_concurrency_factor: f64,
}

impl Default for CoprocessorLimiterConfig {
    fn default() -> Self {
        Self {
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

pub struct Permit {
    _global_permit: OwnedSemaphorePermit,
    _keyspace_permit: OwnedSemaphorePermit,
}

#[derive(Clone)]
pub(crate) struct WorkerLimiter {
    keyspace_concurrency_factor: f64,
    cop_concurrency: usize,
    wait_timeout: Duration,
    max_queue_size: u64,

    global_semaphore: Arc<Semaphore>,
    keyspace_semaphores: Arc<DashMap<u32, Arc<Semaphore>>>,
    vector_index_semaphore: Arc<Semaphore>,
    worker_type: WorkerType,
    waiting_count: Arc<AtomicI64>,
}

const MIN_CONCURRENCY: usize = 2;

fn concurrency(cpu_quota: f64, factor: f64) -> usize {
    MIN_CONCURRENCY.max((cpu_quota * factor) as usize)
}

impl WorkerLimiter {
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
            cop_concurrency: global_concurrency
                .min(concurrency(cpu_cores, keyspace_concurrency_factor)),
            wait_timeout,
            max_queue_size,
            global_semaphore,
            keyspace_semaphores: Arc::new(DashMap::new()),
            vector_index_semaphore,
            worker_type,
            waiting_count: Arc::new(AtomicI64::new(0)),
        }
    }
}

impl WorkerLimiter {
    /// Admission ceilings already imposed by the HTTP limiter and its executor.
    pub(super) fn cop_limits(
        &self,
        pool_limit: usize,
        memory: u64,
    ) -> tikv_util::yatp_pool::cop_fairness::CopLimits {
        tikv_util::yatp_pool::cop_fairness::CopLimits {
            inflight: pool_limit as u64,
            waiting: self.max_queue_size.min(pool_limit as u64),
            executing: self.cop_concurrency.min(pool_limit) as u64,
            bytes: memory,
        }
    }

    /// Acquire a permit for the given keyspace id.
    /// Returns None if the waiting requests over the max queue size.
    pub(crate) async fn acquire_permit(&self, keyspace_id: u32) -> Option<Permit> {
        let wait_start = Instant::now_coarse();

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
            return None;
        }

        defer!({
            self.waiting_count.fetch_sub(1, Ordering::SeqCst);
        });

        // Update metrics
        WORKER_LIMITER_WAITING_REQUESTS_COUNTER_VEC
            .with_label_values(&[self.worker_type.as_str()])
            .inc();
        defer!({
            WORKER_LIMITER_WAITING_REQUESTS_COUNTER_VEC
                .with_label_values(&[self.worker_type.as_str()])
                .dec();
        });

        let semaphore = self
            .keyspace_semaphores
            .entry(keyspace_id)
            .or_insert_with(|| {
                let keyspace_concurrency = concurrency(
                    SysQuota::cpu_cores_quota(),
                    self.keyspace_concurrency_factor,
                );
                Arc::new(Semaphore::new(keyspace_concurrency))
            })
            .clone();
        let _keyspace_permit = semaphore.acquire_owned().await.unwrap();
        let global_semaphore = self.global_semaphore.clone();
        let _global_permit = global_semaphore.acquire_owned().await.unwrap();
        WORKER_LIMITER_REQUEST_WAIT_HISTOGRAM
            .with_label_values(&[self.worker_type.as_str()])
            .observe(wait_start.saturating_elapsed().as_secs_f64());
        Some(Permit {
            _global_permit,
            _keyspace_permit,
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
        CompactionLimiterConfig, CoprocessorLimiterConfig, TxnChunkLimiterConfig, WorkerLimiter,
        WorkerType, WriteSstLimiterConfig,
    };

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
                        .flatten()
                        .expect("configured capacity must be immediately available"),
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
                    std::task::Poll::Ready(Some(permit)) => holders.push(permit),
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
            vector_index_concurrency_factor: 1.0,
        };
        config.validate().unwrap();
        assert_eq!(config.keyspace_concurrency_factor, 8.0);
    }

    #[test]
    fn test_coprocessor_limiter_validate_clamp_zero_keyspace_concurrency_factor() {
        let mut config = CoprocessorLimiterConfig {
            global_concurrency_factor: 10.0,
            keyspace_concurrency_factor: 0.0,
            vector_index_concurrency_factor: 1.0,
        };
        config.validate().unwrap();
        assert_eq!(config.keyspace_concurrency_factor, 10.0);
    }

    #[test]
    fn test_coprocessor_limiter_validate_keeps_equal_factors() {
        let mut config = CoprocessorLimiterConfig {
            global_concurrency_factor: 8.0,
            keyspace_concurrency_factor: 8.0,
            vector_index_concurrency_factor: 1.0,
        };
        config.validate().unwrap();
        assert_eq!(config.keyspace_concurrency_factor, 8.0);
    }

    #[test]
    fn test_coprocessor_limiter_validate_rejects_global_over_cap() {
        let mut config = CoprocessorLimiterConfig {
            global_concurrency_factor: 300.0,
            keyspace_concurrency_factor: 32.0,
            vector_index_concurrency_factor: 1.0,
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
                let _permit = if let Some(permit) = worker_limiter.acquire_permit(keyspace_id).await
                {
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
