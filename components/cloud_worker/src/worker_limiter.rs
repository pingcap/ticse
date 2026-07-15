// Copyright 2024 PingCAP, Inc.

use std::{
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use dashmap::DashMap;
use slog_global::warn;
use tikv_util::{config::ReadableDuration, defer, sys::SysQuota, time::Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use crate::metrics::{
    WORKER_LIMITER_LOAD_SATURATION_GAUGE_VEC, WORKER_LIMITER_REQUEST_WAIT_HISTOGRAM,
    WORKER_LIMITER_WAITING_REQUESTS_COUNTER_VEC,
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
#[serde(deny_unknown_fields)]
pub struct CompactionLimiterConfig {
    pub global_concurrency_factor: f64,
    pub max_queue_size: usize,
    pub wait_timeout: ReadableDuration,
}

impl Default for CompactionLimiterConfig {
    fn default() -> Self {
        Self {
            global_concurrency_factor: 6.0,
            max_queue_size: 32,
            wait_timeout: ReadableDuration::secs(5),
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
#[serde(deny_unknown_fields)]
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

/// The type of worker, used for metrics and configuration
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkerType {
    Coprocessor,
    Compaction,
    WriteSst,
}

impl WorkerType {
    /// Get the string representation of the worker type
    pub fn as_str(&self) -> &'static str {
        match self {
            WorkerType::Coprocessor => "coprocessor",
            WorkerType::Compaction => "compaction",
            WorkerType::WriteSst => "write_sst",
        }
    }
}

pub struct Permit {
    global_permit: Option<OwnedSemaphorePermit>,
    _keyspace_permit: OwnedSemaphorePermit,
    load_saturation: LoadSaturation,
}

impl Drop for Permit {
    fn drop(&mut self) {
        drop(self.global_permit.take());
        self.load_saturation.update_metric();
    }
}

#[derive(Clone)]
struct LoadSaturation {
    worker_type: WorkerType,
    global_concurrency_limit: usize,
    global_semaphore: Arc<Semaphore>,
    waiting_count: Arc<AtomicI64>,
}

impl LoadSaturation {
    fn value(&self) -> f64 {
        let available_global_permits = self.global_semaphore.available_permits() as i64;
        let max_running_tasks = self.global_concurrency_limit as i64;
        // `global_semaphore` is created with exactly `global_concurrency_limit` permits
        // and we do not add permits dynamically.
        debug_assert!(available_global_permits <= max_running_tasks);
        let waiting_tasks = self.waiting_count.load(Ordering::Relaxed).max(0);
        let running_tasks = (max_running_tasks - available_global_permits).max(0);
        running_tasks.saturating_add(waiting_tasks) as f64 / max_running_tasks as f64
    }

    fn update_metric(&self) {
        WORKER_LIMITER_LOAD_SATURATION_GAUGE_VEC
            .with_label_values(&[self.worker_type.as_str()])
            .set(self.value());
    }
}

#[derive(Clone)]
pub(crate) struct WorkerLimiter {
    keyspace_concurrency_factor: f64,
    wait_timeout: Duration,
    max_queue_size: u64,

    global_semaphore: Arc<Semaphore>,
    keyspace_semaphores: Arc<DashMap<u32, Arc<Semaphore>>>,
    vector_index_semaphore: Arc<Semaphore>,
    worker_type: WorkerType,
    waiting_count: Arc<AtomicI64>,
    load_saturation: LoadSaturation,
}

const MIN_CONCURRENCY: usize = 2;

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
        let global_concurrency =
            MIN_CONCURRENCY.max((cpu_cores * global_concurrency_factor) as usize);
        let global_semaphore = Arc::new(Semaphore::new(global_concurrency));
        let waiting_count = Arc::new(AtomicI64::new(0));
        let vector_index_concurrency =
            MIN_CONCURRENCY.max((cpu_cores * vector_index_concurrency_factor) as usize);
        let vector_index_semaphore = Arc::new(Semaphore::new(vector_index_concurrency));
        let load_saturation = LoadSaturation {
            worker_type,
            global_concurrency_limit: global_concurrency,
            global_semaphore: global_semaphore.clone(),
            waiting_count: waiting_count.clone(),
        };
        load_saturation.update_metric();
        Self {
            keyspace_concurrency_factor,
            wait_timeout,
            max_queue_size,
            global_semaphore,
            keyspace_semaphores: Arc::new(DashMap::new()),
            vector_index_semaphore,
            worker_type,
            waiting_count,
            load_saturation,
        }
    }
}

impl WorkerLimiter {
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
        self.load_saturation.update_metric();

        defer!({
            self.waiting_count.fetch_sub(1, Ordering::SeqCst);
            self.load_saturation.update_metric();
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
                let keyspace_concurrency = MIN_CONCURRENCY
                    .max((SysQuota::cpu_cores_quota() * self.keyspace_concurrency_factor) as usize);
                Arc::new(Semaphore::new(keyspace_concurrency))
            })
            .clone();
        let _keyspace_permit = semaphore.acquire_owned().await.unwrap();
        let global_semaphore = self.global_semaphore.clone();
        let global_permit = global_semaphore.acquire_owned().await.unwrap();
        let wait_duration = wait_start.saturating_elapsed();
        WORKER_LIMITER_REQUEST_WAIT_HISTOGRAM
            .with_label_values(&[self.worker_type.as_str()])
            .observe(wait_duration.as_secs_f64());
        Some(Permit {
            global_permit: Some(global_permit),
            _keyspace_permit,
            load_saturation: self.load_saturation.clone(),
        })
    }

    pub fn wait_timeout(&self) -> Duration {
        self.wait_timeout
    }

    #[cfg(test)]
    fn global_concurrency_limit(&self) -> usize {
        self.load_saturation.global_concurrency_limit
    }

    #[cfg(test)]
    fn load_saturation(&self) -> f64 {
        self.load_saturation.value()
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

    use tikv_util::sys::SysQuota;

    use crate::worker_limiter::{
        CompactionLimiterConfig, CoprocessorLimiterConfig, WorkerLimiter, WorkerType,
        WriteSstLimiterConfig,
    };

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

    #[test]
    fn test_coprocessor_limiter_load_saturation() {
        let limiter = WorkerLimiter::new(
            6.0,
            2.0,
            1.0,
            Duration::from_secs(u64::MAX),
            i64::MAX as u64,
            WorkerType::Coprocessor,
        );
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(2)
            .build()
            .unwrap();

        assert_eq!(limiter.load_saturation(), 0.0);

        let single_permit = runtime.block_on(limiter.acquire_permit(7)).unwrap();
        let expected_single_load = 1.0 / limiter.global_concurrency_limit() as f64;
        let in_flight = limiter.load_saturation();
        assert!(
            (in_flight - expected_single_load).abs() < f64::EPSILON,
            "unexpected load saturation with one running task: {}",
            in_flight
        );
        drop(single_permit);

        let mut permits = runtime.block_on(async {
            let mut permits = Vec::with_capacity(limiter.global_concurrency_limit());
            for keyspace_id in 0..limiter.global_concurrency_limit() {
                permits.push(limiter.acquire_permit(keyspace_id as u32).await.unwrap());
            }
            permits
        });
        assert_eq!(limiter.load_saturation(), 1.0);

        let queued_limiter = limiter.clone();
        let queued_handle = runtime.spawn(async move {
            queued_limiter
                .acquire_permit(u32::MAX)
                .await
                .expect("queued request should eventually acquire a permit")
        });
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if limiter.load_saturation() > 1.0 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("queued request did not increase load saturation in time");
        });

        assert!(limiter.load_saturation() > 1.0);

        drop(permits.pop());
        let queued_permit = runtime.block_on(queued_handle).unwrap();
        drop(queued_permit);
        drop(permits);

        assert_eq!(limiter.load_saturation(), 0.0);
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
