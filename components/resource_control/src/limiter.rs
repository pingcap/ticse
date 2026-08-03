// Copyright 2025 PingCAP, Inc.

use std::{
    ops::{Add, Deref, Sub},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use arc_swap::ArcSwapOption;
use futures_util::{
    compat::Future01CompatExt,
    future::{self, Either},
};
use tikv_util::{info, timer::GLOBAL_TIMER_HANDLE};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{
    AtomicDuration, AtomicTime, Config, CpuThrottleConfig, CpuThrottleManager, ServiceLimitFetcher,
    ThrottleError, TimeUnit,
    metrics::{
        LOW_PRIORITY_DAG_CONCURRENCY_ADMISSION_TOTAL, LOW_PRIORITY_DAG_CONCURRENCY_IN_USE,
        LOW_PRIORITY_DAG_CONCURRENCY_LIMIT, LOW_PRIORITY_DAG_CONCURRENCY_WAIT_DURATION,
        LOW_PRIORITY_DAG_CONCURRENCY_WAITING,
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(dead_code)]
pub enum Action {
    None,
    ScaleOut,
    Throttle,
    Reject,
}

#[derive(Clone)]
pub struct ReadLimiter {
    pub(crate) core: Arc<ReadLimiterCore>,
}

pub struct ReadLimiterCore {
    pub(crate) dry_run: AtomicBool,
    pub(crate) cpu_throttle_manager: RwLock<Option<Arc<CpuThrottleManager>>>,
    pub(crate) service_limit_fetcher: RwLock<Option<Arc<ServiceLimitFetcher>>>,
    low_priority_dag_concurrency_limiter: ArcSwapOption<LowPriorityDagConcurrencyLimiter>,
}

impl Deref for ReadLimiter {
    type Target = ReadLimiterCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl ReadLimiterCore {
    pub fn new(config: Config) -> Self {
        let max_concurrency = config.cpu_throttle.low_priority_dag_max_concurrency;
        LOW_PRIORITY_DAG_CONCURRENCY_LIMIT.set(i64::try_from(max_concurrency).unwrap_or(i64::MAX));
        Self {
            dry_run: AtomicBool::from(config.dry_run),
            cpu_throttle_manager: RwLock::new(None),
            service_limit_fetcher: RwLock::new(None),
            low_priority_dag_concurrency_limiter: ArcSwapOption::from(
                LowPriorityDagConcurrencyLimiter::from_max_concurrency(max_concurrency),
            ),
        }
    }
}

struct LowPriorityDagConcurrencyLimiter {
    max_concurrency: usize,
    semaphore: Arc<Semaphore>,
}

impl LowPriorityDagConcurrencyLimiter {
    fn from_max_concurrency(max_concurrency: usize) -> Option<Arc<Self>> {
        if max_concurrency == 0 {
            None
        } else {
            Some(Arc::new(Self {
                max_concurrency,
                semaphore: Arc::new(Semaphore::new(max_concurrency)),
            }))
        }
    }

    async fn acquire(
        &self,
        deadline: Instant,
    ) -> Result<LowPriorityDagConcurrencyPermit, LowPriorityDagConcurrencyTimeout> {
        let mut wait_metrics = LowPriorityDagConcurrencyWaitMetrics::new();
        if Instant::now() >= deadline {
            wait_metrics.finish("timeout");
            return Err(LowPriorityDagConcurrencyTimeout);
        }

        let semaphore = self.semaphore.clone();
        let acquire = Box::pin(semaphore.acquire_owned());
        let timeout = Box::pin(GLOBAL_TIMER_HANDLE.delay(deadline).compat());
        let permit = match future::select(acquire, timeout).await {
            Either::Left((permit, _)) => {
                permit.expect("low-priority DAG concurrency semaphore is never closed")
            }
            Either::Right((_timer_result, _)) => {
                wait_metrics.finish("timeout");
                return Err(LowPriorityDagConcurrencyTimeout);
            }
        };
        wait_metrics.finish("success");
        LOW_PRIORITY_DAG_CONCURRENCY_IN_USE.inc();
        Ok(LowPriorityDagConcurrencyPermit { _permit: permit })
    }
}

struct LowPriorityDagConcurrencyWaitMetrics {
    started_at: Instant,
    finished: bool,
}

impl LowPriorityDagConcurrencyWaitMetrics {
    fn new() -> Self {
        LOW_PRIORITY_DAG_CONCURRENCY_WAITING.inc();
        Self {
            started_at: Instant::now(),
            finished: false,
        }
    }

    fn finish(&mut self, result: &'static str) {
        LOW_PRIORITY_DAG_CONCURRENCY_WAITING.dec();
        LOW_PRIORITY_DAG_CONCURRENCY_ADMISSION_TOTAL
            .with_label_values(&[result])
            .inc();
        LOW_PRIORITY_DAG_CONCURRENCY_WAIT_DURATION
            .with_label_values(&[result])
            .observe(self.started_at.elapsed().as_secs_f64());
        self.finished = true;
    }
}

impl Drop for LowPriorityDagConcurrencyWaitMetrics {
    fn drop(&mut self) {
        if !self.finished {
            self.finish("cancelled");
        }
    }
}

/// A permit for one executing local low-priority DAG request.
pub struct LowPriorityDagConcurrencyPermit {
    _permit: OwnedSemaphorePermit,
}

/// The request deadline expired while waiting for a LOW-priority DAG
/// concurrency permit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LowPriorityDagConcurrencyTimeout;

impl Drop for LowPriorityDagConcurrencyPermit {
    fn drop(&mut self) {
        LOW_PRIORITY_DAG_CONCURRENCY_IN_USE.dec();
    }
}

impl ReadLimiter {
    pub fn new(config: Config) -> Self {
        Self {
            core: Arc::new(ReadLimiterCore::new(config)),
        }
    }

    pub(crate) fn update_dry_run(&self, dry_run: bool) {
        self.dry_run.store(dry_run, Relaxed);
    }

    pub(crate) fn low_priority_dag_max_concurrency(&self) -> usize {
        self.low_priority_dag_concurrency_limiter
            .load()
            .as_ref()
            .map_or(0, |limiter| limiter.max_concurrency)
    }

    /// Synchronizes the runtime limiter and its gauge with the desired value.
    ///
    /// Returns whether either runtime state or the gauge needed repair.
    pub(crate) fn update_low_priority_dag_max_concurrency(&self, max_concurrency: usize) -> bool {
        let gauge_value = i64::try_from(max_concurrency).unwrap_or(i64::MAX);
        let gauge_changed = LOW_PRIORITY_DAG_CONCURRENCY_LIMIT.get() != gauge_value;

        let runtime_changed = self.low_priority_dag_max_concurrency() != max_concurrency;
        if runtime_changed {
            self.low_priority_dag_concurrency_limiter.store(
                LowPriorityDagConcurrencyLimiter::from_max_concurrency(max_concurrency),
            );
        }
        LOW_PRIORITY_DAG_CONCURRENCY_LIMIT.set(gauge_value);

        runtime_changed || gauge_changed
    }

    /// Acquires a concurrency permit for a local low-priority DAG request.
    ///
    /// Returns `Ok(None)` when the limiter is disabled. A deadline error means
    /// the request expired while waiting for a permit.
    pub async fn acquire_low_priority_dag_concurrency_permit(
        &self,
        deadline: Instant,
    ) -> Result<Option<LowPriorityDagConcurrencyPermit>, LowPriorityDagConcurrencyTimeout> {
        let limiter = self.low_priority_dag_concurrency_limiter.load_full();
        match limiter {
            Some(limiter) => limiter.acquire(deadline).await.map(Some),
            None => Ok(None),
        }
    }

    /// Returns whether resource control is running without enforcement.
    pub fn is_dry_run(&self) -> bool {
        self.dry_run.load(Relaxed)
    }

    pub fn set_cpu_throttle_manager(&self, manager: Arc<CpuThrottleManager>) {
        info!("set cpu throttle manager");
        let mut guard = self.cpu_throttle_manager.write().unwrap();
        *guard = Some(manager);
    }

    pub fn get_cpu_throttle_manager(&self) -> Option<Arc<CpuThrottleManager>> {
        self.cpu_throttle_manager.read().unwrap().clone()
    }

    pub fn is_cpu_throttle_enabled(&self) -> bool {
        self.cpu_throttle_manager.read().unwrap().is_some()
    }

    pub fn is_low_priority_dag_cpu_throttle_enabled(&self) -> bool {
        self.cpu_throttle_manager
            .read()
            .unwrap()
            .as_ref()
            .map(|manager| manager.is_low_priority_dag_cpu_throttle_enabled())
            .unwrap_or(false)
    }

    pub fn cpu_throttle_refill_interval(&self) -> Option<Duration> {
        self.cpu_throttle_manager
            .read()
            .unwrap()
            .as_ref()
            .map(|manager| Duration::from_millis(manager.refill_interval_ms().max(1)))
    }

    /// Returns the exact refill deadline relevant to a failed CPU allocation.
    pub fn cpu_throttle_allocation_retry_at(
        &self,
        keyspace_id: u32,
        error: &ThrottleError,
    ) -> Option<Instant> {
        self.cpu_throttle_manager
            .read()
            .unwrap()
            .as_ref()
            .map(|manager| manager.allocation_retry_at(keyspace_id, error))
    }

    pub fn set_service_limit_fetcher(&self, fetcher: Arc<ServiceLimitFetcher>) {
        let mut guard = self.service_limit_fetcher.write().unwrap();
        *guard = Some(fetcher);
    }

    /// Hot-update the resident service_limit fetcher's configuration, if one is
    /// installed. Used by config subscription so a fetcher that started dormant
    /// (e.g. boot in tenant cap mode) picks up the current PD config before it
    /// is allowed to apply service limits.
    pub fn reconfigure_service_limit_fetcher(&self, config: &CpuThrottleConfig) {
        if let Some(ref fetcher) = *self.service_limit_fetcher.read().unwrap() {
            fetcher.reconfigure(config);
        }
    }

    pub fn register_keyspace_for_service_limit(&self, keyspace_id: u32) {
        if self
            .cpu_throttle_manager
            .read()
            .unwrap()
            .as_ref()
            .map(|manager| manager.tenant_cap_enabled())
            .unwrap_or(false)
        {
            return;
        }
        if let Some(ref fetcher) = *self.service_limit_fetcher.read().unwrap() {
            fetcher.register_keyspace(keyspace_id);
        }
    }

    pub fn try_allocate_cpu(
        &self,
        keyspace_id: u32,
        estimated_cpu_us: u64,
        request_deadline: Instant,
    ) -> Result<crate::CpuTokenHandle, ThrottleError> {
        let guard = self.cpu_throttle_manager.read().unwrap();
        if let Some(ref manager) = *guard {
            manager.try_allocate(keyspace_id, estimated_cpu_us, request_deadline)
        } else {
            // CPU throttling not enabled - return a no-op token handle
            Ok(crate::CpuTokenHandle {
                keyspace_id,
                allocated_us: std::sync::atomic::AtomicU64::new(estimated_cpu_us),
                keyspace_allocated_us: std::sync::atomic::AtomicU64::new(0),
                global_allocated_us: std::sync::atomic::AtomicU64::new(0),
                actual_used_us: std::sync::atomic::AtomicU64::new(0),
                global_bucket: Arc::new(crate::CpuTokenBucket::new(
                    u64::MAX,
                    u64::MAX,
                    Duration::from_millis(100),
                    0, // interval_allocation_limit (0 = disabled)
                )),
                keyspace_bucket: None,
                low_priority_bucket: None,
                keyspace_inflight_allocated_us: None,
                low_priority_allocated_us: std::sync::atomic::AtomicU64::new(0),
                low_priority_inflight_allocated_us: None,
                is_burst: std::sync::atomic::AtomicBool::new(false),
                request_deadline,
                skip_throttle: true,
                keyspace_burst_allowed: true,
                cpu_usage_monitor: None,
                config: None,
                adaptive_estimator: None,
                burst_usage_token: None,
                burst_usage_tracker: None,
                last_dynamic_burst_log: Some(Arc::new(RwLock::new(Instant::now()))),
                last_periodic_allocation_log: Some(Arc::new(RwLock::new(Instant::now()))),
            })
        }
    }

    pub fn try_allocate_low_priority_dag_cpu(
        &self,
        keyspace_id: u32,
        estimated_cpu_us: u64,
        request_deadline: Instant,
    ) -> Result<crate::CpuTokenHandle, ThrottleError> {
        let guard = self.cpu_throttle_manager.read().unwrap();
        if let Some(ref manager) = *guard {
            manager.try_allocate_low_priority_dag(keyspace_id, estimated_cpu_us, request_deadline)
        } else {
            self.try_allocate_cpu(keyspace_id, estimated_cpu_us, request_deadline)
        }
    }

    /// Get the estimated CPU time per request for a keyspace
    /// Returns the configured value if CPU throttling is enabled, otherwise
    /// returns default value
    pub fn get_estimated_cpu_per_request_us(&self, keyspace_id: u32) -> u64 {
        let guard = self.cpu_throttle_manager.read().unwrap();
        if let Some(ref manager) = *guard {
            manager.get_estimated_cpu_per_request_us(keyspace_id)
        } else {
            // Return default value when CPU throttling is not enabled
            1000 // 1ms default
        }
    }

    /// Get the estimated CPU time per low-priority DAG request for a keyspace.
    pub fn get_estimated_cpu_per_low_priority_dag_request_us(&self, keyspace_id: u32) -> u64 {
        let guard = self.cpu_throttle_manager.read().unwrap();
        if let Some(ref manager) = *guard {
            manager.get_estimated_cpu_per_low_priority_dag_request_us(keyspace_id)
        } else {
            1000
        }
    }
}

#[derive(Clone)]
pub struct TransferLeaderLimiter {
    pub(crate) core: Arc<TransferLeaderLimiterCore>,
}

pub struct TransferLeaderLimiterCore {
    pub(crate) enabled: AtomicBool,
    rate_limiter: UniformLimiter,
    last_time: AtomicTime,
    stats_interval: AtomicDuration,
    last_rate: AtomicU64,
}

impl Deref for TransferLeaderLimiter {
    type Target = TransferLeaderLimiterCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl TransferLeaderLimiterCore {
    pub fn new(config: Config) -> Self {
        let rate_limiter = UniformLimiter::new(config.max_transfer_leader_per_second);
        Self {
            enabled: AtomicBool::from(config.get_transfer_leader_enabled()),
            last_time: AtomicTime::new(Instant::now(), TimeUnit::Millisecond),
            stats_interval: AtomicDuration::new(
                config.limiter_stats_interval.0,
                TimeUnit::Millisecond,
            ),
            rate_limiter,
            last_rate: AtomicU64::default(),
        }
    }
}

impl TransferLeaderLimiter {
    pub fn new(config: Config) -> Self {
        Self {
            core: Arc::new(TransferLeaderLimiterCore::new(config)),
        }
    }

    pub(crate) fn update_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Relaxed);
    }

    pub(crate) fn get_enabled(&self) -> bool {
        self.enabled.load(Relaxed)
    }

    pub(crate) fn update_stats_interval(&self, stats_interval: Duration) {
        self.stats_interval.store(stats_interval);
    }

    pub(crate) fn update_limit(&self, speed_limit: u64) {
        self.rate_limiter.set_speed_limit(speed_limit);
        self.update_statistics();
    }

    pub fn allow(&self) -> bool {
        if !self.get_enabled() {
            return true;
        }
        let allow = self.rate_limiter.allow(1);

        self.update_statistics(); // TODO: Remove this line after implementing dynamic speed adjustment.
        allow
    }

    fn update_statistics(&self) {
        let last_time = self.last_time.load();
        let dur = last_time.elapsed();
        if dur < self.stats_interval.load() {
            return;
        }
        self.last_time.store(Instant::now());
        let transfer_leader = self.rate_limiter.total_bytes_consumed() as f64;
        self.rate_limiter.reset_statistics();
        let rate = transfer_leader / dur.as_secs_f64();
        info!("resource control update_statistics dur {:?}", dur;
            "transfer_leader" => transfer_leader,
            "rate" => rate,
        );
        self.last_rate.store(rate as u64, Relaxed)
    }

    pub fn rate(&self) -> u64 {
        self.last_rate.load(Relaxed)
    }
}

/// Lock-free, non-blocking, uniform rate limiter.
/// Ensures smooth execution by rejecting requests if they arrive too early.
///
/// - rate_bytes_per_sec: throughput in bytes/sec
pub struct UniformLimiter {
    rate_bytes_per_sec: AtomicU64,
    allowed_time: AtomicTime,
    total_bytes_consumed: AtomicU64,
}

impl UniformLimiter {
    pub fn new(rate_bytes_per_sec: u64) -> Self {
        assert!(rate_bytes_per_sec > 0);
        let base = Instant::now();
        Self {
            rate_bytes_per_sec: AtomicU64::new(rate_bytes_per_sec),
            allowed_time: AtomicTime::new(base, TimeUnit::Nanosecond),
            total_bytes_consumed: AtomicU64::default(),
        }
    }

    fn bytes_to_dur(rate_bytes_per_sec: u64, bytes: u64) -> Duration {
        let secs: f64 = if rate_bytes_per_sec == 0 || bytes == 0 {
            0.0
        } else {
            bytes as f64 / rate_bytes_per_sec as f64
        };
        Duration::from_secs_f64(secs)
    }

    /// Dynamically changes the speed limit. The new limit applies to all clones
    /// of this instance.
    pub fn set_speed_limit(&self, speed_limit: u64) {
        debug_assert!(speed_limit > 0, "speed limit must be positive");
        self.rate_bytes_per_sec.store(speed_limit, Relaxed);
    }

    /// Non-blocking check. Returns true if request can proceed immediately,
    /// false if it arrives too early (would break uniform pacing).
    pub fn allow(&self, bytes: u64) -> bool {
        if bytes == 0 {
            return true;
        }
        self.total_bytes_consumed
            .fetch_add(bytes, Ordering::Relaxed);
        let now = Instant::now();
        let duration = UniformLimiter::bytes_to_dur(self.rate_bytes_per_sec.load(Relaxed), bytes);
        let mut allowed = self.allowed_time.load();
        loop {
            if now < allowed {
                // Too early, must reject to maintain smoothness
                return false;
            }
            let scheduled_end = allowed.add(duration).max(now.sub(duration));
            match self.allowed_time.compare_exchange(allowed, scheduled_end) {
                Some(current) => {
                    allowed = current;
                }
                None => {
                    return true;
                }
            }
        }
    }

    /// Obtains the total number of bytes consumed by this limiter so far.
    ///
    /// If more than `usize::MAX` bytes have been consumed, the count will wrap
    /// around.
    pub fn total_bytes_consumed(&self) -> usize {
        self.total_bytes_consumed.load(Ordering::Relaxed) as usize
    }

    /// Resets the total number of bytes consumed to 0.
    pub fn reset_statistics(&self) {
        self.total_bytes_consumed.store(0, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use std::thread::sleep;

    use super::*;

    #[test]
    fn test_uniform_limiter() {
        let limiter = UniformLimiter::new(1000); // ~1000 bytes/sec

        // First request should pass.
        assert!(limiter.allow(100));

        // Immediate second request likely rejected (too soon).
        assert!(!limiter.allow(100));

        // After enough time passes, allow again.
        sleep(Duration::from_millis(100));
        assert!(limiter.allow(100));

        sleep(Duration::from_millis(100));
        assert!(limiter.allow(200));

        // Request rejected due to insufficient wait time.
        sleep(Duration::from_millis(100));
        assert!(!limiter.allow(100));

        // After enough time passes, allow again.
        sleep(Duration::from_millis(100));
        assert!(limiter.allow(100));

        assert!(!limiter.allow(100));
        sleep(Duration::from_millis(100));

        for i in 10..30 {
            assert!(limiter.allow(i));
            sleep(Duration::from_millis(i));
        }
    }

    #[tokio::test]
    async fn test_low_priority_dag_concurrency_limiter() {
        let mut config = Config::default();
        config.cpu_throttle.low_priority_dag_max_concurrency = 1;
        let limiter = ReadLimiter::new(config);

        let first = limiter
            .acquire_low_priority_dag_concurrency_permit(Instant::now() + Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        let second = limiter
            .acquire_low_priority_dag_concurrency_permit(Instant::now() + Duration::from_millis(20))
            .await;
        assert!(second.is_err());

        drop(first);
        let next = limiter
            .acquire_low_priority_dag_concurrency_permit(Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
        assert!(next.is_some());
        drop(next);

        limiter.update_low_priority_dag_max_concurrency(0);
        let disabled = limiter
            .acquire_low_priority_dag_concurrency_permit(Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
        assert!(disabled.is_none());
    }

    #[test]
    fn test_low_priority_dag_hot_update_does_not_wait_for_reader_snapshot() {
        let mut config = Config::default();
        config.cpu_throttle.low_priority_dag_max_concurrency = 0;
        let limiter = ReadLimiter::new(config);
        let reader_snapshot = limiter.low_priority_dag_concurrency_limiter.load();
        assert!(reader_snapshot.is_none());

        assert!(limiter.update_low_priority_dag_max_concurrency(8));
        assert_eq!(limiter.low_priority_dag_max_concurrency(), 8);

        // The old snapshot remains valid without blocking the runtime switch.
        assert!(reader_snapshot.is_none());
    }

    #[test]
    fn test_low_priority_dag_concurrency_wait_without_tokio_runtime() {
        let mut config = Config::default();
        config.cpu_throttle.low_priority_dag_max_concurrency = 1;
        let limiter = ReadLimiter::new(config);

        let first = tikv_util::future::block_on_timeout(
            limiter.acquire_low_priority_dag_concurrency_permit(
                Instant::now() + Duration::from_secs(1),
            ),
            Duration::from_secs(2),
        )
        .unwrap()
        .unwrap()
        .unwrap();

        let second = tikv_util::future::block_on_timeout(
            limiter.acquire_low_priority_dag_concurrency_permit(
                Instant::now() + Duration::from_millis(20),
            ),
            Duration::from_secs(2),
        )
        .unwrap();
        assert!(second.is_err());
        drop(first);
    }
}
