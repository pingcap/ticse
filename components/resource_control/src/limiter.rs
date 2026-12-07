// Copyright 2025 PingCAP, Inc.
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
    ops::{Add, Deref, Sub},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use tikv_util::info;

use crate::{
    AtomicDuration, AtomicTime, Config, CpuThrottleConfig, CpuThrottleManager, ServiceLimitFetcher,
    ThrottleError, TimeUnit,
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
    startup_max_read_cpu_ratio: f64,
    pub(crate) cpu_throttle_manager: RwLock<Option<Arc<CpuThrottleManager>>>,
    pub(crate) service_limit_fetcher: RwLock<Option<Arc<ServiceLimitFetcher>>>,
}

impl Deref for ReadLimiter {
    type Target = ReadLimiterCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl ReadLimiterCore {
    pub fn new(config: Config) -> Self {
        Self {
            dry_run: AtomicBool::from(config.dry_run),
            startup_max_read_cpu_ratio: config.max_read_cpu_ratio(),
            cpu_throttle_manager: RwLock::new(None),
            service_limit_fetcher: RwLock::new(None),
        }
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

    /// Returns whether resource control is running without enforcement.
    pub fn is_dry_run(&self) -> bool {
        self.dry_run.load(Relaxed)
    }

    pub fn set_cpu_throttle_manager(&self, manager: Arc<CpuThrottleManager>) {
        info!("set cpu throttle manager");
        manager.initialize_fair_max_read_cpu_ratio(self.startup_max_read_cpu_ratio);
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
                keyspace_inflight_state: None,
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
    voluntary_limiter: UniformLimiter,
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
            voluntary_limiter: UniformLimiter::new(config.max_transfer_leader_per_second),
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
        self.voluntary_limiter.set_speed_limit(speed_limit);
        self.update_statistics();
    }

    pub fn allow(&self) -> bool {
        if !self.get_enabled() {
            return true;
        }
        let allow = self.rate_limiter.allow(1);
        if allow {
            // PD may overtake a probe. Charge its slot unconditionally so
            // future probes wait for both transfers.
            self.voluntary_limiter.consume(1, true);
        }

        self.update_statistics(); // TODO: Remove this line after implementing dynamic speed adjustment.
        allow
    }

    /// Limits elective probes without consuming the allowance for PD commands.
    pub fn allow_voluntary(&self) -> bool {
        !self.get_enabled() || self.voluntary_limiter.allow(1)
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
        self.consume(bytes, false)
    }

    // A priority operation already admitted elsewhere advances the same
    // schedule even when ordinary work would have to wait.
    fn consume(&self, bytes: u64, already_admitted: bool) -> bool {
        if bytes == 0 {
            return true;
        }
        self.total_bytes_consumed
            .fetch_add(bytes, Ordering::Relaxed);
        let now = Instant::now();
        let duration = UniformLimiter::bytes_to_dur(self.rate_bytes_per_sec.load(Relaxed), bytes);
        let mut allowed = self.allowed_time.load();
        loop {
            if now < allowed && !already_admitted {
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
    fn test_voluntary_leader_probe_preserves_pd_allowance() {
        let config = Config {
            enabled: true,
            transfer_leader_enabled: true,
            max_transfer_leader_per_second: 1,
            ..Default::default()
        };
        let limiter = TransferLeaderLimiter::new(config.clone());
        assert!(limiter.allow_voluntary());
        assert!(!limiter.allow_voluntary());
        let after_probe = limiter.voluntary_limiter.allowed_time.load();
        assert!(limiter.allow());
        assert_eq!(
            limiter.voluntary_limiter.allowed_time.load(),
            after_probe + Duration::from_secs(1)
        );
        assert!(!limiter.allow());

        let limiter = TransferLeaderLimiter::new(config);
        assert!(limiter.allow());
        assert!(!limiter.allow_voluntary());
    }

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
}
