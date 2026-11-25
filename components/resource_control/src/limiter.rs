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
    ops::Deref,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use tikv_util::info;

use crate::{
    Config, CpuThrottleConfig, CpuThrottleManager, ServiceLimitFetcher,
    TARGET_TRANSFER_LEADER_ADMISSION_PRESSURE, TARGET_TRANSFER_LEADER_ADMISSION_REJECTED_TOTAL,
    TARGET_TRANSFER_LEADER_RATE_PER_MINUTE, ThrottleError,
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

const TRANSFER_SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
const TRANSFER_PROBE_INTERVAL: Duration = Duration::from_secs(60);

/// Store-wide incoming-Leader pacing driven by resource pressure. Successful
/// grants enable healthy acceleration; retries and idle samples add no credit.
/// Already admitted persistence fences finish without another allowance.
#[derive(Clone)]
pub struct TargetTransferLeaderLimiter(Arc<Mutex<LeaderTransferState>>);

struct LeaderTransferState {
    config: Config,
    transfer_timeout: Duration,
    last_sample: Instant,
    last_refill: Instant,
    last_admission: Option<Instant>,
    reason: Option<&'static str>,
    rate: f64,
    tokens: f64,
    admitted_since_sample: bool,
    healthy_samples: u8,
}

impl LeaderTransferState {
    fn new(config: Config, transfer_timeout: Duration, now: Instant) -> Self {
        let mut state = Self {
            config,
            transfer_timeout,
            last_sample: now,
            last_refill: now,
            last_admission: None,
            reason: Some("unknown"),
            rate: 0.0,
            tokens: 1.0,
            admitted_since_sample: false,
            healthy_samples: 0,
        };
        state.rate = state.starting_rate();
        state
    }

    fn interval(&self) -> Duration {
        self.config.stats_interval.0.max(TRANSFER_SAMPLE_INTERVAL)
    }

    fn max_rate(&self) -> f64 {
        self.config.max_incoming_leaders_per_minute.max(1) as f64 / 60.0
    }

    fn starting_rate(&self) -> f64 {
        self.max_rate().min(1.0 / self.interval().as_secs_f64())
    }

    fn probe_rate(&self) -> f64 {
        self.max_rate()
            .min(1.0 / TRANSFER_PROBE_INTERVAL.as_secs_f64())
    }

    fn pressured(&self) -> bool {
        self.reason.is_some_and(|reason| reason != "unknown")
    }

    fn capacity(&self) -> f64 {
        if self.pressured() {
            1.0
        } else {
            // A fractional allowance preserves progress at low configured rates.
            1.0 + self.rate * self.interval().as_secs_f64()
        }
    }

    fn refill(&mut self, now: Instant) {
        self.tokens = (self.tokens
            + now
                .saturating_duration_since(self.last_refill)
                .as_secs_f64()
                * self.rate)
            .min(self.capacity());
        self.last_refill = now;
    }

    fn trim_credit(&mut self) {
        self.tokens = self.tokens.min(self.capacity());
    }

    // Missing observations never increase the rate or release a pressure latch.
    fn missing_sample(&mut self) {
        self.healthy_samples = 0;
        if !self.pressured() {
            self.reason = Some("unknown");
            self.rate = self.rate.min(self.starting_rate());
        }
        self.trim_credit();
    }

    fn set_pressure(&mut self, reason: &'static str) {
        if !self.pressured() {
            // Discard the normal burst once, while preserving later probe refill.
            self.tokens = 0.0;
        }
        self.reason = Some(reason);
        self.rate = self.probe_rate();
        self.healthy_samples = 0;
        self.admitted_since_sample = false;
        self.trim_credit();
    }

    fn reset_idle(&mut self, now: Instant) {
        if self.pressured() {
            return;
        }
        let idle_timeout = self.transfer_timeout.max(self.interval().saturating_mul(2));
        if self
            .last_admission
            .is_none_or(|last| now.saturating_duration_since(last) >= idle_timeout)
        {
            self.rate = self.rate.min(self.starting_rate());
            // Do not gift a new starting allowance on repeated idle resets.
            self.tokens = self.tokens.min(1.0);
        }
    }

    fn observe(&mut self, reason: Option<&'static str>, headroom: f64, now: Instant) {
        self.refill(now);
        let elapsed = now.saturating_duration_since(self.last_sample);
        if let Some(reason) = reason.filter(|reason| *reason != "unknown") {
            self.set_pressure(reason);
            if elapsed >= self.interval() {
                self.last_sample = now;
            }
            return;
        }
        // Repeated or queued short ticks cannot advance growth or recovery.
        if elapsed < self.interval() {
            return;
        }
        self.last_sample = now;
        let had_admission = std::mem::take(&mut self.admitted_since_sample);
        if reason.is_some() || !headroom.is_finite() || elapsed > self.interval().saturating_mul(2)
        {
            self.missing_sample();
            return;
        }
        let headroom = headroom.clamp(0.0, 1.0);
        let ceiling = (self.max_rate() * headroom).max(self.probe_rate());
        if self.pressured() {
            self.healthy_samples += 1;
            if self.healthy_samples < 2 {
                return;
            }
            self.reason = None;
            self.healthy_samples = 0;
            self.rate = self.starting_rate().min(ceiling);
        } else if self.reason.take().is_some() {
            self.rate = self.starting_rate().min(ceiling);
        } else if self.rate > ceiling {
            self.rate = ceiling;
        } else if had_admission {
            self.rate = (self.rate * (1.0 + headroom)).min(ceiling);
        }
        self.reset_idle(now);
        self.trim_credit();
    }

    fn admit(&mut self, pressure: Option<&'static str>, now: Instant) -> Result<(), &'static str> {
        self.refill(now);
        if let Some(reason) = pressure.filter(|reason| *reason != "unknown") {
            // A fast request-path veto is not a new CPU/execution observation.
            self.set_pressure(reason);
        } else if pressure.is_some()
            || now.saturating_duration_since(self.last_sample) > self.interval().saturating_mul(2)
        {
            self.missing_sample();
        }
        self.reset_idle(now);
        if self.tokens < 1.0 {
            return Err(self.reason.unwrap_or("rate_limit"));
        }
        self.tokens -= 1.0;
        self.last_admission = Some(now);
        self.admitted_since_sample = true;
        Ok(())
    }

    fn update_config(&mut self, config: &Config, now: Instant) {
        let enabled = config.get_transfer_leader_enabled();
        if enabled != self.config.get_transfer_leader_enabled() {
            *self = Self::new(config.clone(), self.transfer_timeout, now);
            if !enabled {
                self.tokens = 0.0;
            }
        } else {
            // Settle elapsed time under the old rate and old burst capacity.
            self.refill(now);
            self.config = config.clone();
            self.rate = self.rate.min(self.max_rate());
            if self.reason == Some("unknown") {
                self.rate = self.rate.min(self.starting_rate());
            }
            self.trim_credit();
        }
    }

    fn publish(&self) {
        TARGET_TRANSFER_LEADER_RATE_PER_MINUTE.set(if self.config.get_transfer_leader_enabled() {
            self.rate * 60.0
        } else {
            0.0
        });
        TARGET_TRANSFER_LEADER_ADMISSION_PRESSURE
            .with_label_values(&["unknown"])
            .set(i64::from(
                self.config.get_transfer_leader_enabled() && self.reason == Some("unknown"),
            ));
    }
}

impl TargetTransferLeaderLimiter {
    /// Starts at one transfer per sample, capped by the configured maximum.
    /// The existing Raft transfer timeout also bounds idle rate history.
    pub fn new(config: Config, transfer_timeout: Duration) -> Self {
        let limiter = Self(Arc::new(Mutex::new(LeaderTransferState::new(
            config,
            transfer_timeout,
            Instant::now(),
        ))));
        limiter.0.lock().unwrap().publish();
        limiter
    }

    /// Returns the minimum cadence for complete resource observations.
    pub fn sampling_interval(&self) -> Duration {
        self.0.lock().unwrap().interval()
    }

    fn admit(&self, pressure: Option<&'static str>) -> bool {
        let mut state = self.0.lock().unwrap();
        if !state.config.get_transfer_leader_enabled() {
            return true;
        }
        let result = state.admit(pressure, Instant::now());
        state.publish();
        if let Err(reason) = result {
            TARGET_TRANSFER_LEADER_ADMISSION_REJECTED_TOTAL
                .with_label_values(&[reason])
                .inc();
        }
        result.is_ok()
    }

    /// Consumes one allowance shared by all ordinary incoming transfers.
    pub fn allow(&self) -> bool {
        self.admit(None)
    }

    /// Applies an existing Store-wide hard-pressure guard before admission.
    /// Rechecks preserve probe progress and never refresh resource timestamps.
    pub fn allow_when_pressured(&self, reason: &'static str) -> bool {
        self.admit(Some(reason))
    }

    /// Updates pacing from a complete resource observation. Real pressure
    /// acts immediately; growth and recovery require distinct full samples.
    pub fn observe_pressure(&self, reason: Option<&'static str>, headroom: f64) {
        let mut state = self.0.lock().unwrap();
        if !state.config.get_transfer_leader_enabled() {
            return;
        }
        state.observe(reason, headroom, Instant::now());
        state.publish();
    }

    /// Updates the ceiling without minting credit. Explicit re-enabling starts
    /// a new small pacing budget; pressure otherwise survives configuration.
    pub fn update_config(&self, config: &Config) {
        let mut state = self.0.lock().unwrap();
        state.update_config(config, Instant::now());
        state.publish();
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Barrier, thread, time::Instant};

    use super::*;

    fn config() -> Config {
        Config {
            enabled: true,
            transfer_leader_enabled: true,
            ..Config::default()
        }
    }
    fn target_state(config: Config, now: Instant) -> LeaderTransferState {
        LeaderTransferState::new(config, Duration::from_secs(10), now)
    }

    fn admit_all(state: &mut LeaderTransferState, now: Instant) -> usize {
        (0..256)
            .take_while(|_| state.admit(None, now).is_ok())
            .count()
    }

    #[test]
    fn test_target_transfer_leader_ramp_requires_grants_and_respects_headroom() {
        let base = Instant::now();
        let mut idle = target_state(config(), base);
        for second in 1..=20 {
            idle.observe(None, 1.0, base + Duration::from_secs(second));
        }
        assert_eq!(idle.rate, 1.0);
        assert_eq!(idle.tokens, 1.0);

        let mut state = target_state(config(), base);
        state.admit(None, base).unwrap();
        for (second, expected) in (1..=7).zip([1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0]) {
            let now = base + Duration::from_secs(second);
            state.observe(None, 1.0, now);
            assert_eq!(state.rate, expected);
            state.admit(None, now).unwrap();
        }
        state.observe(None, 0.1, base + Duration::from_secs(8));
        assert!((state.rate - 6.4).abs() < f64::EPSILON * 8.0);
        // No grant in the previous sample means no upward step.
        state.observe(None, 1.0, base + Duration::from_secs(9));
        assert!((state.rate - 6.4).abs() < f64::EPSILON * 8.0);
    }

    #[test]
    fn test_target_transfer_leader_rate_changes_and_idle_do_not_mint_credit() {
        let base = Instant::now();
        let mut state = target_state(config(), base);
        state.reason = None;
        state.admit(None, base).unwrap();
        let first = base + TRANSFER_SAMPLE_INTERVAL;
        state.observe(None, 1.0, first);
        assert_eq!(state.rate, 2.0);
        assert_eq!(admit_all(&mut state, first), 1);
        state.observe(None, 1.0, first);
        assert_eq!(state.rate, 2.0);
        assert_eq!(admit_all(&mut state, first), 0);
        let second = first + TRANSFER_SAMPLE_INTERVAL;
        state.observe(None, 1.0, second);
        assert_eq!(state.rate, 4.0);
        assert_eq!(admit_all(&mut state, second), 2);
        for second in 3..=20 {
            state.observe(None, 1.0, base + Duration::from_secs(second));
        }
        assert_eq!(state.rate, 1.0);
        let now = base + Duration::from_secs(20);
        assert_eq!(admit_all(&mut state, now), 1);
        assert_eq!(admit_all(&mut state, now), 0);
    }

    #[test]
    fn test_target_transfer_leader_fast_pressure_preserves_probe_and_recovery() {
        let base = Instant::now();
        let mut state = target_state(config(), base);
        state.reason = None;
        state.rate = 64.0;
        state.tokens = 64.0;
        assert_eq!(state.admit(Some("cpu"), base), Err("cpu"));
        assert_eq!(state.tokens, 0.0);
        for second in 1..=120 {
            let now = base + Duration::from_secs(second);
            let last_sample = state.last_sample;
            assert_eq!(state.admit(Some("flow"), now).is_ok(), second % 60 == 0);
            assert_eq!(state.last_sample, last_sample);
            // Missing resource data cannot release a known-pressure latch.
            state.observe(Some("unknown"), 0.5, now);
            assert!(state.pressured());
            assert_eq!(state.healthy_samples, 0);
        }
        let first = base + Duration::from_secs(121);
        state.observe(None, 0.5, first);
        state.observe(None, 0.5, first);
        state.observe(None, 0.5, first + Duration::from_millis(500));
        assert!(state.pressured());
        assert_eq!(state.healthy_samples, 1);
        let recovered = base + Duration::from_secs(122);
        state.observe(None, 0.5, recovered);
        assert_eq!(state.reason, None);
        assert_eq!(state.rate, 1.0);
        assert_eq!(state.admit(None, recovered), Err("rate_limit"));
        state
            .admit(None, recovered + TRANSFER_SAMPLE_INTERVAL)
            .unwrap();
    }

    #[test]
    fn test_target_transfer_leader_missing_data_never_speeds_up() {
        let base = Instant::now();
        for rate in [0.05_f64, 64.0] {
            let mut state = target_state(config(), base);
            state.reason = None;
            state.rate = rate;
            state.tokens = 0.0;
            let stale = base + Duration::from_secs(3);
            let _ = state.admit(None, stale);
            assert_eq!(state.reason, Some("unknown"));
            assert_eq!(state.rate, rate.min(1.0));
            assert_eq!(state.last_sample, base);
            state.observe(None, 1.0, stale + TRANSFER_SAMPLE_INTERVAL);
            assert_eq!(state.reason, Some("unknown"));
            state.observe(None, 1.0, stale + TRANSFER_SAMPLE_INTERVAL * 2);
            assert_eq!(state.reason, None);
            assert_eq!(state.rate, 1.0);
        }

        let mut state = target_state(config(), base);
        state.observe(Some("read_pool"), 0.0, base);
        state.observe(None, 1.0, base + TRANSFER_SAMPLE_INTERVAL);
        assert_eq!(state.healthy_samples, 1);
        state.observe(None, 1.0, base + TRANSFER_SAMPLE_INTERVAL * 4);
        assert!(state.pressured());
        assert_eq!(state.healthy_samples, 0);
        for second in [5, 6] {
            state.observe(None, 1.0, base + TRANSFER_SAMPLE_INTERVAL * second);
        }
        assert_eq!(state.reason, None);
    }

    #[test]
    fn test_target_transfer_leader_low_ceiling_survives_idle_and_config_refresh() {
        let base = Instant::now();
        let mut cfg = config();
        cfg.max_incoming_leaders_per_minute = 1;
        let mut state = target_state(cfg.clone(), base);
        state.admit(None, base).unwrap();
        for second in 1..=180 {
            let now = base + Duration::from_secs(second);
            state.observe(None, 1.0, now);
            state.update_config(&cfg, now);
            assert_eq!(admit_all(&mut state, now), usize::from(second % 60 == 0));
            assert_eq!(state.rate, 1.0 / 60.0);
        }
        // A long sampling interval must not stretch the pressure probe clock.
        cfg.stats_interval.0 = Duration::from_secs(120);
        let mut state = target_state(cfg, base);
        assert_eq!(state.admit(Some("cpu"), base), Err("cpu"));
        state
            .admit(Some("cpu"), base + TRANSFER_PROBE_INTERVAL)
            .unwrap();
    }

    #[test]
    fn test_target_transfer_leader_config_changes_keep_credit_and_sample_age() {
        let base = Instant::now();
        let mut cfg = config();
        let mut state = target_state(cfg.clone(), base);
        state.reason = None;
        state.rate = 8.0;
        state.tokens = 0.0;
        let now = base + Duration::from_millis(500);
        cfg.max_incoming_leaders_per_minute = 60;
        state.update_config(&cfg, now);
        assert_eq!(state.rate, 1.0);
        assert_eq!(state.tokens, 2.0);
        assert_eq!(state.last_sample, base);
        cfg.max_incoming_leaders_per_minute = 3840;
        cfg.stats_interval.0 = Duration::from_millis(10);
        state.update_config(&cfg, now);
        assert_eq!(state.interval(), TRANSFER_SAMPLE_INTERVAL);
        assert_eq!(state.rate, 1.0);
        assert_eq!(state.tokens, 2.0);
        state.set_pressure("memory");
        state.update_config(&cfg, now);
        assert_eq!(state.reason, Some("memory"));
        assert_eq!(state.tokens, 0.0);
        cfg.transfer_leader_enabled = false;
        state.update_config(&cfg, now);
        assert_eq!(state.tokens, 0.0);
        cfg.transfer_leader_enabled = true;
        state.update_config(&cfg, now);
        assert_eq!(state.tokens, 1.0);
        assert_eq!(state.reason, Some("unknown"));
    }

    #[test]
    fn test_target_transfer_leader_concurrent_sources_share_one_allowance() {
        let mut cfg = config();
        let limiter = TargetTransferLeaderLimiter::new(cfg.clone(), Duration::from_secs(10));
        let barrier = Barrier::new(8);
        let allowed = std::sync::atomic::AtomicUsize::new(0);
        thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    barrier.wait();
                    allowed.fetch_add(usize::from(limiter.allow()), Relaxed);
                });
            }
        });
        assert_eq!(allowed.load(Relaxed), 1);
        cfg.max_incoming_leaders_per_minute = 1;
        limiter.update_config(&cfg);
        assert!(!limiter.allow());
        cfg.transfer_leader_enabled = false;
        limiter.update_config(&cfg);
        assert!(limiter.allow());
        cfg.transfer_leader_enabled = true;
        limiter.update_config(&cfg);
        assert!(limiter.allow());
        assert!(!limiter.allow());
    }

    #[test]
    fn test_target_transfer_leader_idle_regions_progress_and_late_pressure_stops_grants() {
        let base = Instant::now();
        let mut cfg = config();
        cfg.stats_interval.0 = Duration::from_millis(10);
        let mut state = target_state(cfg, base);
        let mut admitted = 0;
        let mut completed = None;
        // A batch retries every two seconds without any business-load feedback.
        for second in 0..=60 {
            let now = base + Duration::from_secs(second);
            state.observe(None, 0.8, now);
            if second % 2 == 0 {
                while admitted < 768 && state.admit(None, now).is_ok() {
                    admitted += 1;
                }
            }
            completed = completed.or((admitted == 768).then_some(second));
        }
        assert!(completed.is_some_and(|second| second < 60));
        // A later business burst closes new grants after the whole batch was approved.
        let now = base + Duration::from_secs(60);
        state.observe(Some("cpu"), 0.0, now);
        assert_eq!(admit_all(&mut state, now), 0);
        for second in 61..=120 {
            let now = base + Duration::from_secs(second);
            state.observe(Some("cpu"), 0.0, now);
            assert_eq!(admit_all(&mut state, now), usize::from(second == 120));
        }
    }
}
