// Copyright 2025 PingCAP, Inc.

use std::{
    collections::{HashMap, VecDeque},
    ops::{Add, Deref, Sub},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicI64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use dashmap::DashMap;
use tikv_util::{deadline::DeadlineError, error, info};

use crate::{
    ACTIVE_KEYSPACE_READ_BYTES, AtomicDuration, AtomicTime, Config, CpuThrottleConfig,
    CpuThrottleManager, ServiceLimitFetcher, TARGET_TRANSFER_LEADER_ADMISSION_PRESSURE,
    TARGET_TRANSFER_LEADER_ADMISSION_REJECTED_TOTAL, TARGET_TRANSFER_LEADER_RATE_PER_MINUTE,
    ThrottleError, TimeUnit, metrics::keyspace_label,
};

const MIN_WAIT_TIME_INTERVAL: Duration = Duration::from_millis(1);

pub const MAX_WAIT_TIME: Duration = Duration::from_millis(50);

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
    /// Whether the pre-fairness per-keyspace QPS/bytes limiter is allowed for
    /// this process. This is fixed at startup so an online resource-control
    /// update cannot reactivate the legacy path while read-pool fairness is on.
    legacy_read_limiter_allowed: bool,
    pub(crate) enabled: AtomicBool,
    pub(crate) dry_run: AtomicBool,
    startup_max_read_cpu_ratio: f64,
    pub(crate) timeout: AtomicDuration,
    pub(crate) stats_interval: AtomicDuration,
    pub(crate) max_wait_time: AtomicDuration,
    pub(crate) keyspace_limiters: DashMap<u32, (Instant, KeyspaceReadLimiter)>,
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
        Self::new_with_legacy_read_limiter(config, true)
    }

    pub fn new_with_legacy_read_limiter(config: Config, legacy_read_limiter_allowed: bool) -> Self {
        let timeout = config.limiter_timeout.0;
        let stats_interval = config.limiter_stats_interval.0;
        Self {
            legacy_read_limiter_allowed,
            enabled: AtomicBool::from(config.get_read_enabled()),
            dry_run: AtomicBool::from(config.dry_run),
            startup_max_read_cpu_ratio: config.max_read_cpu_ratio,
            timeout: AtomicDuration::new(timeout, TimeUnit::Millisecond),
            stats_interval: AtomicDuration::new(stats_interval, TimeUnit::Millisecond),
            // Preserve the pre-fairness startup behavior. The legacy config is
            // applied only by a later online update.
            max_wait_time: AtomicDuration::new(MAX_WAIT_TIME, TimeUnit::Millisecond),
            keyspace_limiters: DashMap::new(),
            cpu_throttle_manager: RwLock::new(None),
            service_limit_fetcher: RwLock::new(None),
        }
    }
}

impl ReadLimiter {
    pub fn new(config: Config) -> Self {
        Self::new_with_legacy_read_limiter(config, true)
    }

    /// Creates a read limiter with a startup-fixed gate for the legacy
    /// per-keyspace QPS/bytes scan limiter.
    pub fn new_with_legacy_read_limiter(config: Config, legacy_read_limiter_allowed: bool) -> Self {
        Self {
            core: Arc::new(ReadLimiterCore::new_with_legacy_read_limiter(
                config,
                legacy_read_limiter_allowed,
            )),
        }
    }

    pub(crate) fn update_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Relaxed);
        if !enabled {
            self.clear_all_limiter();
        }
    }

    pub fn is_legacy_read_limiter_enabled(&self) -> bool {
        self.legacy_read_limiter_allowed && self.enabled.load(Relaxed)
    }

    /// Returns the startup-fixed construction gate for the legacy read
    /// limiter, independent of its online enable switch.
    pub fn is_legacy_read_limiter_allowed(&self) -> bool {
        self.legacy_read_limiter_allowed
    }

    pub(crate) fn update_dry_run(&self, dry_run: bool) {
        self.dry_run.store(dry_run, Relaxed);
    }

    /// Returns whether resource control is running without enforcement.
    pub fn is_dry_run(&self) -> bool {
        self.dry_run.load(Relaxed)
    }

    pub(crate) fn update_timeout(&self, timeout: Duration) {
        self.timeout.store(timeout);
    }

    pub(crate) fn update_stats_interval(&self, stats_interval: Duration) {
        self.stats_interval.store(stats_interval);
    }

    pub(crate) fn update_max_wait_time(&self, max_wait_time: Duration) {
        self.max_wait_time.store(max_wait_time);
    }

    pub(crate) fn clear_all_limiter(&self) {
        if self.keyspace_limiters.is_empty() {
            return;
        }
        self.keyspace_limiters.iter().for_each(|keyspace_limiter_ref|{
            let keyspace_id = *keyspace_limiter_ref.key();
            let keyspace_label = keyspace_label(keyspace_id);
            let keyspace_str = keyspace_label.as_ref();
            let _ =  ACTIVE_KEYSPACE_READ_BYTES.remove_label_values(&[keyspace_str]).map_err(
                |err| error!("failed to remove active keyspace read bytes metric"; "keyspace_id" => keyspace_str, "err" => %err),
            );
        });
        self.keyspace_limiters.clear();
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

    pub(crate) fn update_limit(
        &self,
        keyspace_id: u32,
        req_speed_limit: Option<f64>,
        bytes_speed_limit: Option<f64>,
        instant: Instant,
    ) {
        if !self.is_legacy_read_limiter_enabled() {
            return;
        }
        if req_speed_limit.unwrap_or_default().is_infinite()
            && bytes_speed_limit.unwrap_or_default().is_infinite()
        {
            self.remove_limiter(keyspace_id);
            return;
        }
        self.keyspace_limiters
            .entry(keyspace_id)
            .and_modify(|(ts, keyspace_read_limiter)| {
                *ts = instant;
                keyspace_read_limiter.update_stats_interval(self.stats_interval.load());
                keyspace_read_limiter.update_max_wait_time(self.max_wait_time.load());
                keyspace_read_limiter.set_speed_limit(req_speed_limit, bytes_speed_limit);
            })
            .or_insert_with(|| {
                let keyspace_read_limiter = KeyspaceReadLimiter::new(
                    keyspace_id,
                    self.stats_interval.load(),
                    self.max_wait_time.load(),
                );
                keyspace_read_limiter.set_speed_limit(req_speed_limit, bytes_speed_limit);
                (instant, keyspace_read_limiter)
            });
    }

    pub fn get_limiter(&self, keyspace_id: u32) -> Option<KeyspaceReadLimiter> {
        if !self.is_legacy_read_limiter_enabled() {
            return None;
        }
        let timeout = self.timeout.load();
        if let Some((ts, keyspace_read_limiter)) =
            self.keyspace_limiters.get(&keyspace_id).map(|v| v.clone())
        {
            if ts.elapsed() < timeout {
                Some(keyspace_read_limiter.clone())
            } else {
                self.remove_limiter(keyspace_id);
                None
            }
        } else {
            None
        }
    }

    fn remove_limiter(&self, keyspace_id: u32) {
        self.keyspace_limiters.remove(&keyspace_id);
        let keyspace_label = keyspace_label(keyspace_id);
        let keyspace_str = keyspace_label.as_ref();
        let _ =  ACTIVE_KEYSPACE_READ_BYTES.remove_label_values(&[keyspace_str]).map_err(
            |err| error!("failed to remove active keyspace read bytes metric"; "keyspace_id" => keyspace_str, "err" => %err),
        );
    }
}

#[derive(Clone)]
pub struct KeyspaceReadLimiter {
    core: Arc<KeyspaceReadLimiterCore>,
}

pub struct KeyspaceReadLimiterCore {
    keyspace_id: u32,
    req_limiter: tikv_util::time::Limiter,
    bytes_limiter: tikv_util::time::Limiter,
    waiting_cnt: AtomicI64,
    req_allowed_time: AtomicTime, // Requests after this time do not need to wait.
    bytes_allowed_time: AtomicTime, // Bytes after this time do not need to wait.
    last_time: AtomicTime,
    stats_interval: AtomicDuration,
    max_wait_time: AtomicDuration,
}

impl Deref for KeyspaceReadLimiter {
    type Target = KeyspaceReadLimiterCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl KeyspaceReadLimiterCore {
    pub fn new(keyspace_id: u32, stats_interval: Duration, max_wait_time: Duration) -> Self {
        let req_limiter = <tikv_util::time::Limiter>::builder(f64::INFINITY).build();
        let bytes_limiter = <tikv_util::time::Limiter>::builder(f64::INFINITY).build();
        let start = Instant::now();
        Self {
            keyspace_id,
            req_limiter,
            bytes_limiter,
            waiting_cnt: AtomicI64::default(),
            req_allowed_time: AtomicTime::new(start, TimeUnit::Microsecond),
            bytes_allowed_time: AtomicTime::new(start, TimeUnit::Microsecond),
            last_time: AtomicTime::new(start, TimeUnit::Millisecond),
            stats_interval: AtomicDuration::new(stats_interval, TimeUnit::Millisecond),
            max_wait_time: AtomicDuration::new(max_wait_time, TimeUnit::Millisecond),
        }
    }
}

impl Default for KeyspaceReadLimiter {
    fn default() -> Self {
        Self::new(0, Duration::from_secs(1), MAX_WAIT_TIME)
    }
}

impl KeyspaceReadLimiter {
    pub fn new(keyspace_id: u32, stats_interval: Duration, max_wait_time: Duration) -> Self {
        Self {
            core: Arc::new(KeyspaceReadLimiterCore::new(
                keyspace_id,
                stats_interval,
                max_wait_time,
            )),
        }
    }

    fn update_allowed_time<F>(&self, allowed_time: &AtomicTime, update: F) -> Duration
    where
        F: Fn(Instant) -> (Option<Instant>, Duration),
    {
        let mut current_time = allowed_time.load();
        loop {
            let (new_allowed_time, dur) = update(current_time);
            let Some(new_allowed_time) = new_allowed_time else {
                return dur;
            };
            match allowed_time.compare_exchange(current_time, new_allowed_time) {
                Some(current) => {
                    current_time = current;
                }
                None => {
                    return dur;
                }
            }
        }
    }

    fn max_allowed_time(&self) -> Instant {
        let req_allowed = self.req_allowed_time.load();
        let bytes_allowed = self.bytes_allowed_time.load();
        if req_allowed > bytes_allowed {
            req_allowed
        } else {
            bytes_allowed
        }
    }

    fn update_max_allowed_time<F>(&self, update: F) -> Duration
    where
        F: Fn(Instant) -> (Option<Instant>, Duration),
    {
        loop {
            let req_allowed = self.req_allowed_time.load();
            let bytes_allowed = self.bytes_allowed_time.load();
            let (max_allowed, update_req, update_bytes) = match req_allowed.cmp(&bytes_allowed) {
                std::cmp::Ordering::Greater => (req_allowed, true, false),
                std::cmp::Ordering::Less => (bytes_allowed, false, true),
                std::cmp::Ordering::Equal => (req_allowed, true, true),
            };
            let (new_allowed_time, dur) = update(max_allowed);
            let Some(new_allowed_time) = new_allowed_time else {
                return dur;
            };
            let mut updated = true;
            if update_req
                && self
                    .req_allowed_time
                    .compare_exchange(req_allowed, new_allowed_time)
                    .is_some()
            {
                updated = false;
            }
            if update_bytes
                && self
                    .bytes_allowed_time
                    .compare_exchange(bytes_allowed, new_allowed_time)
                    .is_some()
            {
                updated = false;
            }
            if updated {
                return dur;
            }
        }
    }

    fn update_recovery_time(&self, allowed_time: &AtomicTime, recovery_duration: Duration) {
        // consume_duration returns the current recovery horizon, not an incremental
        // debt. Convert it to an absolute time once so CAS retries do not
        // re-anchor the same consumption to a later clock sample.
        let now = Instant::now();
        let recovery_time = now.add(recovery_duration);
        let update = |allowed_time: Instant| {
            if recovery_time <= allowed_time || recovery_time <= now {
                return (None, Duration::default());
            }
            let base_time = if allowed_time > now {
                allowed_time
            } else {
                now
            };
            (
                Some(recovery_time),
                recovery_time.saturating_duration_since(base_time),
            )
        };
        self.update_allowed_time(allowed_time, update);
    }

    pub fn take_wait_time(&self) -> Duration {
        let now = Instant::now();
        let update = |allowed_time: Instant| {
            let dur = allowed_time.duration_since(now);
            if dur < MIN_WAIT_TIME_INTERVAL {
                return (None, dur);
            }
            let new_allowed_time = now;
            (Some(new_allowed_time), dur)
        };
        let req_dur = self.update_allowed_time(&self.req_allowed_time, update);
        let bytes_dur = self.update_allowed_time(&self.bytes_allowed_time, update);
        req_dur.max(bytes_dur)
    }

    pub fn wait_time(&self) -> Duration {
        let update = |allowed_time: Instant| {
            let now = Instant::now();
            let dur = allowed_time.saturating_duration_since(now);
            if dur < MIN_WAIT_TIME_INTERVAL {
                return (None, dur);
            };
            let new_allowed_time = allowed_time.sub(MIN_WAIT_TIME_INTERVAL);
            (Some(new_allowed_time), MIN_WAIT_TIME_INTERVAL)
        };
        self.update_max_allowed_time(update)
    }

    pub async fn wait(&self) -> Duration {
        self.waiting_cnt.fetch_add(1, Relaxed);
        let mut wait_time = Duration::default();
        loop {
            let dur = self.wait_time();
            if dur.is_zero() {
                break;
            }
            tokio::time::sleep(dur).await;
            wait_time = wait_time.add(dur);
            let avg_wait_time = Duration::from_secs_f64(
                self.max_allowed_time()
                    .duration_since(Instant::now())
                    .as_secs_f64()
                    / self.waiting_cnt.load(Relaxed) as f64,
            );
            if wait_time >= avg_wait_time.min(self.max_wait_time.load()) {
                break;
            }
        }
        self.waiting_cnt.fetch_add(-1, Relaxed);
        wait_time
    }

    /// Waits until allowed time or returns an error if the deadline is
    /// exceeded.
    pub async fn wait_with_deadline(&self, deadline: Instant) -> Result<Duration, DeadlineError> {
        self.waiting_cnt.fetch_add(1, Relaxed);
        let mut wait_time = Duration::default();
        loop {
            let dur = self
                .max_allowed_time()
                .saturating_duration_since(Instant::now());
            if dur.is_zero() {
                break;
            }
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .ok_or(DeadlineError)?;
            if remaining < dur {
                self.waiting_cnt.fetch_add(-1, Relaxed);
                return Err(DeadlineError);
            }
            if dur >= MIN_WAIT_TIME_INTERVAL {
                let update = |allowed_time: Instant| {
                    let new_allowed_time = allowed_time.sub(MIN_WAIT_TIME_INTERVAL);
                    (Some(new_allowed_time), MIN_WAIT_TIME_INTERVAL)
                };
                self.update_max_allowed_time(update);
                tokio::time::sleep(MIN_WAIT_TIME_INTERVAL).await;
                wait_time = wait_time.add(MIN_WAIT_TIME_INTERVAL);
            } else {
                tokio::time::sleep(dur).await;
                wait_time = wait_time.add(dur);
            }
            let avg_wait_time = Duration::from_secs_f64(
                self.max_allowed_time()
                    .duration_since(Instant::now())
                    .as_secs_f64()
                    / self.waiting_cnt.load(Relaxed) as f64,
            );
            if wait_time >= avg_wait_time.min(self.max_wait_time.load()) {
                break;
            }
        }
        self.waiting_cnt.fetch_add(-1, Relaxed);
        Ok(wait_time)
    }

    /// Consumes one request unit for QPS limiting.
    pub fn consume_request(&self) {
        let dur = self.req_limiter.consume_duration(1);
        self.update_recovery_time(&self.req_allowed_time, dur);
    }

    /// Consumes bytes for throughput limiting.
    pub fn consume_bytes(&self, bytes: usize) {
        let dur = self.bytes_limiter.consume_duration(bytes);
        self.update_recovery_time(&self.bytes_allowed_time, dur);
    }

    /// Returns one request unit to the QPS limiter.
    pub fn unconsume_request(&self) {
        self.req_limiter.unconsume(1);
    }

    /// Returns bytes to the throughput limiter.
    pub fn unconsume_bytes(&self, bytes: usize) {
        self.bytes_limiter.unconsume(bytes);
    }

    pub fn is_unlimited(&self) -> bool {
        self.req_limiter.speed_limit() == f64::INFINITY
            && self.bytes_limiter.speed_limit() == f64::INFINITY
    }

    pub fn total_consumed(&self) -> (usize /* req */, usize /* bytes */) {
        (
            self.req_limiter.total_bytes_consumed(),
            self.bytes_limiter.total_bytes_consumed(),
        )
    }

    pub fn speed_limit(&self) -> (f64 /* req */, f64 /* bytes */) {
        (
            self.req_limiter.speed_limit(),
            self.bytes_limiter.speed_limit(),
        )
    }

    pub fn set_speed_limit(&self, req_speed_limit: Option<f64>, bytes_speed_limit: Option<f64>) {
        if let Some(req_speed_limit) = req_speed_limit {
            if req_speed_limit > 0.0 {
                self.req_limiter.set_speed_limit(req_speed_limit);
            } else {
                self.req_limiter.set_speed_limit(f64::INFINITY);
            }
        }
        if let Some(bytes_speed_limit) = bytes_speed_limit {
            if bytes_speed_limit > 0.0 {
                self.bytes_limiter.set_speed_limit(bytes_speed_limit);
            } else {
                self.bytes_limiter.set_speed_limit(f64::INFINITY);
            }
        }
        self.update_statistics();
    }

    fn update_statistics(&self) {
        let last_time = self.last_time.load();
        let dur = last_time.elapsed();
        if dur < self.stats_interval.load() {
            return;
        }
        self.last_time.store(Instant::now());
        let total_requests = self.req_limiter.total_bytes_consumed() as f64;
        let total_bytes = self.bytes_limiter.total_bytes_consumed() as f64;
        self.req_limiter.reset_statistics();
        self.bytes_limiter.reset_statistics();
        if total_requests == 0.0 {
            return;
        }
        let qps = total_requests / dur.as_secs_f64();
        let bytes_rate = total_bytes / dur.as_secs_f64();
        let bytes_per_req = total_bytes / total_requests;
        info!("resource control update_statistics dur {:?}", dur;
            "keyspace_id" => self.keyspace_id,
            "total_requests" => total_requests,
            "total_bytes" => total_bytes,
            "qps" => qps,
            "bytes_rate" => bytes_rate,
            "bytes_per_req" => bytes_per_req,
        );
    }

    fn update_stats_interval(&self, stats_interval: Duration) {
        self.stats_interval.store(stats_interval);
    }

    fn update_max_wait_time(&self, max_wait_time: Duration) {
        self.max_wait_time.store(max_wait_time);
    }
}

const LOAD_CONTEXT: &[u8] = b"tikv-transfer-load-v1";
const FLOW_INTERVAL: Duration = Duration::from_secs(1);
const PROBE_INTERVAL: Duration = Duration::from_secs(60);

/// Observed read requests, read bytes and write requests, kept in separate
/// units.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct LeaderTransferWork([f64; 3]);

impl LeaderTransferWork {
    /// Creates a raw flow delta or a per-second workload estimate.
    pub fn new(read_queries: f64, read_bytes: f64, write_queries: f64) -> Self {
        Self([read_queries, read_bytes, write_queries])
    }
    fn add(&mut self, other: Self) {
        for (value, delta) in self.0.iter_mut().zip(other.0) {
            *value += delta;
        }
    }
    fn scale(self, factor: f64) -> Self {
        Self(self.0.map(|v| v * factor))
    }
    // The largest relative increase covers any nonnegative linear cost mixture.
    // A dimension without local observations needs a probe before it can be priced.
    fn ratio(self, observed: Self) -> Option<f64> {
        let mut ratio = 0.0_f64;
        for (incoming, local) in self.0.into_iter().zip(observed.0) {
            if incoming > 0.0 {
                if local <= 0.0 {
                    return None;
                }
                ratio = ratio.max(incoming / local);
            }
        }
        Some(ratio)
    }
    fn decode(context: &[u8]) -> Option<Self> {
        let payload = context.strip_prefix(LOAD_CONTEXT)?;
        if payload.len() != 24 {
            return None;
        }
        let values = std::array::from_fn(|i| {
            f64::from_le_bytes(payload[i * 8..(i + 1) * 8].try_into().unwrap())
        });
        (values.iter().all(|v| v.is_finite() && *v >= 0.0) && values.iter().any(|v| *v > 0.0))
            .then_some(Self(values))
    }
}

/// Store-wide pacing, resource headroom and recent incoming work share one
/// budget. Admission is consumed before the ordinary ACK; persistence fences
/// finish freely.
#[derive(Clone)]
pub struct TargetTransferLeaderLimiter(Arc<Mutex<LeaderTransferState>>);
struct Incoming {
    first: Instant,
    last: Instant,
    work: LeaderTransferWork,
    unpriced: usize,
    count: usize,
}
struct LeaderTransferState {
    config: Config,
    transfer_timeout: Duration,
    last_sample: Instant,
    reason: Option<&'static str>,
    headroom: f64,
    flow_at: Instant,
    pending: HashMap<u64, LeaderTransferWork>,
    profiles: HashMap<u64, (LeaderTransferWork, Instant)>,
    observed: LeaderTransferWork,
    recent: VecDeque<Incoming>,
    unknown_window: usize,
    last_probe: Option<Instant>,
}

impl LeaderTransferState {
    fn new(config: Config, transfer_timeout: Duration, now: Instant) -> Self {
        Self {
            config,
            transfer_timeout,
            last_sample: now,
            reason: Some("unknown"),
            headroom: 0.0,
            flow_at: now,
            pending: HashMap::new(),
            profiles: HashMap::new(),
            observed: LeaderTransferWork::default(),
            recent: VecDeque::new(),
            unknown_window: 1,
            last_probe: None,
        }
    }
    fn interval(&self) -> Duration {
        self.config.stats_interval.0.max(FLOW_INTERVAL)
    }
    fn observe(&mut self, reason: Option<&'static str>, headroom: f64, now: Instant) {
        self.reason = reason.or_else(|| {
            (!headroom.is_finite()
                || now.saturating_duration_since(self.last_sample)
                    > self.interval().saturating_mul(2))
            .then_some("unknown")
        });
        self.last_sample = now;
        self.headroom = headroom.clamp(0.0, 1.0);
        let elapsed = now.saturating_duration_since(self.flow_at);
        if elapsed >= self.interval() {
            self.flow_at = now;
            self.observed = LeaderTransferWork::default();
            let max_age = self.interval().saturating_mul(2);
            if elapsed > max_age {
                self.pending.clear();
                self.profiles.clear();
            }
            for (region, work) in self.pending.drain() {
                let work = work.scale(1.0 / elapsed.as_secs_f64());
                self.observed.add(work);
                self.profiles.insert(region, (work, now));
            }
            self.profiles
                .retain(|_, (_, at)| now.saturating_duration_since(*at) < max_age);
        }
        if self.reason.is_some() {
            self.unknown_window = 1;
        }
    }
    fn admit(
        &mut self,
        work: Option<LeaderTransferWork>,
        now: Instant,
    ) -> Result<(), &'static str> {
        if now.saturating_duration_since(self.last_sample) > self.interval().saturating_mul(2) {
            self.reason = Some("unknown");
            self.unknown_window = 1;
        }
        let retention = self
            .transfer_timeout
            .saturating_add(self.interval().saturating_mul(2));
        let max_rate = self.config.max_incoming_leaders_per_minute.max(1) as f64;
        let rate_window = self
            .interval()
            .saturating_mul(2)
            .max(Duration::from_secs_f64(60.0 / max_rate));
        let idle = self.recent.back().is_none_or(|entry| {
            now.saturating_duration_since(entry.last)
                > retention.saturating_add(self.interval().saturating_mul(2))
        });
        let mut settled = false;
        while self.recent.front().is_some_and(|entry| {
            now.saturating_duration_since(entry.last) >= retention.max(rate_window)
        }) {
            settled |= self.recent.pop_front().unwrap().unpriced > 0;
        }
        if idle {
            self.unknown_window = 1;
        } else if settled && self.reason.is_none() {
            let ceiling = (max_rate * retention.as_secs_f64() / 60.0).ceil().max(1.0) as usize;
            self.unknown_window = self.unknown_window.saturating_mul(2).min(ceiling);
        }
        let admitted: usize = self
            .recent
            .iter()
            .filter(|entry| now.saturating_duration_since(entry.last) < rate_window)
            .map(|entry| entry.count)
            .sum();
        if admitted
            >= (max_rate * rate_window.as_secs_f64() / 60.0)
                .floor()
                .max(1.0) as usize
        {
            return Err("rate_limit");
        }
        let probe_due = self
            .last_probe
            .is_none_or(|last| now.saturating_duration_since(last) >= PROBE_INTERVAL);
        let unpriced = work.and_then(|work| work.ratio(self.observed)).is_none();
        let (allowed, probe) = if self.reason.is_some() {
            (probe_due, true)
        } else if unpriced {
            (
                self.headroom > 0.0
                    && self
                        .recent
                        .iter()
                        .map(|entry| entry.unpriced)
                        .sum::<usize>()
                        < self.unknown_window,
                true,
            )
        } else {
            let work = work.unwrap();
            let mut forecast = work;
            for entry in self
                .recent
                .iter()
                .filter(|entry| now.saturating_duration_since(entry.last) < retention)
            {
                forecast.add(entry.work);
            }
            let fits = forecast.ratio(self.observed).is_some_and(|ratio| {
                // At most double the observed work while earlier arrivals settle.
                ratio <= 2.0 && ratio * (1.0 - self.headroom) <= self.headroom
            });
            (fits || probe_due, !fits)
        };
        if !allowed {
            return Err(self.reason.unwrap_or("load_forecast"));
        }
        if probe {
            self.last_probe = Some(now);
        }
        let work = work.unwrap_or_default();
        let unpriced = usize::from(unpriced);
        let interval = self.interval();
        if let Some(bucket) = self
            .recent
            .back_mut()
            .filter(|bucket| now.saturating_duration_since(bucket.first) < interval)
        {
            bucket.work.add(work);
            bucket.unpriced += unpriced;
            bucket.count += 1;
            bucket.last = now;
        } else {
            self.recent.push_back(Incoming {
                first: now,
                last: now,
                work,
                unpriced,
                count: 1,
            });
        }
        Ok(())
    }
    fn publish(&self) {
        let ceiling = self.config.max_incoming_leaders_per_minute.max(1) as f64;
        TARGET_TRANSFER_LEADER_RATE_PER_MINUTE.set(if self.reason.is_some() {
            1.0
        } else {
            ceiling
        });
        TARGET_TRANSFER_LEADER_ADMISSION_PRESSURE
            .with_label_values(&["unknown"])
            .set(i64::from(self.reason == Some("unknown")));
    }
}

impl TargetTransferLeaderLimiter {
    /// Starts with one probe; the Raft timeout determines the settling buffer.
    pub fn new(config: Config, transfer_timeout: Duration) -> Self {
        Self(Arc::new(Mutex::new(LeaderTransferState::new(
            config,
            transfer_timeout,
            Instant::now(),
        ))))
    }
    /// Returns the cadence shared by flow and resource observations.
    pub fn sampling_interval(&self) -> Duration {
        self.0.lock().unwrap().interval()
    }
    /// Records one existing flow batch; disabled admission skips iteration.
    pub fn record_batch(&self, observations: impl IntoIterator<Item = (u64, LeaderTransferWork)>) {
        let mut state = self.0.lock().unwrap();
        if !state.config.get_transfer_leader_enabled() {
            return;
        }
        for (region, work) in observations {
            if work.0.iter().any(|v| *v > 0.0) {
                state.pending.entry(region).or_default().add(work);
            }
        }
    }
    /// Returns the Region's recent load hint. Missing or stale observations
    /// stay unknown.
    pub fn source_load(&self, region: u64) -> Vec<u8> {
        let state = self.0.lock().unwrap();
        if !state.config.get_transfer_leader_enabled() {
            return Vec::new();
        }
        let mut context = LOAD_CONTEXT.to_vec();
        if let Some((work, _)) = state
            .profiles
            .get(&region)
            .filter(|(_, at)| at.elapsed() < state.interval().saturating_mul(2))
        {
            for value in work.0 {
                context.extend_from_slice(&value.to_le_bytes());
            }
        }
        context
    }
    /// Admits an ordinary transfer using shared pacing and workload limits.
    /// Missing load stays unknown; fence ACKs bypass admission.
    pub fn allow(&self, context: &[u8]) -> bool {
        let mut state = self.0.lock().unwrap();
        if !state.config.get_transfer_leader_enabled() {
            return true;
        }
        let result = state.admit(LeaderTransferWork::decode(context), Instant::now());
        state.publish();
        if let Err(reason) = result {
            TARGET_TRANSFER_LEADER_ADMISSION_REJECTED_TOTAL
                .with_label_values(&[reason])
                .inc();
        }
        result.is_ok()
    }
    /// Samples resources; throughput changes only on a new flow window.
    pub fn observe_pressure(&self, reason: Option<&'static str>, headroom: f64) {
        let mut state = self.0.lock().unwrap();
        if !state.config.get_transfer_leader_enabled() {
            return;
        }
        state.observe(reason, headroom, Instant::now());
        state.publish();
    }
    /// Updates settings without adding allowances; re-enabling starts small.
    pub fn update_config(&self, config: &Config) {
        let mut state = self.0.lock().unwrap();
        let enabled = config.get_transfer_leader_enabled();
        let now = Instant::now();
        if enabled != state.config.get_transfer_leader_enabled() {
            *state = LeaderTransferState::new(config.clone(), state.transfer_timeout, now);
        } else {
            state.config = config.clone();
        }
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
    fn work(weight: f64) -> LeaderTransferWork {
        LeaderTransferWork::new(weight, weight * 100.0, 0.0)
    }
    fn hint(work: LeaderTransferWork) -> Vec<u8> {
        let mut context = LOAD_CONTEXT.to_vec();
        for value in work.0 {
            context.extend_from_slice(&value.to_le_bytes());
        }
        context
    }

    #[test]
    fn test_flow_windows_and_codec_preserve_observed_capacity() {
        let limiter = TargetTransferLeaderLimiter::new(config(), Duration::from_secs(10));
        limiter.record_batch([(1, work(100.0))]);
        let mut state = limiter.0.lock().unwrap();
        let base = state.flow_at;
        state.observe(None, 1.0, base + Duration::from_millis(100));
        assert!(state.profiles.is_empty());
        state.observe(None, 1.0, base + FLOW_INTERVAL);
        assert_eq!(state.observed, work(100.0));
        state.observe(None, 1.0, base + Duration::from_millis(1100));
        assert_eq!(state.observed, work(100.0));
        state.pending.insert(1, work(50.0));
        state.observe(None, 1.0, base + FLOW_INTERVAL * 2);
        assert_eq!(state.observed, work(50.0));
        drop(state);
        let received = LeaderTransferWork::decode(&limiter.source_load(1));
        assert_eq!(received, Some(work(50.0)));
        let mut state = limiter.0.lock().unwrap();
        state.observe(None, 1.0, base + FLOW_INTERVAL * 5);
        drop(state);
        assert_eq!(LeaderTransferWork::decode(&limiter.source_load(1)), None);
        for invalid in [0.0, -1.0, f64::NAN].map(|value| hint(work(value))) {
            assert_eq!(LeaderTransferWork::decode(&invalid), None);
        }
    }

    #[test]
    fn test_shared_buffer_grows_only_with_observed_work() {
        let base = Instant::now();
        let mut cfg = config();
        cfg.stats_interval.0 = Duration::from_millis(10);
        let mut state = LeaderTransferState::new(cfg, Duration::from_secs(10), base);
        let request = Some(work(100.0));
        state.observe(None, 1.0, base);
        state.admit(request, base).unwrap();
        for second in 0..=5 {
            let now = base + FLOW_INTERVAL * second;
            state.observe(None, 1.0, now);
            for context in [vec![], hint(work(100.0)), b"old-version".to_vec()] {
                let request = LeaderTransferWork::decode(&context);
                assert!(state.admit(request, now).is_err());
            }
        }
        let now = base + FLOW_INTERVAL * 6;
        state.pending.insert(1, work(100.0));
        state.observe(None, 0.8, now);
        state.admit(request, now).unwrap();
        assert!(state.admit(request, now).is_err());
        let now = now + FLOW_INTERVAL;
        state.pending.insert(1, work(300.0));
        state.observe(None, 0.2, now);
        assert!(state.admit(request, now).is_err());
    }

    #[test]
    fn test_pressure_staleness_and_large_work_share_probe_budget() {
        let base = Instant::now();
        for reason in [Some("cpu"), Some("unknown"), None] {
            let mut state = LeaderTransferState::new(config(), Duration::from_secs(10), base);
            state.admit(None, base).unwrap();
            for second in 1..=60 {
                let now = base + FLOW_INTERVAL * second;
                if reason.is_some() {
                    state.observe(reason, 0.0, now);
                }
                assert_eq!(state.admit(None, now).is_ok(), second == 60);
            }
            for second in [61, 62] {
                state.pending.insert(1, work(100.0));
                state.observe(None, 0.8, base + FLOW_INTERVAL * second);
            }
            state
                .admit(Some(work(100.0)), base + FLOW_INTERVAL * 62)
                .unwrap();
        }
        let mut state = LeaderTransferState::new(config(), Duration::from_secs(10), base);
        let first = base + FLOW_INTERVAL;
        let write = Some(LeaderTransferWork::new(0.0, 0.0, 1.0));
        state.pending.insert(1, work(10.0));
        state.observe(None, 0.5, first);
        state.admit(write, first).unwrap();
        for second in 2..=60 {
            let now = base + FLOW_INTERVAL * second;
            state.pending.insert(1, work(10.0));
            state.observe(None, 0.5, now);
            if second == 59 {
                state.admit(Some(work(10.0)), now).unwrap();
            }
        }
        let now = base + FLOW_INTERVAL * 61;
        state.admit(Some(work(10_000.0)), now).unwrap();
    }

    #[test]
    fn test_unknown_batches_settle_and_idle_does_not_bank_growth() {
        let base = Instant::now();
        let mut state = LeaderTransferState::new(config(), Duration::from_secs(10), base);
        state.observe(None, 1.0, base);
        state.admit(None, base).unwrap();
        for second in 1..=100 {
            let now = base + FLOW_INTERVAL * second;
            state.observe(None, 1.0, now);
            if second == 12 || second == 100 {
                state.admit(None, now).unwrap();
                assert_eq!(state.admit(None, now).is_ok(), second == 12);
                assert!(state.admit(None, now).is_err());
            }
        }
    }

    #[test]
    fn test_concurrent_admission_and_online_updates_keep_one_budget() {
        let mut cfg = config();
        let limiter = TargetTransferLeaderLimiter::new(cfg.clone(), Duration::from_secs(10));
        let barrier = Barrier::new(8);
        let allowed = std::sync::atomic::AtomicUsize::new(0);
        thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    barrier.wait();
                    allowed.fetch_add(usize::from(limiter.allow(&[])), Relaxed);
                });
            }
        });
        assert_eq!(allowed.load(Relaxed), 1);
        cfg.max_incoming_leaders_per_minute = 1;
        for (enabled, expected) in [(true, false), (false, true), (true, true), (true, false)] {
            cfg.transfer_leader_enabled = enabled;
            limiter.update_config(&cfg);
            if !enabled {
                limiter.record_batch(std::iter::once_with(|| panic!("disabled meter")));
            }
            assert_eq!(limiter.allow(&[]), expected);
        }
    }

    #[test]
    fn test_delayed_feedback_bounds_overload_and_allows_healthy_recovery() {
        for (regions, delay) in [(109, 0), (109, 5), (768, 0), (768, 5)] {
            let weight = |id| if id % 8 == 0 { 4.0 } else { 1.0 };
            let total: f64 = (0..regions).map(weight).sum();
            for load in [0.3, 1.2] {
                let base = Instant::now();
                let mut state = LeaderTransferState::new(config(), Duration::from_secs(10), base);
                let mut admitted: Vec<(u32, f64)> = Vec::new();
                let (mut completed, mut first_pressure) = (None, None);
                // Roles become visible after three seconds; PD retries every two.
                for second in 0..=180 {
                    let now = base + FLOW_INTERVAL * second;
                    let visible: f64 = admitted
                        .iter()
                        .filter_map(|(at, w)| (second >= at + 3 + delay).then_some(*w))
                        .sum();
                    state.pending.insert(1, work(visible));
                    let occupancy = 0.05 + load * visible / total;
                    let reason = (occupancy >= 0.9).then_some("cpu");
                    state.observe(reason, (1.0 - occupancy / 0.9).clamp(0.0, 1.0), now);
                    first_pressure = first_pressure.or_else(|| reason.map(|_| admitted.len()));
                    if second % 2 == 0 {
                        while admitted.len() < regions {
                            let next = weight(admitted.len());
                            if state.admit(Some(work(next)), now).is_err() {
                                break;
                            }
                            admitted.push((second, next));
                        }
                    }
                    completed = completed.or((admitted.len() == regions).then_some(second));
                }
                if load < 0.9 {
                    assert!(completed.is_some());
                    assert_eq!(first_pressure, None);
                } else {
                    assert!(first_pressure.is_some_and(|count| count < regions));
                }
                eprintln!("{regions}/{delay}/{load}: {completed:?} {first_pressure:?}");
            }
        }
    }

    #[test]
    fn test_keyspace_read_limiter_consume_separate() {
        let limiter = KeyspaceReadLimiter::new(42, Duration::from_secs(1), MAX_WAIT_TIME);
        limiter.set_speed_limit(Some(1.0), Some(10.0));
        limiter.consume_request();
        limiter.consume_bytes(100);
        assert_eq!(limiter.total_consumed(), (1, 100));
    }

    #[test]
    fn test_read_limiter_starts_with_legacy_max_wait_time() {
        let config = Config {
            max_read_wait_time: tikv_util::config::ReadableDuration::secs(2),
            ..Config::default()
        };
        let limiter = ReadLimiter::new(config);

        assert_eq!(limiter.max_wait_time.load(), MAX_WAIT_TIME);
    }

    #[test]
    fn test_fairness_gate_cannot_be_bypassed_by_legacy_read_limiter_update() {
        let config = Config {
            enabled: true,
            read_enabled: true,
            ..Config::default()
        };
        let limiter = ReadLimiter::new_with_legacy_read_limiter(config, false);

        limiter.update_limit(42, Some(1.0), Some(1024.0), Instant::now());
        assert!(!limiter.is_legacy_read_limiter_enabled());
        assert!(limiter.get_limiter(42).is_none());
        assert!(limiter.keyspace_limiters.is_empty());

        // Model a later online update trying to turn the legacy switch on.
        limiter.update_enabled(true);
        limiter.update_limit(42, Some(1.0), Some(1024.0), Instant::now());
        assert!(!limiter.is_legacy_read_limiter_enabled());
        assert!(limiter.get_limiter(42).is_none());
        assert!(limiter.keyspace_limiters.is_empty());
    }

    #[test]
    fn test_keyspace_read_limiter_wait_time_max() {
        let req_limiter = KeyspaceReadLimiter::new(1, Duration::from_secs(1), MAX_WAIT_TIME);
        req_limiter.set_speed_limit(Some(1.0), Some(10.0));
        req_limiter.consume_request();
        let req_wait = req_limiter.take_wait_time();

        let bytes_limiter = KeyspaceReadLimiter::new(2, Duration::from_secs(1), MAX_WAIT_TIME);
        bytes_limiter.set_speed_limit(Some(1.0), Some(10.0));
        bytes_limiter.consume_bytes(100);
        let bytes_wait = bytes_limiter.take_wait_time();

        let both_limiter = KeyspaceReadLimiter::new(3, Duration::from_secs(1), MAX_WAIT_TIME);
        both_limiter.set_speed_limit(Some(1.0), Some(10.0));
        both_limiter.consume_request();
        both_limiter.consume_bytes(100);
        let both_wait = both_limiter.take_wait_time();

        let tolerance = Duration::from_millis(1);
        assert!(both_wait + tolerance >= req_wait);
        assert!(both_wait + tolerance >= bytes_wait);
    }

    #[test]
    fn test_keyspace_read_limiter_does_not_accumulate_recovery_duration() {
        let limiter = KeyspaceReadLimiter::new(1, Duration::from_secs(1), MAX_WAIT_TIME);
        limiter.set_speed_limit(Some(100.0), Some(f64::INFINITY));

        for _ in 0..20 {
            limiter.consume_request();
        }

        let wait_time = limiter.take_wait_time();
        assert!(
            wait_time < Duration::from_millis(500),
            "wait_time should be bounded by the limiter recovery horizon, got {:?}",
            wait_time
        );
    }

    #[tokio::test]
    async fn test_keyspace_read_limiter_wait_with_deadline() {
        let limiter = KeyspaceReadLimiter::new(1, Duration::from_secs(1), MAX_WAIT_TIME);
        limiter.set_speed_limit(Some(1.0), Some(10.0));
        limiter.consume_request();
        let deadline = Instant::now();
        limiter.wait_with_deadline(deadline).await.unwrap_err();
    }
}
