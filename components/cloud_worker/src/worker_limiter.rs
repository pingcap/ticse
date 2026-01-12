// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(test)]
use std::sync::Mutex;
use std::{
    error::Error,
    sync::{
        atomic::{AtomicI64, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use dashmap::DashMap;
use tikv_util::{config::ReadableDuration, defer, info, sys::SysQuota, time::Instant, warn};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinHandle,
};

use crate::metrics::{
    WORKER_LIMITER_GLOBAL_CONCURRENCY, WORKER_LIMITER_REQUEST_WAIT_HISTOGRAM,
    WORKER_LIMITER_WAITING_REQUESTS_COUNTER_VEC,
};

// Constants for concurrency limits
const MIN_CONCURRENCY: usize = 2;
// Default base concurrency factor
const DEFAULT_GLOBAL_CONCURRENCY_FACTOR: f64 = 6.0;
// Threshold for high concurrency factor warning (default
// max_global_concurrency_factor)
const HIGH_CONCURRENCY_FACTOR_THRESHOLD: f64 = 12.0;
// Default target CPU utilization for increasing concurrency
const DEFAULT_TARGET_CPU_UTIL: f64 = 0.65;
// Default CPU upper guard for decreasing concurrency
const DEFAULT_CPU_UPPER_GUARD: f64 = 0.75;
// Default queue threshold to trigger concurrency increase
const DEFAULT_QUEUE_THRESHOLD: usize = 20;
// Default adjustment interval in seconds
const DEFAULT_ADJUST_INTERVAL_SECS: u64 = 10;

// Minimum CPU utilization threshold to prevent division by zero
const MIN_CPU_UTIL_THRESHOLD: f64 = 0.001;
// Step divisor for increasing concurrency (use 1/5 of the gap to target)
const SCALE_UP_STEP_DIVISOR: usize = 5;
// Step divisor for decreasing concurrency (use 1/2 of the gap to target)
const SCALE_DOWN_STEP_DIVISOR: usize = 2;
// Timeout for semaphore resize operation in seconds (3 minutes)
const RESIZE_TIMEOUT_SECS: u64 = 180;
// Timeout for acquiring a single permit during resize (10 seconds)
const RESIZE_SINGLE_PERMIT_TIMEOUT_SECS: u64 = 10;

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct CoprocessorLimiterConfig {
    // Base concurrency = factor * CPU cores. Default: DEFAULT_GLOBAL_CONCURRENCY_FACTOR (existing
    // value)
    pub global_concurrency_factor: f64,
    // Max concurrency = factor * CPU cores. Default: HIGH_CONCURRENCY_FACTOR_THRESHOLD (2× base,
    // allows headroom for adjustment)
    pub max_global_concurrency_factor: f64,
    // Per-keyspace concurrency factor. Default: 0.0 (disabled, currently not production ready yet)
    pub keyspace_concurrency_factor: f64,
    // Enable dynamic concurrency adjustment. Default: true
    pub enable_dynamic_global_concurrency: bool,
    // Target CPU utilization for increasing concurrency. Default: DEFAULT_TARGET_CPU_UTIL (above
    // HPA's default 60% to trigger scaling)
    pub global_concurrency_target_cpu_util: f64,
    // CPU threshold for decreasing concurrency. Default: DEFAULT_CPU_UPPER_GUARD (safety margin
    // above target)
    pub global_concurrency_cpu_upper_guard: f64,
    // Min queue length to trigger concurrency increase. Default: DEFAULT_QUEUE_THRESHOLD
    // (indicates real pressure)
    pub global_concurrency_queue_threshold: usize,
    // Interval between concurrency adjustments. Default: DEFAULT_ADJUST_INTERVAL_SECS (balance
    // responsiveness vs stability)
    pub global_concurrency_adjust_interval: ReadableDuration,
}

impl Default for CoprocessorLimiterConfig {
    fn default() -> Self {
        Self {
            global_concurrency_factor: DEFAULT_GLOBAL_CONCURRENCY_FACTOR,
            keyspace_concurrency_factor: 0.0,
            enable_dynamic_global_concurrency: true,
            max_global_concurrency_factor: HIGH_CONCURRENCY_FACTOR_THRESHOLD,
            global_concurrency_target_cpu_util: DEFAULT_TARGET_CPU_UTIL,
            global_concurrency_cpu_upper_guard: DEFAULT_CPU_UPPER_GUARD,
            global_concurrency_queue_threshold: DEFAULT_QUEUE_THRESHOLD,
            global_concurrency_adjust_interval: ReadableDuration::secs(
                DEFAULT_ADJUST_INTERVAL_SECS,
            ),
        }
    }
}

impl CoprocessorLimiterConfig {
    pub fn validate(&self) -> Result<(), Box<dyn Error>> {
        // Warn on potentially problematic values
        if self.global_concurrency_factor >= HIGH_CONCURRENCY_FACTOR_THRESHOLD {
            warn!(
                "global_concurrency_factor is unusually high";
                "value" => self.global_concurrency_factor,
                "warning" => "may cause resource contention"
            );
        }
        if self.keyspace_concurrency_factor < 0.0 {
            return Err(format!(
                "keyspace_concurrency_factor must be non-negative, got {}",
                self.keyspace_concurrency_factor
            )
            .into());
        }
        if self.keyspace_concurrency_factor > 0.0
            && self.global_concurrency_factor < self.keyspace_concurrency_factor
        {
            return Err(format!(
                "global_concurrency_factor ({}) must be >= keyspace_concurrency_factor ({})",
                self.global_concurrency_factor, self.keyspace_concurrency_factor
            )
            .into());
        }

        if !self.enable_dynamic_global_concurrency {
            return Ok(());
        }

        // Dynamic adjustment validation
        // Keyspace concurrency factor is not supported when dynamic adjustment is
        // enabled
        if self.keyspace_concurrency_factor > 0.0 {
            return Err(format!(
                "keyspace_concurrency_factor must be 0.0 when dynamic adjustment is enabled, got {}",
                self.keyspace_concurrency_factor
            )
            .into());
        }

        if self.global_concurrency_factor <= 0.0 {
            return Err(format!(
                "global_concurrency_factor must be > 0, got {}",
                self.global_concurrency_factor
            )
            .into());
        }

        if self.max_global_concurrency_factor < self.global_concurrency_factor {
            return Err(format!(
                "max_global_concurrency_factor ({}) must be >= global_concurrency_factor ({})",
                self.max_global_concurrency_factor, self.global_concurrency_factor
            )
            .into());
        }

        if self.global_concurrency_target_cpu_util <= 0.0
            || self.global_concurrency_target_cpu_util >= 1.0
        {
            return Err(format!(
                "global_concurrency_target_cpu_util must be in (0, 1), got {}",
                self.global_concurrency_target_cpu_util
            )
            .into());
        }

        if self.global_concurrency_cpu_upper_guard <= self.global_concurrency_target_cpu_util
            || self.global_concurrency_cpu_upper_guard >= 1.0
        {
            return Err(format!(
                "global_concurrency_cpu_upper_guard ({}) must be in ({}, 1)",
                self.global_concurrency_cpu_upper_guard, self.global_concurrency_target_cpu_util
            )
            .into());
        }

        if self.global_concurrency_queue_threshold == 0 {
            return Err(format!(
                "global_concurrency_queue_threshold must be > 0, got {}",
                self.global_concurrency_queue_threshold
            )
            .into());
        }

        if self.global_concurrency_adjust_interval.as_secs() == 0 {
            return Err(format!(
                "global_concurrency_adjust_interval must be > 0s, got {}s",
                self.global_concurrency_adjust_interval.as_secs()
            )
            .into());
        }
        if self.max_global_concurrency_factor >= HIGH_CONCURRENCY_FACTOR_THRESHOLD {
            warn!(
                "max_global_concurrency_factor is unusually high";
                "value" => self.max_global_concurrency_factor,
                "warning" => "may cause resource contention"
            );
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
            global_concurrency_factor: DEFAULT_GLOBAL_CONCURRENCY_FACTOR,
            max_queue_size: 32,
            wait_timeout: ReadableDuration::secs(5),
        }
    }
}

impl CompactionLimiterConfig {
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
            global_concurrency_factor: DEFAULT_GLOBAL_CONCURRENCY_FACTOR,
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
    _global_permit: OwnedSemaphorePermit,
    _keyspace_permit: Option<OwnedSemaphorePermit>,
}

/// Dynamic adjustment configuration
#[derive(Clone)]
struct DynamicConfig {
    base_concurrency: usize,
    max_concurrency: usize,
    target_cpu_util: f64,
    cpu_upper_guard: f64,
    queue_threshold: usize,
    adjust_interval: Duration,
    #[cfg(test)]
    // Test-only callback invoked after each concurrency adjustment.
    adjustment_callback: Option<Arc<dyn Fn(f64, usize, usize, usize) + Send + Sync>>,
}

/// CPU sampler using ProcessStat.
///
/// This sampler uses CLOCK_PROCESS_CPUTIME_ID which tracks the current
/// process's CPU time. We approximate the process CPU usage as the pod CPU
/// usage. While cop worker pods may contain sidecar processes (e.g., logging
/// agents), this approximation is acceptable because:
/// 1. Sidecar CPU usage is low and does not significantly affect pod-level CPU
/// 2. CPU quota is configured with margin for sidecars
#[derive(Clone)]
struct CpuSampler {
    // These fields are only used in production code (via sample() method),
    // not in test code (which uses test_cpu_util instead). The allow(dead_code)
    // is needed because in test builds, these fields appear unused.
    #[allow(dead_code)]
    process_stat: tikv_util::sys::cpu_time::ProcessStat,
    #[allow(dead_code)]
    cpu_cores: f64,
    #[cfg(test)]
    test_cpu_util: Arc<Mutex<Option<f64>>>,
}

impl CpuSampler {
    fn new() -> Self {
        Self {
            // ProcessStat::cur_proc_stat() uses clock_gettime/getrusage which
            // rarely fails in practice. Following TiKV convention (see
            // read_pool.rs, server.rs), we use unwrap() here.
            process_stat: tikv_util::sys::cpu_time::ProcessStat::cur_proc_stat().unwrap(),
            cpu_cores: SysQuota::cpu_cores_quota(),
            #[cfg(test)]
            test_cpu_util: Arc::new(Mutex::new(None)),
        }
    }

    #[cfg(test)]
    fn set_test_cpu_util(&self, value: f64) {
        *self.test_cpu_util.lock().unwrap() = Some(value);
    }

    #[allow(dead_code)]
    fn sample(&mut self) -> Result<f64, Box<dyn Error>> {
        let cpu_usage = self
            .process_stat
            .cpu_usage()
            .map_err(|e| format!("failed to get cpu usage: {}", e))?;
        // cpu_usage() returns CPU time / real time, which can exceed 1.0 when using
        // multiple cores. Dividing by cpu_cores normalizes it to per-core utilization
        // (0.0-1.0).
        let cpu_util = (cpu_usage / self.cpu_cores).max(0.0).min(1.0);
        Ok(cpu_util)
    }
}

/// Worker concurrency limiter with dynamic adjustment support.
///
/// Thread model: Multiple reader threads call `acquire_permit()` concurrently
/// through `Arc<Context>`, while a single background task exclusively modifies
/// concurrency via `run_concurrency_adjustment_loop()`.
///
/// Dynamic adjustment: Adjusts concurrency based on CPU utilization and queue
/// pressure. Increases concurrency when `cpu_util < target_cpu_util AND
/// queue_len >= threshold` to drain queue. Decreases concurrency when `cpu_util
/// >= cpu_upper_guard` to prevent CPU overload. No adjustment when CPU is low
/// and queue is empty.
///
/// Workload memory: Once concurrency increases, it stays elevated unless CPU
/// exceeds cpu_upper_guard. This "memory" prevents premature decrease when
/// workload temporarily decreases but may resume, avoiding thrashing and
/// maintaining responsiveness for recurring load spikes.
///
/// Low load behavior: Unlike thread pools, semaphore permits consume no
/// resources. High permit limits with low usage cause no harm and provide quick
/// response to load spikes.
#[derive(Clone)]
pub(crate) struct WorkerLimiter {
    keyspace_concurrency_factor: f64,
    wait_timeout: Duration,
    max_queue_size: u64,

    global_semaphore: Arc<Semaphore>,
    keyspace_semaphores: Arc<DashMap<u32, Arc<Semaphore>>>,
    worker_type: WorkerType,
    waiting_count: Arc<AtomicI64>,

    // Dynamic adjustment fields.
    dynamic_config: Option<DynamicConfig>,
    // Maximum number of permits (concurrency limit) for global_semaphore. Tracks
    // the total configured capacity, not available permits. Needed because
    // tokio::Semaphore doesn't expose its total capacity after creation. Wrapped
    // in Arc to support Clone.
    max_permits: Arc<AtomicUsize>,
    // CPU sampler for dynamic adjustment.
    cpu_sampler: CpuSampler,
}

impl WorkerLimiter {
    pub fn new(
        global_concurrency_factor: f64,
        keyspace_concurrency_factor: f64,
        wait_timeout: Duration,
        max_queue_size: u64,
        worker_type: WorkerType,
        dynamic_enabled: bool,
        max_global_concurrency_factor: f64,
        target_cpu_util: f64,
        cpu_upper_guard: f64,
        queue_threshold: usize,
        adjust_interval: Duration,
    ) -> Self {
        let cpu_cores = SysQuota::cpu_cores_quota();
        let global_concurrency =
            MIN_CONCURRENCY.max((cpu_cores * global_concurrency_factor) as usize);
        let global_semaphore = Arc::new(Semaphore::new(global_concurrency));

        // Initialize dynamic adjustment fields.
        let (dynamic_config, max_permits, cpu_sampler) =
            if worker_type == WorkerType::Coprocessor && dynamic_enabled {
                (
                    Some(DynamicConfig {
                        base_concurrency: global_concurrency,
                        max_concurrency: MIN_CONCURRENCY
                            .max((cpu_cores * max_global_concurrency_factor) as usize),
                        target_cpu_util,
                        cpu_upper_guard,
                        queue_threshold,
                        adjust_interval,
                        #[cfg(test)]
                        adjustment_callback: None,
                    }),
                    Arc::new(AtomicUsize::new(global_concurrency)),
                    CpuSampler::new(),
                )
            } else {
                // For non-dynamic workers, create dummy values.
                (None, Arc::new(AtomicUsize::new(0)), CpuSampler::new())
            };

        Self {
            keyspace_concurrency_factor,
            wait_timeout,
            max_queue_size,
            global_semaphore,
            keyspace_semaphores: Arc::new(DashMap::new()),
            worker_type,
            waiting_count: Arc::new(AtomicI64::new(0)),
            dynamic_config,
            max_permits,
            cpu_sampler,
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

        let _keyspace_permit = if self.keyspace_concurrency_factor > 0.0 {
            let semaphore = self
                .keyspace_semaphores
                .entry(keyspace_id)
                .or_insert_with(|| {
                    let keyspace_concurrency = MIN_CONCURRENCY.max(
                        (SysQuota::cpu_cores_quota() * self.keyspace_concurrency_factor) as usize,
                    );
                    Arc::new(Semaphore::new(keyspace_concurrency))
                })
                .clone();
            Some(semaphore.acquire_owned().await.unwrap())
        } else {
            None
        };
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

    // Sample CPU utilization with production/test versions
    #[cfg(not(test))]
    fn sample_cpu_util(&mut self) -> Result<f64, Box<dyn Error>> {
        self.cpu_sampler.sample()
    }

    #[cfg(test)]
    fn sample_cpu_util(&mut self) -> Result<f64, Box<dyn Error>> {
        Ok(self.cpu_sampler.test_cpu_util.lock().unwrap().unwrap())
    }

    /// Execute semaphore resize with metrics tracking.
    async fn execute_resize_with_metrics(
        &self,
        requested: usize,
        current: usize,
        cpu_util: f64,
        queue_len: i64,
    ) -> Result<(), Box<dyn Error>> {
        let result = self.resize_global_semaphore(requested).await;
        let actual = self.max_permits.load(Ordering::SeqCst);

        // Fail-fast: if resize failed and no progress was made, return error
        // immediately
        if result.is_err() && actual == current {
            return result;
        }

        // Update metrics with actual applied concurrency
        WORKER_LIMITER_GLOBAL_CONCURRENCY
            .with_label_values(&[self.worker_type.as_str(), "current"])
            .set(actual as i64);

        // Log the adjustment (whether complete or partial)
        // After fail-fast check, actual != current is guaranteed
        // Use info! level for visibility: concurrency adjustment is an important
        // configuration change. Only logs when adjustment actually occurs, so
        // frequency is low and won't flood logs.
        if actual == requested {
            info!(
                "concurrency adjusted";
                "old" => current,
                "new" => actual,
                "cpu_util" => format!("{:.1}%", cpu_util * 100.0),
                "queue_len" => queue_len,
            );
        } else {
            info!(
                "concurrency adjusted (partial)";
                "old" => current,
                "new" => actual,
                "requested" => requested,
                "cpu_util" => format!("{:.1}%", cpu_util * 100.0),
                "queue_len" => queue_len,
            );
        }

        // If we reach here, either resize succeeded or partial progress was made
        // In both cases, we consider it successful
        Ok(())
    }

    /// Calculate new concurrency based on current state and config.
    ///
    /// Implements workload memory: once increased, concurrency stays elevated
    /// until CPU exceeds cpu_upper_guard. Middle zone (target_cpu_util ≤ CPU <
    /// cpu_upper_guard) maintains current concurrency, preventing thrashing.
    ///
    /// Returns the target concurrency after applying adjustment logic.
    fn calculate_new_concurrency(
        &self,
        current: usize,
        cpu_util: f64,
        queue_len: usize,
        config: &DynamicConfig,
    ) -> usize {
        // Increase when CPU low and queue pressure exists
        if cpu_util < config.target_cpu_util
            && queue_len >= config.queue_threshold
            && current < config.max_concurrency
        {
            // Guard against division by zero or very small cpu_util values
            let safe_cpu_util = cpu_util.max(MIN_CPU_UTIL_THRESHOLD);
            let estimated = (current as f64 * config.target_cpu_util / safe_cpu_util) as usize;
            let gap = estimated.saturating_sub(current);
            if gap == 0 {
                return current;
            }
            let delta = (gap / SCALE_UP_STEP_DIVISOR).max(1);
            return (current + delta).min(config.max_concurrency);
        }

        // Decrease when CPU too high
        if cpu_util >= config.cpu_upper_guard && current > config.base_concurrency {
            let estimated = (current as f64 * config.cpu_upper_guard / cpu_util) as usize;
            let gap = current.saturating_sub(estimated);
            if gap == 0 {
                return current;
            }
            let delta = (gap / SCALE_DOWN_STEP_DIVISOR).max(1);
            return current.saturating_sub(delta).max(config.base_concurrency);
        }

        current
    }

    /// Resize global semaphore to target capacity.
    ///
    /// Increase is instant. Decrease waits asynchronously (task yields,
    /// thread not blocked) until enough permits are released, with a 3-minute
    /// safety timeout.
    ///
    /// Note: The semaphore capacity update and max_permits.store() are not
    /// atomic, but this is safe because only one adjust_concurrency_once()
    /// runs at a time.
    async fn resize_global_semaphore(&self, target: usize) -> Result<(), Box<dyn Error>> {
        let current = self.max_permits.load(Ordering::SeqCst);

        if target == current {
            return Ok(());
        }

        if target > current {
            // Increase: instant
            let delta = target - current;
            self.global_semaphore.add_permits(delta);
            self.max_permits.store(target, Ordering::SeqCst);
            return Ok(());
        }

        let delta = current - target;

        let start_time = Instant::now();
        // Use Arc<AtomicUsize> instead of `let mut reduced = 0` because:
        // 1. defer! closure captures reduced, preventing mutable borrow in loop
        // 2. Arc is required for Send trait (async fn may switch threads at await
        //    points)
        let reduced = Arc::new(AtomicUsize::new(0));
        let reduced_clone = reduced.clone();

        defer!({
            // Update max_permits to reflect actual capacity
            // If all permits were reduced, current - reduced == target
            // If partial progress, current - reduced reflects actual capacity
            let reduced_count = reduced_clone.load(Ordering::SeqCst);
            let actual = current.saturating_sub(reduced_count);
            debug_assert!(
                actual >= target,
                "actual capacity {} should not be less than target {}",
                actual,
                target
            );
            self.max_permits.store(actual, Ordering::SeqCst);
        });

        // Decrease: reduce permits one by one with total timeout
        //
        // This waits asynchronously (task yields, thread not blocked) until permits
        // are released. We reduce permits one at a time to make the process smoother.
        // The total timeout (3 minutes) is a safety guard for pathological long-running
        // tasks. Normal tasks complete within seconds to minutes.
        //
        // Use defer! to ensure max_permits is always updated to reflect actual
        // semaphore capacity (current - reduced), regardless of success or
        // failure.
        for i in 0..delta {
            let reduced_count = reduced.load(Ordering::SeqCst);

            // Check total timeout before each iteration
            if start_time.saturating_elapsed().as_secs() >= RESIZE_TIMEOUT_SECS {
                warn!(
                    "semaphore resize timeout during gradual reduction";
                    "timeout_secs" => RESIZE_TIMEOUT_SECS,
                    "initial" => current,
                    "target" => target,
                    "reduced" => reduced_count,
                    "remaining" => delta - reduced_count,
                );
                // defer! will update max_permits to current - reduced
                return Err("resize timeout".into());
            }

            // Try to acquire one permit with per-permit timeout
            match tokio::time::timeout(
                Duration::from_secs(RESIZE_SINGLE_PERMIT_TIMEOUT_SECS),
                self.global_semaphore.acquire(),
            )
            .await
            {
                Ok(Ok(permit)) => {
                    permit.forget();
                    reduced.fetch_add(1, Ordering::SeqCst);
                }
                Ok(Err(e)) => {
                    // defer! will update max_permits to current - reduced
                    return Err(format!("semaphore acquire error: {}", e).into());
                }
                Err(_) => {
                    // Single permit timeout: this permit is held by a long-running task.
                    // Continue trying remaining permits - other tasks may complete faster.
                    // The total timeout (3 minutes) ensures we don't wait indefinitely.
                    warn!(
                        "single permit acquire timeout during resize";
                        "permit_timeout_secs" => RESIZE_SINGLE_PERMIT_TIMEOUT_SECS,
                        "attempt" => i + 1,
                        "total" => delta,
                        "reduced" => reduced_count,
                        "remaining" => delta - reduced_count,
                    );
                    // Continue to next permit
                }
            }
        }

        // defer! will update max_permits
        Ok(())
    }

    /// Execute one round of concurrency adjustment.
    ///
    /// Samples CPU and queue, calculates new concurrency, and resizes if
    /// needed.
    async fn adjust_concurrency_once(&mut self) -> Result<(), Box<dyn Error>> {
        let cpu_util = self.sample_cpu_util()?;
        let queue_len = self.waiting_count.load(Ordering::SeqCst);
        let current = self.max_permits.load(Ordering::SeqCst);
        let config = self.dynamic_config.as_ref().unwrap();

        let new_concurrency =
            self.calculate_new_concurrency(current, cpu_util, queue_len as usize, config);

        #[cfg(test)]
        if let Some(ref callback) = config.adjustment_callback {
            callback(cpu_util, queue_len as usize, current, new_concurrency);
        }

        // Early return if no adjustment needed: CPU/utilization conditions don't
        // require a concurrency change, or calculated value equals current.
        if new_concurrency == current {
            return Ok(());
        }

        self.execute_resize_with_metrics(new_concurrency, current, cpu_util, queue_len)
            .await?;

        Ok(())
    }

    /// Background loop for dynamic concurrency adjustment.
    ///
    /// Runs periodically and adjusts concurrency based on CPU and queue.
    async fn run_concurrency_adjustment_loop(mut self) {
        let Some(ref config) = self.dynamic_config else {
            return;
        };

        let mut ticker = tokio::time::interval(config.adjust_interval);

        // Use Delay mode to prevent rapid consecutive adjustments when
        // resize_global_semaphore() blocks for a long time (up to 3 minutes).
        // Guarantees minimum `adjust_interval` between adjustments.
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        // Shutdown behavior:
        // When tokio runtime shutdown occurs, ticker.tick().await will be automatically
        // cancelled, causing the loop to exit naturally. WorkerLimiter has the same
        // lifecycle as the runtime in production (both created in start_server and
        // destroyed together during server shutdown). If resize_global_semaphore() is
        // blocking when shutdown occurs, tokio will cancel that await and the task will
        // exit immediately.
        loop {
            ticker.tick().await;

            if let Err(e) = self.adjust_concurrency_once().await {
                warn!(
                    "dynamic adjustment failed, skip this round";
                    "worker_type" => self.worker_type.as_str(),
                    "error" => ?e
                );
            }
        }
    }

    /// Start background dynamic adjustment task.
    ///
    /// Returns None if dynamic adjustment is not enabled for this limiter.
    /// The returned JoinHandle can be ignored - task will be cancelled when
    /// runtime drops.
    pub fn start_dynamic_adjustment(
        &self,
        handle: &tokio::runtime::Handle,
    ) -> Option<JoinHandle<()>> {
        let config = self.dynamic_config.as_ref()?;

        // Report static configuration metrics
        WORKER_LIMITER_GLOBAL_CONCURRENCY
            .with_label_values(&[self.worker_type.as_str(), "base"])
            .set(config.base_concurrency as i64);
        WORKER_LIMITER_GLOBAL_CONCURRENCY
            .with_label_values(&[self.worker_type.as_str(), "max"])
            .set(config.max_concurrency as i64);
        // Initialize current to base value since initial concurrency equals base
        WORKER_LIMITER_GLOBAL_CONCURRENCY
            .with_label_values(&[self.worker_type.as_str(), "current"])
            .set(config.base_concurrency as i64);

        // Log configuration for debugging
        info!(
            "starting dynamic concurrency adjustment";
            "worker_type" => self.worker_type.as_str(),
            "base_concurrency" => config.base_concurrency,
            "max_concurrency" => config.max_concurrency,
            "target_cpu_util" => format!("{:.1}%", config.target_cpu_util * 100.0),
            "cpu_upper_guard" => format!("{:.1}%", config.cpu_upper_guard * 100.0),
            "queue_threshold" => config.queue_threshold,
            "adjust_interval_secs" => config.adjust_interval.as_secs(),
        );

        // Spawn adjustment loop
        let limiter = self.clone();
        Some(handle.spawn(async move {
            limiter.run_concurrency_adjustment_loop().await;
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{
            atomic::{AtomicI64, AtomicUsize, Ordering},
            Arc, Mutex,
        },
        time::Duration,
    };

    use dashmap::DashMap;
    use tikv_util::sys::SysQuota;
    use tokio::sync::Semaphore;

    use crate::worker_limiter::{
        CompactionLimiterConfig, CoprocessorLimiterConfig, WorkerType, WriteSstLimiterConfig,
    };

    // Direction of concurrency adjustment
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Direction {
        Increase,
        Decrease,
        NoChange,
    }

    // Record of a single adjustment for validation
    #[derive(Debug, Clone)]
    struct AdjustmentRecord {
        timestamp: f64,
        cpu_util: f64,
        queue_len: usize,
        old_concurrency: usize,
        new_concurrency: usize,
        direction: Direction,
    }

    #[derive(Default)]
    struct ConcurrencyCounter {
        running: usize,
        max_running: usize,
        max_waiting: usize,
    }

    #[test]
    fn test_coprocessor_limiter_concurrency() {
        let coprocessor_config = CoprocessorLimiterConfig::default();
        // Use a non-zero keyspace_concurrency_factor to test keyspace-level limiter
        let coprocessor_limiter = super::WorkerLimiter::new(
            coprocessor_config.global_concurrency_factor,
            2.0, // Use 2.0 to test keyspace-level limiter functionality
            Duration::from_secs(u64::MAX),
            i64::MAX as u64,
            WorkerType::Coprocessor,
            false,                  // Dynamic adjustment is not enabled for this test.
            0.0,                    // Dynamic adjustment parameter (unused).
            0.0,                    // Dynamic adjustment parameter (unused).
            0.0,                    // Dynamic adjustment parameter (unused).
            0,                      // Dynamic adjustment parameter (unused).
            Duration::from_secs(0), // Dynamic adjustment parameter (unused).
        );

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(4)
            .build()
            .unwrap();

        // Test compressor limiter
        test_limiter_concurrency(&coprocessor_limiter, &runtime);
    }

    #[test]
    fn test_coprocessor_limiter_with_zero_keyspace_factor() {
        // Test that keyspace-level limiter is disabled when keyspace_concurrency_factor
        // is 0, and global limiter still works correctly
        let coprocessor_limiter = super::WorkerLimiter::new(
            6.0,
            0.0, // keyspace_concurrency_factor is 0, keyspace-level limiter should be disabled
            Duration::from_secs(u64::MAX),
            i64::MAX as u64,
            WorkerType::Coprocessor,
            false,                  // Dynamic adjustment is not enabled for this test.
            0.0,                    // Dynamic adjustment parameter (unused).
            0.0,                    // Dynamic adjustment parameter (unused).
            0.0,                    // Dynamic adjustment parameter (unused).
            0,                      // Dynamic adjustment parameter (unused).
            Duration::from_secs(0), // Dynamic adjustment parameter (unused).
        );

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(4)
            .build()
            .unwrap();

        runtime.block_on(async {
            // Acquire permits for different keyspaces
            let permit1 = coprocessor_limiter.acquire_permit(1).await;
            let permit2 = coprocessor_limiter.acquire_permit(2).await;
            let permit3 = coprocessor_limiter.acquire_permit(3).await;

            // All permits should be acquired successfully
            assert!(permit1.is_some());
            assert!(permit2.is_some());
            assert!(permit3.is_some());

            // Keyspace semaphores should not be created when keyspace_concurrency_factor is
            // 0
            assert!(coprocessor_limiter.keyspace_semaphores.is_empty());
        });

        // Test that global limiter works correctly when keyspace_concurrency_factor is
        // 0
        test_limiter_concurrency(&coprocessor_limiter, &runtime);
    }

    #[test]
    fn test_compaction_limiter_concurrency() {
        let compaction_config = CompactionLimiterConfig::default();
        let compaction_limiter = super::WorkerLimiter::new(
            compaction_config.global_concurrency_factor,
            0.0, // keyspace_concurrency_factor is not supported (0.0 means disabled).
            compaction_config.wait_timeout.into(),
            compaction_config.max_queue_size as u64,
            WorkerType::Compaction,
            false,                  // Dynamic adjustment is not supported for this worker type.
            0.0,                    // Dynamic adjustment parameter (unused for Compaction worker).
            0.0,                    // Dynamic adjustment parameter (unused for Compaction worker).
            0.0,                    // Dynamic adjustment parameter (unused for Compaction worker).
            0,                      // Dynamic adjustment parameter (unused for Compaction worker).
            Duration::from_secs(0), // Dynamic adjustment parameter (unused for Compaction worker).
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
        let write_sst_limiter = super::WorkerLimiter::new(
            write_sst_config.global_concurrency_factor,
            0.0, // keyspace_concurrency_factor is not supported (0.0 means disabled).
            write_sst_config.wait_timeout.into(),
            write_sst_config.max_queue_size as u64,
            WorkerType::WriteSst,
            false,                  // Dynamic adjustment is not supported for this worker type.
            0.0,                    // Dynamic adjustment parameter (unused for WriteSst worker).
            0.0,                    // Dynamic adjustment parameter (unused for WriteSst worker).
            0.0,                    // Dynamic adjustment parameter (unused for WriteSst worker).
            0,                      // Dynamic adjustment parameter (unused for WriteSst worker).
            Duration::from_secs(0), // Dynamic adjustment parameter (unused for WriteSst worker).
        );

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(4)
            .build()
            .unwrap();

        // Test write_sst limiter
        test_limiter_concurrency(&write_sst_limiter, &runtime);
    }

    fn test_limiter_concurrency(
        worker_limiter: &super::WorkerLimiter,
        runtime: &tokio::runtime::Runtime,
    ) {
        let global_counter = Arc::new(Mutex::new(ConcurrencyCounter::default()));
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
        // Only check keyspace-level limits if keyspace semaphores were created
        if !worker_limiter.keyspace_semaphores.is_empty() {
            for (keyspace_id, counter) in ks_counter_guard.iter() {
                assert_eq!(counter.running, 0);
                if let Some(semaphore) = worker_limiter.keyspace_semaphores.get(keyspace_id) {
                    assert!(
                        counter.max_running <= semaphore.available_permits(),
                        "Keyspace {} max running ({}) should not exceed capacity ({})",
                        keyspace_id,
                        counter.max_running,
                        semaphore.available_permits()
                    );
                }
            }
        }
    }

    // Test helper for dynamic adjustment tests
    fn create_test_limiter_with_dynamic(
        base_factor: f64,
        max_factor: f64,
        test_cpu_util: f64,
    ) -> super::WorkerLimiter {
        let cpu_cores = SysQuota::cpu_cores_quota();

        let base_concurrency = (cpu_cores * base_factor) as usize;
        let max_concurrency = (cpu_cores * max_factor) as usize;

        let cpu_sampler = super::CpuSampler::new();
        cpu_sampler.set_test_cpu_util(test_cpu_util);

        super::WorkerLimiter {
            keyspace_concurrency_factor: 0.0,
            wait_timeout: Duration::from_secs(20),
            max_queue_size: 1000,
            global_semaphore: Arc::new(Semaphore::new(base_concurrency)),
            keyspace_semaphores: Arc::new(DashMap::new()),
            worker_type: WorkerType::Coprocessor,
            waiting_count: Arc::new(AtomicI64::new(0)),
            dynamic_config: Some(super::DynamicConfig {
                base_concurrency,
                max_concurrency,
                target_cpu_util: 0.65,
                cpu_upper_guard: 0.75,
                queue_threshold: 20,
                adjust_interval: Duration::from_secs(10),
                adjustment_callback: None,
            }),
            max_permits: Arc::new(AtomicUsize::new(base_concurrency)),
            cpu_sampler,
        }
    }

    #[test]
    fn test_calculate_increase_at_low_cpu() {
        let limiter = create_test_limiter_with_dynamic(6.0, 12.0, 0.4);
        let config = limiter.dynamic_config.as_ref().unwrap();
        let current = config.base_concurrency;

        let new = limiter.calculate_new_concurrency(current, 0.4, 25, config);

        assert!(new > current, "should increase from {}", current);
        assert!(new <= config.max_concurrency, "should not exceed max");
    }

    #[test]
    fn test_min_increase_step_is_one() {
        let limiter = create_test_limiter_with_dynamic(6.0, 12.0, 0.64);
        let config = limiter.dynamic_config.as_ref().unwrap();
        let cpu_util = 0.64;
        let queue_len = 25;

        let mut current = config.base_concurrency;
        let mut min_step = usize::MAX;

        // Loop until current stops increasing
        loop {
            let new_current =
                limiter.calculate_new_concurrency(current, cpu_util, queue_len, config);

            // If no increase, stop
            if new_current == current {
                break;
            }

            // Calculate step and record minimum
            let step = new_current - current;
            min_step = min_step.min(step);

            // Continue with new_current as next current
            current = new_current;

            // Safety: stop if we reach max_concurrency
            if current >= config.max_concurrency {
                break;
            }
        }

        assert_eq!(min_step, 1, "minimum increase step should be 1");
    }

    #[test]
    fn test_no_increase_at_max() {
        let limiter = create_test_limiter_with_dynamic(6.0, 12.0, 0.4);
        let config = limiter.dynamic_config.as_ref().unwrap();
        let current = config.max_concurrency;

        let new = limiter.calculate_new_concurrency(current, 0.4, 25, config);

        assert_eq!(new, current, "should not increase beyond max");
    }

    #[test]
    fn test_calculate_decrease_at_high_cpu() {
        let limiter = create_test_limiter_with_dynamic(6.0, 12.0, 0.85);
        let config = limiter.dynamic_config.as_ref().unwrap();
        let current = config.max_concurrency;

        let new = limiter.calculate_new_concurrency(current, 0.85, 10, config);

        assert!(new < current, "should decrease from {}", current);
        assert!(new >= config.base_concurrency, "should not go below base");
    }

    #[test]
    fn test_min_decrease_step_is_one() {
        let limiter = create_test_limiter_with_dynamic(6.0, 12.0, 0.76);
        let config = limiter.dynamic_config.as_ref().unwrap();
        let cpu_util = 0.76;

        let mut current = config.max_concurrency;
        let mut min_step = usize::MAX;

        // Loop until current stops decreasing
        loop {
            let new_current = limiter.calculate_new_concurrency(current, cpu_util, 10, config);

            // If no decrease, stop
            if new_current == current {
                break;
            }

            // Calculate step and record minimum
            let step = current - new_current;
            min_step = min_step.min(step);

            // Continue with new_current as next current
            current = new_current;

            // Safety: stop if we reach base_concurrency
            if current <= config.base_concurrency {
                break;
            }
        }

        assert_eq!(min_step, 1, "minimum decrease step should be 1");
    }

    #[test]
    fn test_no_decrease_at_base() {
        let limiter = create_test_limiter_with_dynamic(6.0, 12.0, 0.85);
        let config = limiter.dynamic_config.as_ref().unwrap();
        let current = config.base_concurrency;

        let new = limiter.calculate_new_concurrency(current, 0.85, 10, config);

        assert_eq!(new, current, "should not decrease below base");
    }

    #[test]
    fn test_no_change_without_queue_pressure() {
        let limiter = create_test_limiter_with_dynamic(6.0, 12.0, 0.4);
        let config = limiter.dynamic_config.as_ref().unwrap();
        let current = config.base_concurrency;

        let new = limiter.calculate_new_concurrency(current, 0.4, 10, config);

        assert_eq!(new, current, "should not change with low queue");
    }

    #[test]
    fn test_no_change_at_normal_cpu() {
        let limiter = create_test_limiter_with_dynamic(6.0, 12.0, 0.7);
        let config = limiter.dynamic_config.as_ref().unwrap();
        let current = (config.base_concurrency + config.max_concurrency) / 2;

        let new = limiter.calculate_new_concurrency(current, 0.7, 25, config);

        assert_eq!(new, current, "should not change when CPU in normal range");
    }

    #[test]
    fn test_step_size_gradual_adjustment() {
        let limiter = create_test_limiter_with_dynamic(6.0, 12.0, 0.3);
        let config = limiter.dynamic_config.as_ref().unwrap();
        let base = config.base_concurrency;

        // Increase uses 1/5 of gap to target
        let new_increase = limiter.calculate_new_concurrency(base, 0.3, 25, config);
        let estimated = (base as f64 * 0.65 / 0.3) as usize;
        let gap = estimated - base;
        let expected_delta = (gap / 5).max(1);
        assert_eq!(
            new_increase,
            base + expected_delta,
            "increase delta should be 1/5 of gap"
        );

        // Decrease uses 1/2 of gap to target
        let max = config.max_concurrency;
        let new_decrease = limiter.calculate_new_concurrency(max, 0.9, 10, config);
        let estimated_dec = (max as f64 * 0.75 / 0.9) as usize;
        let gap_dec = max - estimated_dec;
        let expected_delta_dec = (gap_dec / 2).max(1);
        assert_eq!(
            new_decrease,
            max - expected_delta_dec,
            "decrease delta should be 1/2 of gap"
        );
    }

    #[tokio::test]
    async fn test_adjust_once_increases() {
        let mut limiter = create_test_limiter_with_dynamic(10.0, 20.0, 0.4);
        limiter.waiting_count.store(30, Ordering::SeqCst);

        limiter.adjust_concurrency_once().await.unwrap();

        let new_val = limiter.max_permits.load(Ordering::SeqCst);
        let base = limiter.dynamic_config.as_ref().unwrap().base_concurrency;
        let max = limiter.dynamic_config.as_ref().unwrap().max_concurrency;
        assert!(
            new_val > base,
            "should increase from {}, got {}",
            base,
            new_val
        );
        assert!(new_val <= max, "should not exceed max");
    }

    #[tokio::test]
    async fn test_adjust_once_decreases() {
        let mut limiter = create_test_limiter_with_dynamic(10.0, 20.0, 0.85);
        let max = limiter.dynamic_config.as_ref().unwrap().max_concurrency;
        limiter.max_permits.store(max, Ordering::SeqCst);

        limiter.adjust_concurrency_once().await.unwrap();

        let new_val = limiter.max_permits.load(Ordering::SeqCst);
        let base = limiter.dynamic_config.as_ref().unwrap().base_concurrency;
        assert!(
            new_val < max,
            "should decrease from {}, got {}",
            max,
            new_val
        );
        assert!(new_val >= base, "should not go below base");
    }

    #[tokio::test]
    async fn test_adjust_once_stable() {
        let mut limiter = create_test_limiter_with_dynamic(10.0, 20.0, 0.65);
        let mid = (limiter.dynamic_config.as_ref().unwrap().base_concurrency
            + limiter.dynamic_config.as_ref().unwrap().max_concurrency)
            / 2;
        limiter.max_permits.store(mid, Ordering::SeqCst);
        limiter.waiting_count.store(5, Ordering::SeqCst);

        limiter.adjust_concurrency_once().await.unwrap();

        assert_eq!(limiter.max_permits.load(Ordering::SeqCst), mid);
    }

    #[test]
    fn test_coprocessor_limiter_config_validation() {
        // Valid dynamic config
        let mut config = CoprocessorLimiterConfig::default();
        config.enable_dynamic_global_concurrency = true;
        config.keyspace_concurrency_factor = 0.0;
        config.validate().unwrap();

        // Invalid: keyspace factor non-zero when dynamic enabled
        let mut config = CoprocessorLimiterConfig::default();
        config.enable_dynamic_global_concurrency = true;
        config.keyspace_concurrency_factor = 2.0;
        assert!(config.validate().is_err());

        // Invalid: max < base
        let mut config = CoprocessorLimiterConfig::default();
        config.enable_dynamic_global_concurrency = true;
        config.keyspace_concurrency_factor = 0.0;
        config.max_global_concurrency_factor = 5.0;
        config.global_concurrency_factor = 6.0;
        assert!(config.validate().is_err());

        // Invalid: target_cpu_util out of range
        let mut config = CoprocessorLimiterConfig::default();
        config.enable_dynamic_global_concurrency = true;
        config.keyspace_concurrency_factor = 0.0;
        config.global_concurrency_target_cpu_util = 1.5;
        assert!(config.validate().is_err());

        // Invalid: cpu_upper_guard <= target_cpu_util
        let mut config = CoprocessorLimiterConfig::default();
        config.enable_dynamic_global_concurrency = true;
        config.keyspace_concurrency_factor = 0.0;
        config.global_concurrency_target_cpu_util = 0.7;
        config.global_concurrency_cpu_upper_guard = 0.6;
        assert!(config.validate().is_err());
    }

    // CPU change pattern for stress tests
    #[derive(Clone, Copy)]
    enum CpuPattern {
        Increasing, // CPU gradually increases from low to high
        Decreasing, // CPU gradually decreases from high to low
        Random,     // CPU randomly fluctuates within range
    }

    // Stress test harness for simplified test writing
    struct StressTestHarness {
        initial_cpu: f64,
        cpu_range: (f64, f64),
        cpu_pattern: CpuPattern,
        initial_concurrency: Option<usize>,
        start_at_max: bool,
        adjust_interval: Duration,
        test_duration: Duration,
        worker_hold_ms_min: u64,
        worker_hold_ms_max: u64,
        min_cpu_cores: usize,
        base_factor: f64,
        max_factor: f64,
        target_cpu_util: f64,
        cpu_upper_guard: f64,
        queue_threshold: usize,
        num_workers: Option<usize>, // Custom worker count (None = auto-calculate)
    }

    impl StressTestHarness {
        fn new() -> Self {
            Self {
                initial_cpu: 0.6,
                cpu_range: (0.4, 0.85), // Random CPU fluctuations range
                cpu_pattern: CpuPattern::Random, // Default to random
                initial_concurrency: None,
                start_at_max: false,
                adjust_interval: Duration::from_millis(500), // Adjustment interval: 500ms
                test_duration: Duration::from_secs(2),       // Test duration: 2 seconds
                worker_hold_ms_min: 100,                     // Worker hold time min: 100ms
                worker_hold_ms_max: 300,                     // Worker hold time max: 300ms
                min_cpu_cores: 4,                            // Minimum CPU cores for testing
                base_factor: 6.0,                            /* Base concurrency factor: 6 *
                                                              * cpu_cores */
                max_factor: 12.0,      // Max concurrency factor: 12 * cpu_cores
                target_cpu_util: 0.65, // Target CPU utilization: 0.65
                cpu_upper_guard: 0.75, // CPU upper guard: 0.75
                queue_threshold: 5,    // Queue threshold: 5 (lower for testing)
                num_workers: None,     // Auto-calculate worker count
            }
        }

        fn with_cpu_range(mut self, cpu_range: (f64, f64)) -> Self {
            self.cpu_range = cpu_range;
            self
        }

        fn with_cpu_pattern(mut self, pattern: CpuPattern) -> Self {
            self.cpu_pattern = pattern;
            self
        }

        fn with_initial_cpu(mut self, initial_cpu: f64) -> Self {
            self.initial_cpu = initial_cpu;
            self
        }

        #[allow(dead_code)]
        fn with_initial_concurrency(mut self, initial_concurrency: Option<usize>) -> Self {
            self.initial_concurrency = initial_concurrency;
            self
        }

        fn start_at_max_concurrency(mut self) -> Self {
            self.start_at_max = true;
            self
        }

        fn with_num_workers(mut self, num_workers: usize) -> Self {
            self.num_workers = Some(num_workers);
            self
        }

        fn with_adjust_interval(mut self, adjust_interval: Duration) -> Self {
            self.adjust_interval = adjust_interval;
            self
        }

        fn with_test_duration(mut self, test_duration: Duration) -> Self {
            self.test_duration = test_duration;
            self
        }

        fn with_worker_hold_time(mut self, min_ms: u64, max_ms: u64) -> Self {
            self.worker_hold_ms_min = min_ms;
            self.worker_hold_ms_max = max_ms;
            self
        }

        fn with_concurrency_factors(
            mut self,
            min_cpu_cores: usize,
            base_factor: f64,
            max_factor: f64,
        ) -> Self {
            self.min_cpu_cores = min_cpu_cores;
            self.base_factor = base_factor;
            self.max_factor = max_factor;
            self
        }

        fn with_target_cpu_util(mut self, target_cpu_util: f64) -> Self {
            self.target_cpu_util = target_cpu_util;
            self
        }

        fn with_cpu_upper_guard(mut self, cpu_upper_guard: f64) -> Self {
            self.cpu_upper_guard = cpu_upper_guard;
            self
        }

        fn with_queue_threshold(mut self, queue_threshold: usize) -> Self {
            self.queue_threshold = queue_threshold;
            self
        }

        // Create adjustment recorder callback
        fn create_adjustment_recorder(
            test_start: std::time::Instant,
        ) -> (
            Arc<Mutex<Vec<AdjustmentRecord>>>,
            impl Fn(f64, usize, usize, usize) + Send + Sync + 'static,
        ) {
            let records = Arc::new(Mutex::new(Vec::new()));
            let records_clone = records.clone();

            let callback = move |cpu_util: f64,
                                 queue_len: usize,
                                 old_concurrency: usize,
                                 new_concurrency: usize| {
                let direction = match new_concurrency.cmp(&old_concurrency) {
                    std::cmp::Ordering::Greater => Direction::Increase,
                    std::cmp::Ordering::Less => Direction::Decrease,
                    std::cmp::Ordering::Equal => Direction::NoChange,
                };

                records_clone.lock().unwrap().push(AdjustmentRecord {
                    timestamp: test_start.elapsed().as_secs_f64(),
                    cpu_util,
                    queue_len,
                    old_concurrency,
                    new_concurrency,
                    direction,
                });
            };

            (records, callback)
        }

        // Create limiter with callback for stress tests
        fn create_limiter_with_callback<F>(
            callback: F,
            adjust_interval: Duration,
            min_cpu_cores: usize,
            base_factor: f64,
            max_factor: f64,
            target_cpu_util: f64,
            cpu_upper_guard: f64,
            queue_threshold: usize,
        ) -> (Arc<super::WorkerLimiter>, Arc<super::CpuSampler>)
        where
            F: Fn(f64, usize, usize, usize) + Send + Sync + 'static,
        {
            let cpu_cores = min_cpu_cores as f64;
            let base_concurrency = super::MIN_CONCURRENCY.max((cpu_cores * base_factor) as usize);
            let max_concurrency = super::MIN_CONCURRENCY.max((cpu_cores * max_factor) as usize);

            let cpu_sampler = Arc::new(super::CpuSampler::new());

            let limiter = Arc::new(super::WorkerLimiter {
                keyspace_concurrency_factor: 0.0,
                wait_timeout: Duration::from_secs(20),
                max_queue_size: 1000,
                global_semaphore: Arc::new(Semaphore::new(base_concurrency)),
                keyspace_semaphores: Arc::new(DashMap::new()),
                worker_type: WorkerType::Coprocessor,
                waiting_count: Arc::new(AtomicI64::new(0)),
                dynamic_config: Some(super::DynamicConfig {
                    base_concurrency,
                    max_concurrency,
                    target_cpu_util,
                    cpu_upper_guard,
                    queue_threshold,
                    adjust_interval,
                    adjustment_callback: Some(Arc::new(callback)),
                }),
                max_permits: Arc::new(AtomicUsize::new(base_concurrency)),
                cpu_sampler: (*cpu_sampler).clone(),
            });

            (limiter, cpu_sampler)
        }

        // Spawn request workers
        async fn spawn_request_workers(
            limiter: Arc<super::WorkerLimiter>,
            count: usize,
            worker_hold_ms_min: u64,
            worker_hold_ms_max: u64,
        ) -> Vec<tokio::task::JoinHandle<()>> {
            let mut handles = vec![];
            for _ in 0..count {
                let limiter_clone = limiter.clone();
                let handle = tokio::spawn(async move {
                    loop {
                        if let Some(_permit) = limiter_clone.acquire_permit(0).await {
                            let hold_ms = rand::random::<u64>()
                                % (worker_hold_ms_max - worker_hold_ms_min)
                                + worker_hold_ms_min;
                            tokio::time::sleep(Duration::from_millis(hold_ms)).await;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                });
                handles.push(handle);
            }
            handles
        }

        // Spawn CPU simulator
        async fn spawn_cpu_simulator(
            cpu_sampler: Arc<super::CpuSampler>,
            cpu_range: (f64, f64),
            cpu_pattern: CpuPattern,
            adjust_interval: Duration,
            test_duration: Duration,
        ) -> tokio::task::JoinHandle<()> {
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(adjust_interval);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let start_time = std::time::Instant::now();

                loop {
                    interval.tick().await;
                    let cpu_val = match cpu_pattern {
                        CpuPattern::Increasing => {
                            // Gradually increase from low to high
                            let progress = (start_time.elapsed().as_secs_f64()
                                / test_duration.as_secs_f64())
                            .min(1.0);
                            cpu_range.0 + (cpu_range.1 - cpu_range.0) * progress
                        }
                        CpuPattern::Decreasing => {
                            // Gradually decrease from high to low
                            let progress = (start_time.elapsed().as_secs_f64()
                                / test_duration.as_secs_f64())
                            .min(1.0);
                            cpu_range.1 - (cpu_range.1 - cpu_range.0) * progress
                        }
                        CpuPattern::Random => {
                            // Random fluctuation within range
                            cpu_range.0 + (cpu_range.1 - cpu_range.0) * (rand::random::<f64>())
                        }
                    };
                    cpu_sampler.set_test_cpu_util(cpu_val);
                }
            })
        }

        async fn run(self) -> StressTestResults {
            let test_start = std::time::Instant::now();
            let (records, callback) = Self::create_adjustment_recorder(test_start);
            let (limiter, cpu_sampler) = Self::create_limiter_with_callback(
                callback,
                self.adjust_interval,
                self.min_cpu_cores,
                self.base_factor,
                self.max_factor,
                self.target_cpu_util,
                self.cpu_upper_guard,
                self.queue_threshold,
            );

            let config = limiter
                .dynamic_config
                .as_ref()
                .expect("limiter should have dynamic_config");
            let base_concurrency = config.base_concurrency;
            let max_concurrency = config.max_concurrency;
            // Use custom num_workers if provided, otherwise create queue pressure
            let num_workers = self
                .num_workers
                .unwrap_or_else(|| base_concurrency + (max_concurrency - base_concurrency) + 2);

            cpu_sampler.set_test_cpu_util(self.initial_cpu);
            if let Some(init_concurrency) = self.initial_concurrency {
                limiter
                    .max_permits
                    .store(init_concurrency, Ordering::SeqCst);
            }
            if self.start_at_max {
                limiter.max_permits.store(max_concurrency, Ordering::SeqCst);
            }

            // Start adjustment loop
            let limiter_for_loop = (*limiter).clone();
            let adjustment_handle = tokio::spawn(async move {
                limiter_for_loop.run_concurrency_adjustment_loop().await;
            });

            // Spawn workers and CPU simulator
            let _workers = Self::spawn_request_workers(
                limiter.clone(),
                num_workers,
                self.worker_hold_ms_min,
                self.worker_hold_ms_max,
            )
            .await;
            let _cpu_sim = Self::spawn_cpu_simulator(
                cpu_sampler,
                self.cpu_range,
                self.cpu_pattern,
                self.adjust_interval,
                self.test_duration,
            )
            .await;

            // Run for test duration
            tokio::time::sleep(self.test_duration).await;
            adjustment_handle.abort();

            let adjustment_records = records
                .lock()
                .expect("should acquire lock on records")
                .clone();

            StressTestResults {
                records: adjustment_records,
                harness: self,
                base_concurrency,
                max_concurrency,
            }
        }
    }

    // Test results with minimal helpers
    struct StressTestResults {
        records: Vec<AdjustmentRecord>,
        harness: StressTestHarness,
        base_concurrency: usize,
        max_concurrency: usize,
    }

    impl StressTestResults {
        // Basic validation
        fn assert_min_records(&self) -> &Self {
            assert!(!self.records.is_empty(), "No adjustments recorded");
            // Calculate minimum expected adjustments based on test_duration and
            // adjust_interval Account for first tick delay and timing
            // precision: (duration / interval) - 1
            let expected_cycles = (self.harness.test_duration.as_secs_f64()
                / self.harness.adjust_interval.as_secs_f64())
            .floor() as usize;
            // Subtract 1 to account for timing tolerance: first tick delay, async task
            // startup, system scheduling
            let min_expected = expected_cycles.saturating_sub(3).max(1);
            assert!(
                self.records.len() >= min_expected,
                "Expected at least {} adjustments (test_duration={:.1}s, adjust_interval={:.1}s), got {}",
                min_expected,
                self.harness.test_duration.as_secs_f64(),
                self.harness.adjust_interval.as_secs_f64(),
                self.records.len()
            );
            self
        }

        // Bounds checking
        fn assert_bounds(&self) -> &Self {
            assert!(
                self.records.iter().all(|r| {
                    r.new_concurrency >= self.base_concurrency
                        && r.new_concurrency <= self.max_concurrency
                }),
                "Concurrency out of bounds"
            );
            self
        }

        // Validate that concurrency adjustments are gradual: each step should not
        // exceed half of the adjustment space to prevent sudden jumps
        fn assert_step_sizes(&self) -> &Self {
            let max_delta = (self.max_concurrency - self.base_concurrency) / 2;
            for record in &self.records {
                let delta = if record.new_concurrency > record.old_concurrency {
                    record
                        .new_concurrency
                        .saturating_sub(record.old_concurrency)
                } else {
                    record
                        .old_concurrency
                        .saturating_sub(record.new_concurrency)
                };

                if delta > 0 {
                    assert!(
                        delta <= max_delta,
                        "Single step too large at t={:.1}s: {} -> {} (delta={}), should be gradual",
                        record.timestamp,
                        record.old_concurrency,
                        record.new_concurrency,
                        delta
                    );
                }
            }
            self
        }

        // Assert that increases occurred: verify meaningful increase count and no
        // decreases
        fn assert_increases_occurred(&self) -> &Self {
            let increases = self
                .records
                .iter()
                .filter(|r| r.direction == Direction::Increase)
                .count();
            // Expect at least 2 increases to demonstrate adjustment behavior
            assert!(
                increases >= 2,
                "Expected at least 2 increases to demonstrate increase behavior, got {}",
                increases
            );

            let decreases = self
                .records
                .iter()
                .filter(|r| r.direction == Direction::Decrease)
                .count();
            assert_eq!(decreases, 0, "Should have no decreases during increase");
            self
        }

        // Assert that decreases occurred: verify meaningful decrease count and no
        // increases
        fn assert_decreases_occurred(&self) -> &Self {
            let decreases = self
                .records
                .iter()
                .filter(|r| r.direction == Direction::Decrease)
                .count();
            // Expect at least 2 decreases to demonstrate adjustment behavior
            assert!(
                decreases >= 2,
                "Expected at least 2 decreases to demonstrate decrease behavior, got {}",
                decreases
            );

            let increases = self
                .records
                .iter()
                .filter(|r| r.direction == Direction::Increase)
                .count();
            assert_eq!(increases, 0, "Should have no increases during decrease");
            self
        }

        // Assert upward trend: concurrency increases overall and reaches at least
        // midpoint
        fn assert_trend_upward(&self) -> &Self {
            let first_concurrency = self.records.first().unwrap().old_concurrency;
            let last_concurrency = self.records.last().unwrap().new_concurrency;
            assert!(
                last_concurrency > first_concurrency,
                "Concurrency should increase: {} -> {}",
                first_concurrency,
                last_concurrency
            );

            let midpoint = (self.base_concurrency + self.max_concurrency) / 2;
            assert!(
                last_concurrency >= midpoint,
                "Final concurrency {} should reach at least midpoint {}",
                last_concurrency,
                midpoint
            );
            self
        }

        // Assert downward trend: concurrency decreases overall and drops significantly
        // below max
        fn assert_trend_downward(&self) -> &Self {
            let first_concurrency = self.records.first().unwrap().old_concurrency;
            let last_concurrency = self.records.last().unwrap().new_concurrency;
            assert!(
                last_concurrency < first_concurrency,
                "Concurrency should decrease: {} -> {}",
                first_concurrency,
                last_concurrency
            );

            let midpoint = (self.base_concurrency + self.max_concurrency) / 2;
            let decrease_target = self.max_concurrency - (self.max_concurrency - midpoint) / 2;
            assert!(
                last_concurrency <= decrease_target,
                "Final concurrency {} should drop below target {} (max={}, midpoint={})",
                last_concurrency,
                decrease_target,
                self.max_concurrency,
                midpoint
            );
            self
        }

        // Assert queue pressure exists: average queue length >= threshold
        fn assert_queue_pressure(&self) -> &Self {
            let avg_queue_len =
                self.records.iter().map(|r| r.queue_len).sum::<usize>() / self.records.len();
            assert!(
                avg_queue_len >= self.harness.queue_threshold,
                "Average queue length {} should be >= threshold {}",
                avg_queue_len,
                self.harness.queue_threshold
            );
            self
        }

        // Assert high CPU is sustained: average CPU utilization >= upper guard
        fn assert_high_cpu_sustained(&self) -> &Self {
            let avg_cpu_util =
                self.records.iter().map(|r| r.cpu_util).sum::<f64>() / self.records.len() as f64;
            assert!(
                avg_cpu_util >= self.harness.cpu_upper_guard,
                "Average CPU util {:.3} should be >= upper guard {:.3}",
                avg_cpu_util,
                self.harness.cpu_upper_guard
            );
            self
        }

        // Assert each adjustment decision matches business logic conditions
        fn assert_decision_correctness(&self) -> &Self {
            for record in &self.records {
                match record.direction {
                    Direction::Increase => {
                        assert!(
                            record.cpu_util < self.harness.target_cpu_util
                                && record.queue_len >= self.harness.queue_threshold,
                            "Invalid increase at t={:.1}s: cpu={:.3}, queue={}, should not increase",
                            record.timestamp,
                            record.cpu_util,
                            record.queue_len
                        );
                    }
                    Direction::Decrease => {
                        assert!(
                            record.cpu_util >= self.harness.cpu_upper_guard,
                            "Invalid decrease at t={:.1}s: cpu={:.3}, should not decrease",
                            record.timestamp,
                            record.cpu_util
                        );
                    }
                    Direction::NoChange => {}
                }
            }
            self
        }

        // Assert CPU utilization stays within simulated range
        fn assert_cpu_in_range(&self, cpu_range: (f64, f64)) -> &Self {
            for record in &self.records {
                assert!(
                    record.cpu_util >= cpu_range.0 && record.cpu_util <= cpu_range.1,
                    "CPU util {:.3} out of range ({:.3}, {:.3})",
                    record.cpu_util,
                    cpu_range.0,
                    cpu_range.1
                );
            }
            self
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_increases_at_low_cpu() {
        let results = StressTestHarness::new()
            .with_cpu_range((0.3, 0.5)) // Low CPU usage range
            .with_cpu_pattern(CpuPattern::Increasing) // CPU gradually increases
            .with_initial_cpu(0.3) // Start at low end
            .with_adjust_interval(Duration::from_millis(500)) // Adjustment interval: 500ms
            .with_test_duration(Duration::from_secs(5)) // Test duration: 5 seconds (long enough to reach max)
            .with_worker_hold_time(100, 300) // Worker hold time: 100-300ms
            .with_concurrency_factors(4, 6.0, 12.0) // min_cpu_cores=4, base_factor=6.0, max_factor=12.0
            .with_target_cpu_util(0.65) // Target CPU utilization: 0.65
            .with_cpu_upper_guard(0.75) // CPU upper guard: 0.75
            .with_queue_threshold(5) // Queue threshold: 5 (lower for testing)
            .run()
            .await;

        results
            .assert_min_records()
            .assert_bounds()
            .assert_increases_occurred()
            .assert_step_sizes()
            .assert_trend_upward()
            .assert_queue_pressure();

        // Verify max_concurrency boundary is reached (within tolerance of 2)
        let final_concurrency = results.records.last().unwrap().new_concurrency;
        assert!(
            final_concurrency >= results.max_concurrency - 2,
            "Should reach close to max_concurrency ({}), got {}",
            results.max_concurrency,
            final_concurrency
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_decreases_at_high_cpu() {
        let results = StressTestHarness::new()
            .with_cpu_range((0.8, 0.9)) // High CPU usage range
            .with_cpu_pattern(CpuPattern::Decreasing) // CPU gradually decreases
            .with_initial_cpu(0.9) // Start at high end
            .with_adjust_interval(Duration::from_millis(500)) // Adjustment interval: 500ms
            .with_test_duration(Duration::from_secs(12)) // Test duration: 12 seconds (gradual decrease is slower, needs more time)
            .with_worker_hold_time(100, 300) // Worker hold time: 100-300ms
            .with_concurrency_factors(4, 6.0, 12.0) // min_cpu_cores=4, base_factor=6.0, max_factor=12.0
            .with_target_cpu_util(0.65) // Target CPU utilization: 0.65
            .with_cpu_upper_guard(0.75) // CPU upper guard: 0.75
            .with_queue_threshold(5) // Queue threshold: 5 (lower for testing)
            .start_at_max_concurrency()
            .run()
            .await;

        // Gradual decrease implementation acquires permits one by one, which is
        // slower than the previous acquire_many() approach. This is intentional
        // (per review Comment 3) to make concurrency reduction smoother. Each
        // permit acquisition may take 50-100ms waiting for workers to release,
        // and with MissedTickBehavior::Delay, long adjustments push subsequent
        // adjustments further apart. When reducing from max_concurrency (48) to
        // base_concurrency (24), we need to reduce 24 permits, which can take
        // 1-2 seconds per adjustment cycle. This significantly reduces the
        // number of adjustments that can complete within the test duration.
        // Allow substantial tolerance for this timing variability.
        let expected_cycles = (results.harness.test_duration.as_secs_f64()
            / results.harness.adjust_interval.as_secs_f64())
        .floor() as usize;
        let min_expected = expected_cycles.saturating_sub(16).max(5);
        assert!(
            results.records.len() >= min_expected,
            "Expected at least {} adjustments (test_duration={:.1}s, adjust_interval={:.1}s), got {}",
            min_expected,
            results.harness.test_duration.as_secs_f64(),
            results.harness.adjust_interval.as_secs_f64(),
            results.records.len()
        );

        results
            .assert_bounds()
            .assert_decreases_occurred()
            .assert_step_sizes()
            .assert_trend_downward()
            .assert_high_cpu_sustained();

        // Verify base_concurrency boundary is reached. Gradual decrease is slower,
        // so allow more tolerance for final concurrency (within tolerance of 10).
        let final_concurrency = results.records.last().unwrap().new_concurrency;
        assert!(
            final_concurrency <= results.base_concurrency + 10,
            "Should reach close to base_concurrency ({}), got {}",
            results.base_concurrency,
            final_concurrency
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_no_increase_without_queue_pressure() {
        let results = StressTestHarness::new()
            .with_cpu_range((0.3, 0.4)) // Low CPU usage range
            .with_cpu_pattern(CpuPattern::Random)
            .with_initial_cpu(0.3) // Low CPU, below target 0.65
            .with_adjust_interval(Duration::from_millis(500))
            .with_test_duration(Duration::from_secs(3))
            .with_worker_hold_time(100, 300)
            .with_concurrency_factors(4, 6.0, 12.0)
            .with_target_cpu_util(0.65)
            .with_cpu_upper_guard(0.75)
            .with_queue_threshold(5)
            .with_num_workers(10) // Low worker count: no queue pressure (base=24, this spawns only 10)
            .run()
            .await;

        results.assert_min_records().assert_bounds();

        // Verify no increase occurred despite low CPU
        let increases = results
            .records
            .iter()
            .filter(|r| r.direction == Direction::Increase)
            .count();
        assert_eq!(
            increases, 0,
            "Should have no increases without queue pressure, got {}",
            increases
        );

        // Verify concurrency stayed stable (within 2 of initial)
        let initial_concurrency = results.records.first().unwrap().old_concurrency;
        let final_concurrency = results.records.last().unwrap().new_concurrency;
        assert!(
            (final_concurrency as i32 - initial_concurrency as i32).abs() <= 2,
            "Concurrency should stay stable without queue pressure: initial={}, final={}",
            initial_concurrency,
            final_concurrency
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_stays_stable_in_middle_zone() {
        let results = StressTestHarness::new()
            .with_cpu_range((0.66, 0.74)) // Oscillate within middle zone (0.65-0.75)
            .with_cpu_pattern(CpuPattern::Random)
            .with_initial_cpu(0.70)
            .with_adjust_interval(Duration::from_millis(500))
            .with_test_duration(Duration::from_secs(3)) // 6 adjustment cycles
            .with_worker_hold_time(100, 300)
            .with_concurrency_factors(4, 6.0, 12.0)
            .with_target_cpu_util(0.65)
            .with_cpu_upper_guard(0.75)
            .with_queue_threshold(5)
            // Use default num_workers (creates queue pressure to verify it's ignored)
            .run()
            .await;

        results.assert_min_records().assert_bounds();

        // Verify stability: No increase or decrease despite CPU oscillations
        let increases = results
            .records
            .iter()
            .filter(|r| r.direction == Direction::Increase)
            .count();
        let decreases = results
            .records
            .iter()
            .filter(|r| r.direction == Direction::Decrease)
            .count();

        assert_eq!(
            increases, 0,
            "Should have no increases in middle zone, got {}",
            increases
        );
        assert_eq!(
            decreases, 0,
            "Should have no decreases in middle zone, got {}",
            decreases
        );

        // Verify concurrency stayed stable (within ±1 tolerance)
        let initial_concurrency = results.records.first().unwrap().old_concurrency;
        let final_concurrency = results.records.last().unwrap().new_concurrency;
        assert!(
            (final_concurrency as i32 - initial_concurrency as i32).abs() <= 1,
            "Concurrency should stay stable (within ±1) in middle zone: initial={}, final={}",
            initial_concurrency,
            final_concurrency
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_adjusts_correctly_under_random_cpu() {
        let results = StressTestHarness::new()
            .with_cpu_range((0.4, 0.85)) // Random CPU fluctuations range
            .with_cpu_pattern(CpuPattern::Random) // CPU randomly fluctuates
            .with_initial_cpu(0.6)
            .with_adjust_interval(Duration::from_millis(500)) // Adjustment interval: 500ms
            .with_test_duration(Duration::from_secs(2)) // Test duration: 2 seconds
            .with_worker_hold_time(100, 300) // Worker hold time: 100-300ms
            .with_concurrency_factors(4, 6.0, 12.0) // min_cpu_cores=4, base_factor=6.0, max_factor=12.0
            .with_target_cpu_util(0.65) // Target CPU utilization: 0.65
            .with_cpu_upper_guard(0.75) // CPU upper guard: 0.75
            .with_queue_threshold(5) // Queue threshold: 5 (lower for testing)
            .run()
            .await;

        results
            .assert_min_records()
            .assert_bounds()
            .assert_step_sizes()
            .assert_decision_correctness()
            .assert_cpu_in_range((0.4, 0.85));
    }
}
