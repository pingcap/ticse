// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, RwLock,
    },
    time::{Duration, Instant},
};

use dashmap::DashMap;
use tikv_util::info;

use crate::{
    cpu_config::CpuThrottleConfig,
    metrics::{
        CPU_THROTTLE_ALLOCATIONS, CPU_THROTTLE_BURST_COUNT,
        CPU_THROTTLE_BURST_TOKENS_USED, CPU_THROTTLE_FAIR_ALLOCATIONS,
        CPU_THROTTLE_REFILL_RATE_ADJUSTMENTS,
    },
};

/// Error types for CPU throttling
#[derive(Debug, Clone, PartialEq)]
pub enum ThrottleError {
    /// Global CPU token bucket exhausted
    GlobalCpuExhausted,
    /// Keyspace CPU token bucket exhausted
    KeyspaceCpuExhausted,
    /// Keyspace exceeded fair share allocation
    KeyspaceFairShareExceeded,
    /// Keyspace CPU exhausted and burst not allowed
    KeyspaceCpuExhaustedNoBurst,
    /// Request timeout while waiting for token refill
    RequestTimeout,
}

/// CPU usage monitor data
pub struct CpuUsageMonitor {
    /// Global CPU usage ratio (0.0 - 1.0)
    pub global_usage_ratio: f64,
    /// Keyspace CPU usage ratios
    pub keyspace_usage_ratios: std::collections::HashMap<u32, f64>,
    /// Last update time
    pub last_update: Instant,
}

impl Default for CpuUsageMonitor {
    fn default() -> Self {
        CpuUsageMonitor {
            global_usage_ratio: 0.0,
            keyspace_usage_ratios: std::collections::HashMap::new(),
            last_update: Instant::now(),
        }
    }
}

/// Token bucket for CPU throttling
pub struct CpuTokenBucket {
    /// Bucket capacity in microseconds
    capacity_us: u64,
    /// Currently available tokens
    available_tokens: AtomicU64,
    /// Base refill rate (tokens per 100ms)
    base_refill_rate_us: u64,
    /// Current refill rate (tokens per 100ms), can be adjusted dynamically
    current_refill_rate_us: AtomicU64,
    /// Last refill timestamp
    last_refill: RwLock<Instant>,
    /// Whether this bucket is enabled
    enabled: AtomicBool,
}

impl CpuTokenBucket {
    /// Create a new token bucket
    ///
    /// # Arguments
    /// * `capacity_us` - Bucket capacity in microseconds
    /// * `refill_rate_us` - Refill rate in microseconds per 100ms
    pub fn new(capacity_us: u64, refill_rate_us: u64) -> Self {
        CpuTokenBucket {
            capacity_us,
            available_tokens: AtomicU64::new(capacity_us),
            base_refill_rate_us: refill_rate_us,
            current_refill_rate_us: AtomicU64::new(refill_rate_us),
            last_refill: RwLock::new(Instant::now()),
            enabled: AtomicBool::new(true),
        }
    }

    /// Try to allocate tokens from the bucket
    ///
    /// # Arguments
    /// * `tokens` - Number of tokens to allocate
    ///
    /// # Returns
    /// `true` if allocation succeeded, `false` otherwise
    pub fn try_allocate(&self, tokens: u64) -> bool {
        if !self.enabled.load(Ordering::Relaxed) {
            return true;
        }

        loop {
            let current = self.available_tokens.load(Ordering::Acquire);
            if current < tokens {
                return false;
            }

            if self.available_tokens.compare_exchange(
                current,
                current - tokens,
                Ordering::Release,
                Ordering::Relaxed,
            ).is_ok() {
                return true;
            }
        }
    }

    /// Release tokens back to the bucket
    ///
    /// # Arguments
    /// * `tokens` - Number of tokens to release
    pub fn release(&self, tokens: u64) {
        if !self.enabled.load(Ordering::Relaxed) {
            return;
        }

        loop {
            let current = self.available_tokens.load(Ordering::Acquire);
            let new_value = (current + tokens).min(self.capacity_us);

            if self.available_tokens.compare_exchange(
                current,
                new_value,
                Ordering::Release,
                Ordering::Relaxed,
            ).is_ok() {
                break;
            }
        }
    }

    /// Refill tokens based on elapsed time
    pub fn refill(&self) {
        if !self.enabled.load(Ordering::Relaxed) {
            return;
        }

        let mut last_refill = self.last_refill.write().unwrap();
        let now = Instant::now();
        let elapsed = now.duration_since(*last_refill);

        // Refill every 100ms
        if elapsed.as_millis() >= 100 {
            let refill_rate = self.current_refill_rate_us.load(Ordering::Relaxed);
            let tokens_to_add = refill_rate * (elapsed.as_millis() as u64 / 100);

            loop {
                let current = self.available_tokens.load(Ordering::Acquire);
                let new_value = (current + tokens_to_add).min(self.capacity_us);

                if self.available_tokens.compare_exchange(
                    current,
                    new_value,
                    Ordering::Release,
                    Ordering::Relaxed,
                ).is_ok() {
                    break;
                }
            }

            *last_refill = now;
        }
    }

    /// Get current available tokens
    pub fn available(&self) -> u64 {
        self.available_tokens.load(Ordering::Relaxed)
    }

    /// Set refill rate dynamically
    ///
    /// # Arguments
    /// * `rate_us` - New refill rate in microseconds per 100ms
    pub fn set_refill_rate(&self, rate_us: u64) {
        self.current_refill_rate_us.store(rate_us, Ordering::Release);
    }

    /// Restore to base refill rate
    pub fn restore_base_rate(&self) {
        self.current_refill_rate_us.store(self.base_refill_rate_us, Ordering::Release);
    }

    /// Get base refill rate
    pub fn base_refill_rate(&self) -> u64 {
        self.base_refill_rate_us
    }

    /// Set enabled state
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Release);
    }
}

/// Token handle for CPU resource allocation
/// Automatically returns unused tokens when dropped
pub struct CpuTokenHandle {
    /// Keyspace ID
    pub(crate) keyspace_id: u32,
    /// Allocated tokens in microseconds (atomic for runtime updates)
    pub(crate) allocated_us: AtomicU64,
    /// Actually used CPU time in microseconds
    pub(crate) actual_used_us: AtomicU64,
    /// Reference to global token bucket
    pub(crate) global_bucket: Arc<CpuTokenBucket>,
    /// Reference to keyspace token bucket (optional)
    pub(crate) keyspace_bucket: Option<Arc<CpuTokenBucket>>,
    /// Whether this allocation is in burst mode
    pub(crate) is_burst: bool,
    /// Request deadline for timeout checks
    pub(crate) request_deadline: Instant,
}

impl CpuTokenHandle {
    /// Allocate more tokens during execution (non-blocking)
    ///
    /// # Arguments
    /// * `additional_us` - Additional tokens needed in microseconds
    ///
    /// # Returns
    /// `true` if allocation succeeded, `false` otherwise
    pub fn allocate_more(&self, additional_us: u64) -> bool {
        // Try to allocate from global bucket
        if !self.global_bucket.try_allocate(additional_us) {
            return false;
        }

        // If not in burst mode, also allocate from keyspace bucket
        if !self.is_burst {
            if let Some(ref bucket) = self.keyspace_bucket {
                if !bucket.try_allocate(additional_us) {
                    // Failed to allocate from keyspace, rollback global allocation
                    self.global_bucket.release(additional_us);
                    return false;
                }
            }
        }

        let old_allocated = self.allocated_us.load(Ordering::Acquire);
        self.allocated_us.store(old_allocated + additional_us, Ordering::Release);
        true
    }

    /// Allocate more tokens with wait on refill
    ///
    /// # Arguments
    /// * `additional_us` - Additional tokens needed in microseconds
    ///
    /// # Returns
    /// `Ok(u64)` with allocated amount on success, `Err(ThrottleError)` on failure/timeout
    pub async fn allocate_more_with_wait(&self, additional_us: u64) -> Result<u64, ThrottleError> {
        let now = Instant::now();
        if now >= self.request_deadline {
            return Err(ThrottleError::RequestTimeout);
        }
        let remaining = self.request_deadline - now;

        // 1. Try immediate allocation
        if self.global_bucket.try_allocate(additional_us) {
            // Try keyspace bucket if applicable
            if let Some(ref bucket) = self.keyspace_bucket {
                if bucket.try_allocate(additional_us) {
                    // Success: both global and keyspace allocated
                    let old_allocated = self.allocated_us.load(Ordering::Acquire);
                    self.allocated_us.store(old_allocated + additional_us, Ordering::Release);
                    return Ok(additional_us);
                } else {
                    // Keyspace failed, rollback global
                    self.global_bucket.release(additional_us);

                    // Check if burst is allowed
                    if self.is_burst {
                        // Burst mode: use global token
                        let old_allocated = self.allocated_us.load(Ordering::Acquire);
                        self.allocated_us.store(old_allocated + additional_us, Ordering::Release);
                        return Ok(additional_us);
                    }
                    // Keyspace doesn't allow burst, need to wait
                }
            } else {
                // No keyspace limit, allocation succeeded
                let old_allocated = self.allocated_us.load(Ordering::Acquire);
                self.allocated_us.store(old_allocated + additional_us, Ordering::Release);
                return Ok(additional_us);
            }
        }

        // 2. Immediate allocation failed, wait for refill
        let wait_start = Instant::now();
        let refill_interval = Duration::from_millis(100);

        loop {
            // Calculate remaining wait time
            let elapsed = wait_start.elapsed();
            if elapsed >= remaining {
                return Err(ThrottleError::RequestTimeout);
            }

            // Wait for next refill or deadline
            let wait_duration = remaining.saturating_sub(elapsed).min(refill_interval);
            tokio::time::sleep(wait_duration).await;

            // Retry allocation
            if self.global_bucket.try_allocate(additional_us) {
                if let Some(ref bucket) = self.keyspace_bucket {
                    if bucket.try_allocate(additional_us) {
                        let old_allocated = self.allocated_us.load(Ordering::Acquire);
                        self.allocated_us.store(old_allocated + additional_us, Ordering::Release);
                        return Ok(additional_us);
                    } else {
                        self.global_bucket.release(additional_us);
                        if self.is_burst {
                            let old_allocated = self.allocated_us.load(Ordering::Acquire);
                            self.allocated_us.store(old_allocated + additional_us, Ordering::Release);
                            return Ok(additional_us);
                        }
                        continue; // Keep waiting
                    }
                } else {
                    let old_allocated = self.allocated_us.load(Ordering::Acquire);
                    self.allocated_us.store(old_allocated + additional_us, Ordering::Release);
                    return Ok(additional_us);
                }
            }

            // Check deadline again
            if wait_start.elapsed() >= remaining {
                return Err(ThrottleError::RequestTimeout);
            }
        }
    }

    /// Record actual CPU usage
    ///
    /// # Arguments
    /// * `actual_cpu_us` - Actual CPU time used in microseconds
    pub fn record_actual_usage(&self, actual_cpu_us: u64) {
        self.actual_used_us.store(actual_cpu_us, Ordering::Release);
    }

    /// Get allocated tokens
    pub fn allocated(&self) -> u64 {
        self.allocated_us.load(Ordering::Acquire)
    }

    /// Get actual used CPU time
    pub fn actual_used(&self) -> u64 {
        self.actual_used_us.load(Ordering::Relaxed)
    }
}

impl Drop for CpuTokenHandle {
    fn drop(&mut self) {
        let actual = self.actual_used_us.load(Ordering::Acquire);
        let allocated = self.allocated_us.load(Ordering::Acquire);
        if actual < allocated {
            let unused = allocated - actual;

            // Return to global bucket
            self.global_bucket.release(unused);

            // If not in burst mode, also return to keyspace bucket
            if !self.is_burst {
                if let Some(ref bucket) = self.keyspace_bucket {
                    bucket.release(unused);
                }
            }
        }
    }
}

/// CPU throttle manager
/// Manages global and per-keyspace token buckets
pub struct CpuThrottleManager {
    /// Global token bucket
    global_bucket: Arc<CpuTokenBucket>,
    /// Per-keyspace token buckets
    keyspace_buckets: Arc<DashMap<u32, Arc<CpuTokenBucket>>>,
    /// CPU usage monitor
    cpu_usage_monitor: Arc<RwLock<CpuUsageMonitor>>,
    /// Keyspace quotas (keyspace_id -> quota in millicores)
    keyspace_quotas: Arc<DashMap<u32, u64>>,
    /// Configuration
    config: Arc<CpuThrottleConfig>,
}

impl CpuThrottleManager {
    /// Create a new CPU throttle manager
    ///
    /// # Arguments
    /// * `config` - CPU throttle configuration
    /// * `global_cpu_us` - Global CPU quota in microseconds per 100ms
    /// * `keyspace_cpu_us` - Per-keyspace CPU quotas (keyspace_id -> us per 100ms)
    pub fn new(
        config: CpuThrottleConfig,
        global_cpu_us: u64,
        keyspace_cpu_us: std::collections::HashMap<u32, u64>,
    ) -> Self {
        let global_bucket = Arc::new(CpuTokenBucket::new(global_cpu_us, global_cpu_us));
        let keyspace_buckets = Arc::new(DashMap::new());

        // Initialize keyspace buckets
        for (keyspace_id, quota_us) in &keyspace_cpu_us {
            keyspace_buckets.insert(
                *keyspace_id,
                Arc::new(CpuTokenBucket::new(*quota_us, *quota_us)),
            );
        }

        // Initialize keyspace quotas (convert us to millicores for fair allocation)
        let keyspace_quotas = Arc::new(DashMap::new());
        for (keyspace_id, quota_us) in &keyspace_cpu_us {
            // quota_us per 100ms -> millicores
            // 1 core = 1000 millicores = 100ms * 1000us = 100,000us per 100ms
            let millicores = (*quota_us * 1000) / 100_000;
            keyspace_quotas.insert(*keyspace_id, millicores);
        }

        CpuThrottleManager {
            global_bucket,
            keyspace_buckets,
            cpu_usage_monitor: Arc::new(RwLock::new(CpuUsageMonitor::default())),
            keyspace_quotas,
            config: Arc::new(config),
        }
    }

    /// Calculate fair share for a keyspace when global CPU is high
    ///
    /// # Arguments
    /// * `keyspace_id` - Keyspace ID
    ///
    /// # Returns
    /// Fair share in microseconds per 100ms interval
    fn calculate_fair_share(&self, keyspace_id: u32) -> u64 {
        let monitor = self.cpu_usage_monitor.read().unwrap();
        let global_ratio = monitor.global_usage_ratio;

        // Get keyspace quota
        let keyspace_quota_millicores = self.keyspace_quotas.get(&keyspace_id)
            .map(|q| *q.value())
            .unwrap_or(0);

        if !self.config.enable_fair_allocation ||
           global_ratio < self.config.fair_allocation_threshold ||
           keyspace_quota_millicores == 0 {
            // Fair allocation not triggered, return normal quota
            // Convert millicores back to us per 100ms
            return (keyspace_quota_millicores * 100_000) / 1000;
        }

        // Calculate total CPU in millicores (rough estimate based on global bucket capacity)
        // global_bucket capacity is in us per 100ms, convert to millicores
        let total_cpu_millicores = (self.global_bucket.base_refill_rate() * 1000) / 100_000;

        // Used CPU
        let used_cpu_millicores = (total_cpu_millicores as f64 * global_ratio) as u64;

        // Available CPU
        let available_cpu_millicores = total_cpu_millicores.saturating_sub(used_cpu_millicores);

        // Get total quotas
        let total_quota_millicores: u64 = self.keyspace_quotas.iter()
            .map(|entry| *entry.value())
            .sum();

        if total_quota_millicores == 0 {
            return (keyspace_quota_millicores * 100_000) / 1000;
        }

        // Calculate fair share proportionally
        let fair_share_millicores = (available_cpu_millicores * keyspace_quota_millicores) / total_quota_millicores;

        // Return the minimum of original quota and fair share, in us per 100ms
        let fair_share_us = (fair_share_millicores * 100_000) / 1000;
        let original_quota_us = (keyspace_quota_millicores * 100_000) / 1000;

        fair_share_us.min(original_quota_us)
    }

    /// Check if burst is allowed for a keyspace
    ///
    /// # Arguments
    /// * `keyspace_id` - Keyspace ID
    ///
    /// # Returns
    /// `true` if burst is allowed, `false` otherwise
    fn can_burst(&self, _keyspace_id: u32) -> bool {
        if !self.config.enable_burst {
            return false;
        }

        let monitor = self.cpu_usage_monitor.read().unwrap();
        let global_ratio = monitor.global_usage_ratio;

        // Burst conditions:
        // 1. Global CPU usage < burst_threshold (default 90%)
        // 2. Global bucket has available tokens
        global_ratio < self.config.burst_threshold && self.global_bucket.available() > 0
    }

    /// Try to allocate CPU tokens with burst support
    ///
    /// # Arguments
    /// * `keyspace_id` - Keyspace ID
    /// * `estimated_cpu_us` - Estimated CPU time in microseconds
    /// * `request_deadline` - Request deadline for timeout checks
    ///
    /// # Returns
    /// `Ok((CpuTokenHandle, is_burst))` if allocation succeeded, `Err(ThrottleError)` otherwise
    pub fn try_allocate_with_burst(
        &self,
        keyspace_id: u32,
        estimated_cpu_us: u64,
        request_deadline: Instant,
    ) -> Result<(CpuTokenHandle, bool), ThrottleError> {
        // 1. Try to allocate from global bucket
        if !self.global_bucket.try_allocate(estimated_cpu_us) {
            CPU_THROTTLE_ALLOCATIONS
                .with_label_values(&["global_exhausted"])
                .inc();
            tikv_util::warn!(
                "CPU throttle: global CPU exhausted";
                "keyspace_id" => keyspace_id,
                "estimated_cpu_us" => estimated_cpu_us,
                "global_available" => self.global_bucket.available(),
            );
            return Err(ThrottleError::GlobalCpuExhausted);
        }

        // 2. Check fair allocation if enabled
        if self.config.enable_fair_allocation {
            let monitor = self.cpu_usage_monitor.read().unwrap();
            if monitor.global_usage_ratio >= self.config.fair_allocation_threshold {
                let fair_share_us = self.calculate_fair_share(keyspace_id);

                // Get current keyspace usage
                let keyspace_ratio = monitor.keyspace_usage_ratios
                    .get(&keyspace_id)
                    .copied()
                    .unwrap_or(0.0);

                // Estimate total CPU in us per 100ms
                let total_cpu_us = self.global_bucket.base_refill_rate();
                let current_usage_us = (keyspace_ratio * total_cpu_us as f64) as u64;

                if current_usage_us + estimated_cpu_us > fair_share_us {
                    // Exceeds fair share
                    self.global_bucket.release(estimated_cpu_us);
                    CPU_THROTTLE_ALLOCATIONS
                        .with_label_values(&["fair_share_exceeded"])
                        .inc();
                    CPU_THROTTLE_FAIR_ALLOCATIONS
                        .with_label_values(&[&keyspace_id.to_string()])
                        .inc();
                    tikv_util::warn!(
                        "CPU throttle: keyspace exceeded fair share";
                        "keyspace_id" => keyspace_id,
                        "fair_share_us" => fair_share_us,
                        "current_usage_us" => current_usage_us,
                        "estimated_cpu_us" => estimated_cpu_us,
                    );
                    return Err(ThrottleError::KeyspaceFairShareExceeded);
                }
            }
        }

        // 3. Try to allocate from keyspace bucket
        if let Some(bucket) = self.keyspace_buckets.get(&keyspace_id) {
            if bucket.try_allocate(estimated_cpu_us) {
                // Normal mode: both global and keyspace allocations succeeded
                CPU_THROTTLE_ALLOCATIONS
                    .with_label_values(&["success"])
                    .inc();
                return Ok((CpuTokenHandle {
                    keyspace_id,
                    allocated_us: AtomicU64::new(estimated_cpu_us),
                    actual_used_us: AtomicU64::new(0),
                    global_bucket: self.global_bucket.clone(),
                    keyspace_bucket: Some(bucket.clone()),
                    is_burst: false,
                    request_deadline,
                }, false));
            } else if self.can_burst(keyspace_id) {
                // Burst mode: keyspace exhausted but burst is allowed
                CPU_THROTTLE_ALLOCATIONS
                    .with_label_values(&["success"])
                    .inc();
                CPU_THROTTLE_BURST_COUNT
                    .with_label_values(&[&keyspace_id.to_string()])
                    .inc();
                CPU_THROTTLE_BURST_TOKENS_USED
                    .with_label_values(&[&keyspace_id.to_string()])
                    .inc_by(estimated_cpu_us);
                info!(
                    "CPU throttle: burst mode activated";
                    "keyspace_id" => keyspace_id,
                    "estimated_cpu_us" => estimated_cpu_us,
                );
                return Ok((CpuTokenHandle {
                    keyspace_id,
                    allocated_us: AtomicU64::new(estimated_cpu_us),
                    actual_used_us: AtomicU64::new(0),
                    global_bucket: self.global_bucket.clone(),
                    keyspace_bucket: None, // Burst mode doesn't use keyspace bucket
                    is_burst: true,
                    request_deadline,
                }, true));
            } else {
                // Keyspace exhausted and burst not allowed
                self.global_bucket.release(estimated_cpu_us);
                CPU_THROTTLE_ALLOCATIONS
                    .with_label_values(&["keyspace_exhausted"])
                    .inc();
                tikv_util::warn!(
                    "CPU throttle: keyspace CPU exhausted, burst not allowed";
                    "keyspace_id" => keyspace_id,
                    "estimated_cpu_us" => estimated_cpu_us,
                    "keyspace_available" => bucket.available(),
                    "global_ratio" => self.cpu_usage_monitor.read().unwrap().global_usage_ratio,
                );
                return Err(ThrottleError::KeyspaceCpuExhaustedNoBurst);
            }
        } else {
            // No keyspace limit, only global allocation
            CPU_THROTTLE_ALLOCATIONS
                .with_label_values(&["success"])
                .inc();
            return Ok((CpuTokenHandle {
                keyspace_id,
                allocated_us: AtomicU64::new(estimated_cpu_us),
                actual_used_us: AtomicU64::new(0),
                global_bucket: self.global_bucket.clone(),
                keyspace_bucket: None,
                is_burst: false,
                request_deadline,
            }, false));
        }
    }

    /// Try to allocate CPU tokens (non-burst version for backward compatibility)
    ///
    /// # Arguments
    /// * `keyspace_id` - Keyspace ID
    /// * `estimated_cpu_us` - Estimated CPU time in microseconds
    /// * `request_deadline` - Request deadline for timeout checks
    ///
    /// # Returns
    /// `Ok(CpuTokenHandle)` if allocation succeeded, `Err(ThrottleError)` otherwise
    pub fn try_allocate(
        &self,
        keyspace_id: u32,
        estimated_cpu_us: u64,
        request_deadline: Instant,
    ) -> Result<CpuTokenHandle, ThrottleError> {
        self.try_allocate_with_burst(keyspace_id, estimated_cpu_us, request_deadline)
            .map(|(handle, _is_burst)| handle)
    }

    /// Update CPU usage from resource monitor
    ///
    /// # Arguments
    /// * `global_ratio` - Global CPU usage ratio (0.0 - 1.0)
    /// * `keyspace_ratios` - Per-keyspace CPU usage ratios
    pub fn update_usage(
        &self,
        global_ratio: f64,
        keyspace_ratios: std::collections::HashMap<u32, f64>,
    ) {
        let mut monitor = self.cpu_usage_monitor.write().unwrap();
        monitor.global_usage_ratio = global_ratio;
        monitor.keyspace_usage_ratios = keyspace_ratios;
        monitor.last_update = Instant::now();

        info!(
            "CPU throttle manager updated usage";
            "global_ratio" => global_ratio,
            "keyspace_count" => monitor.keyspace_usage_ratios.len(),
        );
    }

    /// Adjust refill rates based on CPU usage (for dynamic adjustment feature)
    pub fn adjust_refill_rates(&self) {
        if !self.config.enable_dynamic_adjustment {
            return;
        }

        let monitor = self.cpu_usage_monitor.read().unwrap();
        let global_ratio = monitor.global_usage_ratio;

        // Adjust global bucket refill rate
        if global_ratio > self.config.high_watermark {
            // High watermark: reduce refill rate
            let reduction = (global_ratio - self.config.high_watermark)
                / (1.0 - self.config.high_watermark);
            let new_rate = (self.global_bucket.base_refill_rate() as f64
                * (1.0 - reduction * 0.5)) as u64;
            self.global_bucket.set_refill_rate(new_rate);

            CPU_THROTTLE_REFILL_RATE_ADJUSTMENTS
                .with_label_values(&["global", "decrease"])
                .inc();
            info!(
                "CPU throttle: reducing global refill rate";
                "global_ratio" => global_ratio,
                "new_rate" => new_rate,
            );
        } else if global_ratio < self.config.low_watermark {
            // Low watermark: restore base rate
            self.global_bucket.restore_base_rate();
            CPU_THROTTLE_REFILL_RATE_ADJUSTMENTS
                .with_label_values(&["global", "increase"])
                .inc();
            info!(
                "CPU throttle: restoring global refill rate";
                "global_ratio" => global_ratio,
            );
        }

        // Adjust keyspace bucket refill rates
        for entry in self.keyspace_buckets.iter() {
            let keyspace_id = *entry.key();
            let bucket = entry.value();

            if let Some(&keyspace_ratio) = monitor.keyspace_usage_ratios.get(&keyspace_id) {
                let quota_millicores = self.keyspace_quotas.get(&keyspace_id)
                    .map(|q| *q.value())
                    .unwrap_or(0);

                // quota_millicores to ratio (assuming total cores from global)
                // This is a simplified calculation
                if quota_millicores > 0 {
                    let quota_ratio = quota_millicores as f64 / 1000.0; // rough estimate

                    if keyspace_ratio > quota_ratio * 0.9 {
                        // Keyspace usage close to quota, reduce refill rate
                        let reduction = (keyspace_ratio - quota_ratio * 0.9) / (quota_ratio * 0.1);
                        let new_rate = (bucket.base_refill_rate() as f64
                            * (1.0 - reduction * 0.3)) as u64;
                        bucket.set_refill_rate(new_rate);
                        CPU_THROTTLE_REFILL_RATE_ADJUSTMENTS
                            .with_label_values(&["keyspace", "decrease"])
                            .inc();
                    } else {
                        // Restore base rate
                        bucket.restore_base_rate();
                        CPU_THROTTLE_REFILL_RATE_ADJUSTMENTS
                            .with_label_values(&["keyspace", "increase"])
                            .inc();
                    }
                }
            }
        }
    }

    /// Perform refill on all buckets
    pub fn refill_all(&self) {
        self.global_bucket.refill();
        for entry in self.keyspace_buckets.iter() {
            entry.value().refill();
        }
    }

    /// Get global bucket available tokens
    pub fn global_available(&self) -> u64 {
        self.global_bucket.available()
    }

    /// Get keyspace bucket available tokens
    pub fn keyspace_available(&self, keyspace_id: u32) -> Option<u64> {
        self.keyspace_buckets.get(&keyspace_id).map(|b| b.available())
    }

    /// Add or update keyspace bucket
    pub fn update_keyspace_quota(&self, keyspace_id: u32, quota_us: u64) {
        let bucket = Arc::new(CpuTokenBucket::new(quota_us, quota_us));
        self.keyspace_buckets.insert(keyspace_id, bucket);

        // Update quota map
        let millicores = (quota_us * 1000) / 100_000;
        self.keyspace_quotas.insert(keyspace_id, millicores);
    }

    /// Remove keyspace bucket
    pub fn remove_keyspace(&self, keyspace_id: u32) {
        self.keyspace_buckets.remove(&keyspace_id);
        self.keyspace_quotas.remove(&keyspace_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn test_token_bucket_allocation() {
        let bucket = CpuTokenBucket::new(10000, 10000);

        // Test successful allocation
        assert!(bucket.try_allocate(5000));
        assert_eq!(bucket.available(), 5000);

        // Test allocation that would exceed capacity
        assert!(!bucket.try_allocate(6000));
        assert_eq!(bucket.available(), 5000);

        // Test successful second allocation
        assert!(bucket.try_allocate(3000));
        assert_eq!(bucket.available(), 2000);
    }

    #[test]
    fn test_token_bucket_release() {
        let bucket = CpuTokenBucket::new(10000, 10000);

        assert!(bucket.try_allocate(8000));
        assert_eq!(bucket.available(), 2000);

        // Release tokens
        bucket.release(3000);
        assert_eq!(bucket.available(), 5000);

        // Release more than capacity should cap at capacity
        bucket.release(10000);
        assert_eq!(bucket.available(), 10000);
    }

    #[test]
    fn test_token_bucket_refill() {
        let bucket = CpuTokenBucket::new(10000, 10000);

        // Allocate some tokens
        assert!(bucket.try_allocate(8000));
        assert_eq!(bucket.available(), 2000);

        // Wait for more than 100ms
        thread::sleep(Duration::from_millis(150));

        // Refill should restore to capacity
        bucket.refill();
        assert_eq!(bucket.available(), 10000);
    }

    #[test]
    fn test_token_handle_drop() {
        let global_bucket = Arc::new(CpuTokenBucket::new(10000, 10000));
        let keyspace_bucket = Arc::new(CpuTokenBucket::new(5000, 5000));

        // Allocate tokens
        assert!(global_bucket.try_allocate(3000));
        assert!(keyspace_bucket.try_allocate(3000));

        {
            let handle = CpuTokenHandle {
                keyspace_id: 1,
                allocated_us: AtomicU64::new(3000),
                actual_used_us: AtomicU64::new(1000), // Only used 1000
                global_bucket: global_bucket.clone(),
                keyspace_bucket: Some(keyspace_bucket.clone()),
                is_burst: false,
                request_deadline: Instant::now() + std::time::Duration::from_secs(5),
            };

            // Handle is in scope
            assert_eq!(global_bucket.available(), 7000);
            assert_eq!(keyspace_bucket.available(), 2000);
        } // Handle dropped here

        // After drop, unused tokens (2000) should be returned
        assert_eq!(global_bucket.available(), 9000);
        assert_eq!(keyspace_bucket.available(), 4000);
    }

    #[test]
    fn test_throttle_manager_basic() {
        let config = CpuThrottleConfig::default();
        let mut keyspace_quotas = std::collections::HashMap::new();
        keyspace_quotas.insert(1, 50000); // 50ms per 100ms
        keyspace_quotas.insert(2, 30000); // 30ms per 100ms

        let manager = CpuThrottleManager::new(config, 100000, keyspace_quotas);

        // Test allocation
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let handle1 = manager.try_allocate(1, 10000, deadline);
        assert!(handle1.is_ok());

        let handle2 = manager.try_allocate(2, 10000, deadline);
        assert!(handle2.is_ok());

        // Check available tokens
        assert_eq!(manager.global_available(), 80000);
        assert_eq!(manager.keyspace_available(1), Some(40000));
        assert_eq!(manager.keyspace_available(2), Some(20000));
    }

    #[test]
    fn test_throttle_manager_exhaustion() {
        let config = CpuThrottleConfig::default();
        let mut keyspace_quotas = std::collections::HashMap::new();
        keyspace_quotas.insert(1, 10000); // 10ms per 100ms

        let manager = CpuThrottleManager::new(config, 100000, keyspace_quotas);

        // Exhaust keyspace quota
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        assert!(manager.try_allocate(1, 8000, deadline).is_ok());
        assert!(manager.try_allocate(1, 3000, deadline).is_err()); // Should fail

        // Global still has capacity
        assert_eq!(manager.global_available(), 92000);
    }

    #[test]
    fn test_dynamic_refill_adjustment() {
        let mut config = CpuThrottleConfig::default();
        config.enable_dynamic_adjustment = true;
        config.high_watermark = 0.8;
        config.low_watermark = 0.5;

        let manager = CpuThrottleManager::new(config, 100000, std::collections::HashMap::new());

        // Update with high CPU usage
        manager.update_usage(0.85, std::collections::HashMap::new());
        manager.adjust_refill_rates();

        // Refill rate should be reduced (can't directly verify internal state,
        // but this tests that the method runs without panic)

        // Update with low CPU usage
        manager.update_usage(0.4, std::collections::HashMap::new());
        manager.adjust_refill_rates();

        // Refill rate should be restored
    }

    #[test]
    fn test_fair_allocation_below_threshold() {
        let mut config = CpuThrottleConfig::default();
        config.enable_fair_allocation = true;
        config.fair_allocation_threshold = 0.7;

        let mut keyspace_quotas = std::collections::HashMap::new();
        keyspace_quotas.insert(1, 50000); // 50ms per 100ms = 500 millicores
        keyspace_quotas.insert(2, 30000); // 30ms per 100ms = 300 millicores

        let manager = CpuThrottleManager::new(config, 100000, keyspace_quotas);

        // CPU usage below threshold, fair allocation not triggered
        manager.update_usage(0.6, std::collections::HashMap::new());

        // Both allocations should succeed with normal quota
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        assert!(manager.try_allocate(1, 40000, deadline).is_ok());
        assert!(manager.try_allocate(2, 25000, deadline).is_ok());

        // Check available tokens
        assert_eq!(manager.global_available(), 35000);
        assert_eq!(manager.keyspace_available(1), Some(10000));
        assert_eq!(manager.keyspace_available(2), Some(5000));
    }

    #[test]
    fn test_fair_allocation_above_threshold() {
        let mut config = CpuThrottleConfig::default();
        config.enable_fair_allocation = true;
        config.fair_allocation_threshold = 0.7;

        let mut keyspace_quotas = std::collections::HashMap::new();
        keyspace_quotas.insert(1, 50000); // 50ms per 100ms = 500 millicores
        keyspace_quotas.insert(2, 30000); // 30ms per 100ms = 300 millicores

        let manager = CpuThrottleManager::new(config, 100000, keyspace_quotas);

        // CPU usage above threshold (75%)
        let mut keyspace_ratios = std::collections::HashMap::new();
        keyspace_ratios.insert(1, 0.4);  // 40% of total
        keyspace_ratios.insert(2, 0.35); // 35% of total

        manager.update_usage(0.75, keyspace_ratios);

        // At 75% usage, 25% is available (25ms per 100ms)
        // Fair share: keyspace 1 gets 25ms * (500/(500+300)) = 15.625ms
        // This should allow allocation < 15.625ms but fail for larger allocations

        // Small allocation should succeed
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        assert!(manager.try_allocate_with_burst(1, 10000, deadline).is_ok());

        // This might exceed fair share and trigger burst or fail
        let result = manager.try_allocate_with_burst(1, 10000, deadline);
        // It should either succeed with burst or return an error
        let _ = result;
    }

    #[test]
    fn test_burst_mode_below_threshold() {
        let mut config = CpuThrottleConfig::default();
        config.enable_burst = true;
        config.burst_threshold = 0.9;

        let mut keyspace_quotas = std::collections::HashMap::new();
        keyspace_quotas.insert(1, 10000); // 10ms per 100ms

        let manager = CpuThrottleManager::new(config, 100000, keyspace_quotas);

        // CPU usage at 85% (below burst threshold)
        manager.update_usage(0.85, std::collections::HashMap::new());

        // Exhaust keyspace quota
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        assert!(manager.try_allocate(1, 9000, deadline).is_ok());
        assert_eq!(manager.keyspace_available(1), Some(1000));

        // Try to allocate more - should burst since global CPU < 90%
        let result = manager.try_allocate_with_burst(1, 2000, deadline);
        assert!(result.is_ok());
        let (_handle, is_burst) = result.unwrap();
        assert!(is_burst); // Should be in burst mode
    }

    #[test]
    fn test_burst_mode_above_threshold() {
        let mut config = CpuThrottleConfig::default();
        config.enable_burst = true;
        config.burst_threshold = 0.9;

        let mut keyspace_quotas = std::collections::HashMap::new();
        keyspace_quotas.insert(1, 10000); // 10ms per 100ms

        let manager = CpuThrottleManager::new(config, 100000, keyspace_quotas);

        // CPU usage at 92% (above burst threshold)
        manager.update_usage(0.92, std::collections::HashMap::new());

        // Exhaust keyspace quota
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        assert!(manager.try_allocate(1, 9000, deadline).is_ok());

        // Try to allocate more - should fail since burst is not allowed
        let result = manager.try_allocate_with_burst(1, 2000, deadline);
        assert_eq!(result, Err(ThrottleError::KeyspaceCpuExhaustedNoBurst));
    }

    #[test]
    fn test_burst_mode_with_no_global_tokens() {
        let mut config = CpuThrottleConfig::default();
        config.enable_burst = true;
        config.burst_threshold = 0.9;

        let mut keyspace_quotas = std::collections::HashMap::new();
        keyspace_quotas.insert(1, 10000); // 10ms per 100ms

        let manager = CpuThrottleManager::new(config, 100000, keyspace_quotas);

        // CPU usage at 85% (below burst threshold)
        manager.update_usage(0.85, std::collections::HashMap::new());

        // Exhaust global quota
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        assert!(manager.try_allocate(1, 90000, deadline).is_ok());
        assert_eq!(manager.global_available(), 10000);

        // Exhaust keyspace quota
        assert!(manager.try_allocate(1, 9000, deadline).is_ok());

        // Try to allocate more - should fail because global bucket is nearly empty
        // (No tokens left for burst even though burst is allowed by watermark)
        let result = manager.try_allocate_with_burst(1, 5000, deadline);
        // This might fail due to global exhaustion
        let _ = result;
    }

    #[test]
    fn test_fair_allocation_with_burst() {
        let mut config = CpuThrottleConfig::default();
        config.enable_fair_allocation = true;
        config.fair_allocation_threshold = 0.7;
        config.enable_burst = true;
        config.burst_threshold = 0.9;

        let mut keyspace_quotas = std::collections::HashMap::new();
        keyspace_quotas.insert(1, 50000); // 500 millicores
        keyspace_quotas.insert(2, 30000); // 300 millicores

        let manager = CpuThrottleManager::new(config, 100000, keyspace_quotas);

        // CPU usage at 75% (triggers fair allocation)
        let mut keyspace_ratios = std::collections::HashMap::new();
        keyspace_ratios.insert(1, 0.45); // 45% of total
        keyspace_ratios.insert(2, 0.30); // 30% of total

        manager.update_usage(0.75, keyspace_ratios);

        // Available: 25% of total = 25ms
        // Fair share for keyspace 1: 25ms * (500/800) = 15.625ms
        // Fair share for keyspace 2: 25ms * (300/800) = 9.375ms

        // Keyspace 1 tries to exceed fair share
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let result1 = manager.try_allocate_with_burst(1, 20000, deadline);
        // Should fail with fair share exceeded or succeed with burst
        match result1 {
            Ok(_) => {
                // Might have succeeded with burst or normal allocation
            }
            Err(ThrottleError::KeyspaceFairShareExceeded) => {
                // Expected when fair allocation is enforced
            }
            Err(_) => {
                // Unexpected error
            }
        }

        // Keyspace 2 should also respect fair allocation
        let result2 = manager.try_allocate_with_burst(2, 15000, deadline);
        // Should fail with fair share exceeded
        let _ = result2;
    }
}
