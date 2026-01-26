// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cell::RefCell,
    future::Future,
    sync::Arc,
    thread::ThreadId,
    time::{Duration, Instant},
};

use cpu_time::ThreadTime;
use futures_util::pin_mut;
use tikv_util::warn;
use tokio::task_local;

use crate::{CpuTokenHandle, ThrottleError};

/// CPU time tracker for async tasks
/// Tracks CPU consumption across thread migrations
pub struct CpuTimeTracker {
    /// Task start wall-clock time (for timeout checks)
    start_wall_time: Instant,

    /// Last CPU check time
    last_cpu_check: ThreadTime,

    /// Accumulated CPU time across thread migrations (in microseconds)
    accumulated_cpu_us: u64,

    /// Last thread ID where this task ran
    last_thread_id: ThreadId,
}

impl CpuTimeTracker {
    /// Create a new CPU time tracker
    pub fn new() -> Self {
        Self {
            start_wall_time: Instant::now(),
            last_cpu_check: ThreadTime::now(),
            accumulated_cpu_us: 0,
            last_thread_id: std::thread::current().id(),
        }
    }

    /// Get current task's accumulated CPU usage in microseconds
    /// Automatically handles thread migrations
    pub fn get_cpu_usage_us(&mut self) -> u64 {
        let now_thread_id = std::thread::current().id();
        let now_cpu_time = ThreadTime::now();

        if now_thread_id != self.last_thread_id {
            // Thread migration detected
            // Don't accumulate delta (time base changed)
            // Just update baseline
            self.last_thread_id = now_thread_id;
            self.last_cpu_check = now_cpu_time;
            return self.accumulated_cpu_us;
        }

        // Same thread: calculate delta and accumulate
        let delta_us = self.last_cpu_check.try_elapsed()
            .map(|d| d.as_micros() as u64)
            .unwrap_or(0);
        self.accumulated_cpu_us += delta_us;
        self.last_cpu_check = now_cpu_time;

        self.accumulated_cpu_us
    }

    /// Get wall-clock time elapsed since task start
    pub fn wall_time_elapsed(&self) -> Duration {
        self.start_wall_time.elapsed()
    }
}

impl Default for CpuTimeTracker {
    fn default() -> Self {
        Self::new()
    }
}

// Task-local storage for CPU tracker
task_local! {
    pub static CPU_TRACKER: RefCell<CpuTimeTracker>;
}

/// Result type for CPU token management
pub enum CpuTokenResult<O> {
    /// Request completed successfully
    Completed(O),
    /// Request timed out waiting for CPU tokens
    TokenTimeout,
}

/// Wrapper that manages CPU token allocation during request execution
///
/// This function:
/// 1. Periodically checks CPU consumption
/// 2. Allocates additional tokens when threshold is reached
/// 3. Waits for refill if tokens are exhausted
/// 4. Returns TokenTimeout on timeout
///
/// # Returns
/// - `CpuTokenResult::Completed(result)` - The future completed with the given result
/// - `CpuTokenResult::TokenTimeout` - Request timed out waiting for CPU tokens
pub async fn with_cpu_token_management<F, O>(
    handle: Arc<CpuTokenHandle>,
    future: F,
    check_interval: Duration,
    additional_allocation_threshold: f64,
    per_allocation_us: u64,
) -> CpuTokenResult<O>
where
    F: Future<Output = O>,
{
    pin_mut!(future);

    loop {
        tokio::select! {
            result = &mut future => {
                // Request completed, record actual CPU usage
                let actual_cpu_us = CPU_TRACKER.try_with(|tracker| {
                    tracker.borrow_mut().get_cpu_usage_us()
                }).unwrap_or(0);

                handle.record_actual_usage(actual_cpu_us);

                // Check if we exceeded allocated tokens
                let allocated = handle.allocated();
                if actual_cpu_us > allocated {
                    warn!(
                        "Request CPU usage exceeded allocation";
                        "allocated_us" => allocated,
                        "actual_us" => actual_cpu_us,
                        "keyspace_id" => handle.keyspace_id,
                    );
                }

                return CpuTokenResult::Completed(result);
            }
            _ = tokio::time::sleep(check_interval) => {
                // Periodic check: get current CPU usage
                let current_cpu_us = CPU_TRACKER.try_with(|tracker| {
                    tracker.borrow_mut().get_cpu_usage_us()
                }).unwrap_or(0);

                let allocated = handle.allocated();

                // Check if we need to allocate more tokens
                let threshold = (allocated as f64 * additional_allocation_threshold) as u64;
                if current_cpu_us > threshold {
                    // Try to allocate more tokens
                    match handle.allocate_more_with_wait(per_allocation_us).await {
                        Ok(_) => {
                            // Allocation succeeded, continue execution
                            continue;
                        }
                        Err(ThrottleError::RequestTimeout) => {
                            // Timeout waiting for tokens
                            return CpuTokenResult::TokenTimeout;
                        }
                        Err(_) => {
                            // Other errors: log but continue
                            // The request might exceed its token budget but won't be killed
                            // This gives it a chance to complete
                            continue;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use crate::CpuTokenBucket;

    #[test]
    fn test_cpu_tracker_basic() {
        let mut tracker = CpuTimeTracker::new();

        // Do some CPU work
        let mut sum = 0u64;
        for i in 0..1000000 {
            sum += i;
        }

        let cpu_us = tracker.get_cpu_usage_us();

        // Should have measured some CPU time
        assert!(cpu_us > 0, "CPU usage should be greater than 0, got: {}", cpu_us);
        assert!(sum > 0); // Prevent optimization
    }

    #[test]
    fn test_cpu_tracker_accumulation() {
        let mut tracker = CpuTimeTracker::new();

        // First measurement
        for i in 0..500000 {
            let _ = i * 2;
        }
        let cpu_us_1 = tracker.get_cpu_usage_us();

        // Second measurement
        for i in 0..500000 {
            let _ = i * 2;
        }
        let cpu_us_2 = tracker.get_cpu_usage_us();

        // Second measurement should be larger
        assert!(cpu_us_2 > cpu_us_1, "CPU usage should accumulate");
    }

    #[tokio::test]
    async fn test_cpu_tracker_task_local() {
        let tracker = CpuTimeTracker::new();

        CPU_TRACKER.scope(RefCell::new(tracker), async {
            // Do some work
            for i in 0..100000 {
                let _ = i * 2;
            }

            let cpu_us = CPU_TRACKER.with(|t| t.borrow_mut().get_cpu_usage_us());
            assert!(cpu_us > 0, "CPU usage should be tracked in task-local");
        }).await;
    }

    #[tokio::test]
    async fn test_with_cpu_token_management_success() {
        let global_bucket = Arc::new(CpuTokenBucket::new(100000, 100000));
        let keyspace_bucket = Arc::new(CpuTokenBucket::new(50000, 50000));

        // Allocate initial tokens
        assert!(global_bucket.try_allocate(10000));
        assert!(keyspace_bucket.try_allocate(10000));

        let handle = Arc::new(CpuTokenHandle {
            keyspace_id: 1,
            allocated_us: AtomicU64::new(10000),
            actual_used_us: AtomicU64::new(0),
            global_bucket: global_bucket.clone(),
            keyspace_bucket: Some(keyspace_bucket.clone()),
            is_burst: false,
            request_deadline: Instant::now() + Duration::from_secs(5),
        });

        let tracker = CpuTimeTracker::new();

        let result = CPU_TRACKER.scope(RefCell::new(tracker), async {
            with_cpu_token_management(
                handle.clone(),
                async {
                    // Simulate some work
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    42
                },
                Duration::from_millis(10), // check interval
                0.5, // threshold
                4000, // per allocation
            ).await
        }).await;

        match result {
            CpuTokenResult::Completed(value) => {
                assert_eq!(value, 42);
            }
            CpuTokenResult::TokenTimeout => {
                panic!("Should not timeout");
            }
        }
    }
}
