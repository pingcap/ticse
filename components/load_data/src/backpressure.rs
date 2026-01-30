// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Shared backpressure utilities for task-based ingestion APIs.
//!
//! This module provides a simple inflight-bytes limiter that can be used to
//! bound memory usage of queued (and in-flight) request bodies. The limiter is
//! intentionally decoupled from metrics so that each caller can decide how to
//! report (and how to avoid high-cardinality labels).

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

/// Reason why inflight-bytes reservation is rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InflightBytesRejectionReason {
    /// The per-task inflight-bytes limit would be exceeded.
    TaskBytesExceeded,
    /// The global inflight-bytes limit would be exceeded.
    GlobalBytesExceeded,
}

impl InflightBytesRejectionReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            InflightBytesRejectionReason::TaskBytesExceeded => "task_bytes_exceeded",
            InflightBytesRejectionReason::GlobalBytesExceeded => "global_bytes_exceeded",
        }
    }
}

/// A simple inflight-bytes limiter.
///
/// The intended usage is:
/// - Each task owns an `Arc<AtomicU64>` counter (task inflight bytes).
/// - Before enqueueing a request body, call
///   [`InflightBytesLimiter::try_reserve`].
/// - Keep the returned [`InflightBytesGuard`] alive for as long as any `Bytes`
///   referencing the backing allocation may be alive.
///
/// This design keeps the limiter generic: it does not assume a specific queue
/// structure or when "dequeue" happens, only that the caller holds a guard for
/// the lifetime of the memory they want to account.
#[derive(Clone)]
pub struct InflightBytesLimiter {
    global_inflight_bytes: Arc<AtomicU64>,
    global_max_inflight_bytes: u64,
    task_max_inflight_bytes: u64,
}

impl InflightBytesLimiter {
    pub fn new(global_max_inflight_bytes: u64, task_max_inflight_bytes: u64) -> Self {
        Self {
            global_inflight_bytes: Arc::new(AtomicU64::new(0)),
            global_max_inflight_bytes,
            task_max_inflight_bytes,
        }
    }

    pub fn global_inflight_bytes(&self) -> u64 {
        self.global_inflight_bytes.load(Ordering::Acquire)
    }

    pub fn global_max_inflight_bytes(&self) -> u64 {
        self.global_max_inflight_bytes
    }

    pub fn task_max_inflight_bytes(&self) -> u64 {
        self.task_max_inflight_bytes
    }

    pub fn try_reserve(
        &self,
        task_inflight_bytes: Arc<AtomicU64>,
        bytes: u64,
    ) -> Result<InflightBytesGuard, InflightBytesRejectionReason> {
        if bytes == 0 {
            // Keep behavior explicit even if the caller passes an empty body.
            return Ok(InflightBytesGuard {
                global_inflight_bytes: self.global_inflight_bytes.clone(),
                task_inflight_bytes,
                bytes: 0,
                released: true,
            });
        }

        try_reserve_inflight_bytes(&task_inflight_bytes, self.task_max_inflight_bytes, bytes)
            .map_err(|()| InflightBytesRejectionReason::TaskBytesExceeded)?;

        match try_reserve_inflight_bytes(
            &self.global_inflight_bytes,
            self.global_max_inflight_bytes,
            bytes,
        ) {
            Ok(()) => Ok(InflightBytesGuard {
                global_inflight_bytes: self.global_inflight_bytes.clone(),
                task_inflight_bytes,
                bytes,
                released: false,
            }),
            Err(()) => {
                // Roll back task reservation.
                task_inflight_bytes.fetch_sub(bytes, Ordering::AcqRel);
                Err(InflightBytesRejectionReason::GlobalBytesExceeded)
            }
        }
    }
}

/// A reservation of inflight bytes, released automatically on drop.
///
/// NOTE: This guard is intentionally `Send` so it can be carried across
/// threads.
#[derive(Debug)]
pub struct InflightBytesGuard {
    global_inflight_bytes: Arc<AtomicU64>,
    task_inflight_bytes: Arc<AtomicU64>,
    bytes: u64,
    released: bool,
}

impl InflightBytesGuard {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Returns the current global inflight-bytes counter.
    pub fn current_global_inflight_bytes(&self) -> u64 {
        self.global_inflight_bytes.load(Ordering::Acquire)
    }

    /// Releases the reservation early.
    ///
    /// This method is idempotent. It is primarily useful when the caller wants
    /// to run additional logic (e.g. update metrics) *after* the counters are
    /// decremented, while still keeping a drop-based safety net.
    pub fn release(&mut self) {
        if self.released || self.bytes == 0 {
            self.released = true;
            return;
        }
        self.released = true;

        // Underflow indicates a programming bug (double release or mismatched
        // accounting).
        let prev = self
            .global_inflight_bytes
            .fetch_sub(self.bytes, Ordering::AcqRel);
        debug_assert!(prev >= self.bytes, "global inflight bytes underflow");

        let prev_task = self
            .task_inflight_bytes
            .fetch_sub(self.bytes, Ordering::AcqRel);
        debug_assert!(prev_task >= self.bytes, "task inflight bytes underflow");
    }
}

impl Drop for InflightBytesGuard {
    fn drop(&mut self) {
        self.release();
    }
}

fn try_reserve_inflight_bytes(counter: &AtomicU64, max: u64, bytes: u64) -> Result<(), ()> {
    let mut cur = counter.load(Ordering::Acquire);
    loop {
        let new = cur.checked_add(bytes).ok_or(())?;
        if new > max {
            return Err(());
        }
        match counter.compare_exchange(cur, new, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Ok(()),
            Err(actual) => cur = actual,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    use crate::backpressure::{InflightBytesLimiter, InflightBytesRejectionReason};

    #[test]
    fn test_inflight_bytes_limiter_enforces_limits_and_releases() {
        let limiter = InflightBytesLimiter::new(10, 6);
        let task = Arc::new(AtomicU64::new(0));
        let task2 = Arc::new(AtomicU64::new(0));

        // Task limit exceeded.
        assert_eq!(
            limiter.try_reserve(task.clone(), 7).unwrap_err(),
            InflightBytesRejectionReason::TaskBytesExceeded
        );
        assert_eq!(task.load(Ordering::Acquire), 0);
        assert_eq!(limiter.global_inflight_bytes(), 0);

        // Global limit exceeded (after per-task reservation).
        let _g1 = limiter.try_reserve(task.clone(), 6).unwrap();
        assert_eq!(
            limiter.try_reserve(task2.clone(), 5).unwrap_err(),
            InflightBytesRejectionReason::GlobalBytesExceeded
        );
        assert_eq!(task.load(Ordering::Acquire), 6);
        assert_eq!(task2.load(Ordering::Acquire), 0);
        assert_eq!(limiter.global_inflight_bytes(), 6);

        // Dropping the guard releases counters.
        drop(_g1);
        assert_eq!(task.load(Ordering::Acquire), 0);
        assert_eq!(limiter.global_inflight_bytes(), 0);
    }
}
