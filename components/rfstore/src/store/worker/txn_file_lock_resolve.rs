// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::Ordering,
    fmt,
    sync::{Arc, Mutex},
};

use dashmap::DashSet;
use kvproto::kvrpcpb;
use tikv_util::worker::{ScheduleError, Scheduler};
use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore, TryAcquireError};

use crate::store::{PeerTag, metrics::TXN_FILE_ACTIVE_RESOLVE_CONCURRENCY_LIMIT};

/// The leader-local split entry point that triggered active txn-file lock
/// resolution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResolveSource {
    AutoSplit,
    HalfSplit,
    ValidateSplit,
}

impl ResolveSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AutoSplit => "auto_split",
            Self::HalfSplit => "half_split",
            Self::ValidateSplit => "validate_split",
        }
    }
}

impl fmt::Display for ResolveSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A best-effort background resolve request for old txn-file locks seen by the
/// split path.
#[derive(Debug)]
pub struct ResolveTxnFileLocksTask {
    pub tag: PeerTag,
    pub region_id: u64,
    pub source: ResolveSource,
    pub locks: Vec<kvrpcpb::LockInfo>,
}

impl fmt::Display for ResolveTxnFileLocksTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "resolve txn file locks [tag={}, region={}, source={}, locks={}]",
            self.tag,
            self.region_id,
            self.source,
            self.locks.len()
        )
    }
}

/// A thin scheduler wrapper that deduplicates active resolve tasks by region.
#[derive(Clone)]
pub struct TxnFileLockResolveScheduler {
    scheduler: Scheduler<ResolveTxnFileLocksTask>,
    inflight_regions: Arc<DashSet<u64>>,
}

#[must_use]
pub struct TxnFileLockResolveGuard {
    scheduler: TxnFileLockResolveScheduler,
    region_id: u64,
}

#[derive(Debug)]
struct LimiterState {
    configured_limit: usize,
    shrink_debt: usize,
}

/// A shared concurrency limiter for active txn-file lock resolve tasks.
#[derive(Clone)]
pub struct TxnFileLockResolveLimiter {
    semaphore: Arc<Semaphore>,
    state: Arc<Mutex<LimiterState>>,
}

/// A permit wrapper that retires permits when a limit decrease is pending.
#[must_use]
pub struct TxnFileLockResolvePermit {
    permit: Option<OwnedSemaphorePermit>,
    limiter: TxnFileLockResolveLimiter,
}

impl Drop for TxnFileLockResolveGuard {
    fn drop(&mut self) {
        self.scheduler.finish(self.region_id);
    }
}

impl Drop for TxnFileLockResolvePermit {
    fn drop(&mut self) {
        let Some(permit) = self.permit.take() else {
            return;
        };

        let mut state = self.limiter.state.lock().unwrap();
        if state.shrink_debt > 0 {
            state.shrink_debt -= 1;
            permit.forget();
            return;
        }
        drop(state);
        drop(permit);
    }
}

impl TxnFileLockResolveScheduler {
    pub fn new(scheduler: Scheduler<ResolveTxnFileLocksTask>) -> Self {
        Self {
            scheduler,
            inflight_regions: Arc::new(DashSet::new()),
        }
    }

    #[allow(dead_code)]
    #[cfg(any(test, feature = "testexport"))]
    pub(crate) fn dummy() -> Self {
        let (scheduler, _receiver) = tikv_util::worker::dummy_scheduler();
        Self::new(scheduler)
    }

    pub fn is_inflight(&self, region_id: u64) -> bool {
        self.inflight_regions.contains(&region_id)
    }

    /// Returns `Ok(true)` if the task was scheduled, `Ok(false)` if the task is
    /// empty or the region already has an in-flight task, and an error when
    /// the worker is full or stopped.
    pub fn schedule(
        &self,
        task: ResolveTxnFileLocksTask,
    ) -> Result<bool, ScheduleError<ResolveTxnFileLocksTask>> {
        if task.locks.is_empty() {
            return Ok(false);
        }
        if !self.inflight_regions.insert(task.region_id) {
            return Ok(false);
        }
        if let Err(err) = self.scheduler.schedule(task) {
            match err {
                ScheduleError::Stopped(task) => {
                    self.inflight_regions.remove(&task.region_id);
                    return Err(ScheduleError::Stopped(task));
                }
                ScheduleError::Full(task) => {
                    self.inflight_regions.remove(&task.region_id);
                    return Err(ScheduleError::Full(task));
                }
            }
        }
        Ok(true)
    }

    pub fn finish(&self, region_id: u64) {
        self.inflight_regions.remove(&region_id);
    }

    pub fn finish_guard(&self, region_id: u64) -> TxnFileLockResolveGuard {
        TxnFileLockResolveGuard {
            scheduler: self.clone(),
            region_id,
        }
    }
}

impl TxnFileLockResolveLimiter {
    pub fn new(limit: usize) -> Self {
        assert!(limit >= 1, "txn file lock resolve concurrency must be >= 1");
        TXN_FILE_ACTIVE_RESOLVE_CONCURRENCY_LIMIT.set(limit as i64);
        Self {
            semaphore: Arc::new(Semaphore::new(limit)),
            state: Arc::new(Mutex::new(LimiterState {
                configured_limit: limit,
                shrink_debt: 0,
            })),
        }
    }

    pub async fn acquire(&self) -> Result<TxnFileLockResolvePermit, AcquireError> {
        let permit = self.semaphore.clone().acquire_owned().await?;
        Ok(TxnFileLockResolvePermit {
            permit: Some(permit),
            limiter: self.clone(),
        })
    }

    pub fn update_limit(&self, new_limit: usize) {
        assert!(
            new_limit >= 1,
            "txn file lock resolve concurrency must be >= 1"
        );

        let mut state = self.state.lock().unwrap();
        let old_limit = state.configured_limit;
        match new_limit.cmp(&old_limit) {
            Ordering::Greater => {
                let mut delta = new_limit - old_limit;
                let canceled_debt = delta.min(state.shrink_debt);
                state.shrink_debt -= canceled_debt;
                delta -= canceled_debt;
                if delta > 0 {
                    self.semaphore.add_permits(delta);
                }
            }
            Ordering::Less => {
                let mut delta = old_limit - new_limit;
                while delta > 0 {
                    match self.semaphore.clone().try_acquire_owned() {
                        Ok(permit) => {
                            permit.forget();
                            delta -= 1;
                        }
                        Err(TryAcquireError::NoPermits) | Err(TryAcquireError::Closed) => break,
                    }
                }
                state.shrink_debt += delta;
            }
            Ordering::Equal => {}
        }

        state.configured_limit = new_limit;
        TXN_FILE_ACTIVE_RESOLVE_CONCURRENCY_LIMIT.set(new_limit as i64);
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn configured_limit(&self) -> usize {
        self.state.lock().unwrap().configured_limit
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
    }
}

#[cfg(test)]
mod tests {
    use tokio::runtime::Builder;

    use super::*;

    fn block_on<F>(future: F) -> F::Output
    where
        F: std::future::Future,
    {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(future)
    }

    fn state_snapshot(limiter: &TxnFileLockResolveLimiter) -> (usize, usize, usize) {
        let state = limiter.state.lock().unwrap();
        (
            state.configured_limit,
            state.shrink_debt,
            limiter.semaphore.available_permits(),
        )
    }

    fn acquire_permit(limiter: &TxnFileLockResolveLimiter) -> TxnFileLockResolvePermit {
        block_on(limiter.acquire()).unwrap()
    }

    #[test]
    fn test_limiter_increase_adds_permits() {
        let limiter = TxnFileLockResolveLimiter::new(1);
        limiter.update_limit(4);
        assert_eq!(state_snapshot(&limiter), (4, 0, 4));
    }

    #[test]
    fn test_limiter_decrease_retires_idle_permits_immediately() {
        let limiter = TxnFileLockResolveLimiter::new(4);
        limiter.update_limit(1);
        assert_eq!(state_snapshot(&limiter), (1, 0, 1));
    }

    #[test]
    fn test_limiter_decrease_under_load_uses_shrink_debt() {
        let limiter = TxnFileLockResolveLimiter::new(4);
        let permit_1 = acquire_permit(&limiter);
        let permit_2 = acquire_permit(&limiter);
        let permit_3 = acquire_permit(&limiter);

        limiter.update_limit(1);
        assert_eq!(state_snapshot(&limiter), (1, 2, 0));

        drop(permit_1);
        assert_eq!(state_snapshot(&limiter), (1, 1, 0));

        drop(permit_2);
        assert_eq!(state_snapshot(&limiter), (1, 0, 0));

        drop(permit_3);
        assert_eq!(state_snapshot(&limiter), (1, 0, 1));
    }

    #[test]
    fn test_limiter_increase_cancels_shrink_debt_before_adding_permits() {
        let limiter = TxnFileLockResolveLimiter::new(4);
        let permit_1 = acquire_permit(&limiter);
        let permit_2 = acquire_permit(&limiter);
        let permit_3 = acquire_permit(&limiter);
        let permit_4 = acquire_permit(&limiter);

        limiter.update_limit(1);
        assert_eq!(state_snapshot(&limiter), (1, 3, 0));

        limiter.update_limit(3);
        assert_eq!(state_snapshot(&limiter), (3, 1, 0));

        drop(permit_1);
        assert_eq!(state_snapshot(&limiter), (3, 0, 0));

        drop(permit_2);
        assert_eq!(state_snapshot(&limiter), (3, 0, 1));

        drop(permit_3);
        assert_eq!(state_snapshot(&limiter), (3, 0, 2));

        drop(permit_4);
        assert_eq!(state_snapshot(&limiter), (3, 0, 3));
    }

    #[test]
    fn test_limiter_repeated_updates_preserve_exact_target() {
        let limiter = TxnFileLockResolveLimiter::new(2);
        let permit = acquire_permit(&limiter);

        limiter.update_limit(5);
        assert_eq!(state_snapshot(&limiter), (5, 0, 4));

        limiter.update_limit(1);
        assert_eq!(state_snapshot(&limiter), (1, 0, 0));

        drop(permit);
        assert_eq!(state_snapshot(&limiter), (1, 0, 1));

        limiter.update_limit(3);
        assert_eq!(state_snapshot(&limiter), (3, 0, 3));
    }
}
