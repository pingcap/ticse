// Copyright 2026 PingCAP, Inc.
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
    cmp::Ordering,
    fmt,
    sync::{Arc, Mutex},
};

use collections::HashSet;
use kvproto::kvrpcpb;
use tikv_util::worker::{ScheduleError, Scheduler};
use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore, TryAcquireError};

use crate::store::{PeerTag, metrics::TXN_FILE_ACTIVE_RESOLVE_CONCURRENCY_LIMIT};

/// A best-effort background resolve request for old txn-file locks scheduled by
/// the maintenance tick.
#[derive(Debug)]
pub struct ResolveTxnFileLocksTask {
    pub tag: PeerTag,
    pub region_id: u64,
    pub locks: Vec<kvrpcpb::LockInfo>,
}

impl fmt::Display for ResolveTxnFileLocksTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "resolve txn file locks [tag={}, region={}, locks={}]",
            self.tag,
            self.region_id,
            self.locks.len()
        )
    }
}

/// A thin scheduler wrapper that deduplicates active resolve tasks by region.
#[derive(Clone)]
pub struct TxnFileLockResolveScheduler {
    scheduler: Scheduler<ResolveTxnFileLocksTask>,
    state: Arc<Mutex<SchedulerState>>,
}

#[must_use]
pub struct TxnFileLockResolveGuard {
    scheduler: TxnFileLockResolveScheduler,
    region_id: u64,
}

/// Advisory schedule state for one region.
#[derive(Debug, Eq, PartialEq)]
pub enum ResolveScheduleCheck {
    Ready,
    Inflight,
}

/// Authoritative scheduling outcome for one region.
#[derive(Debug, Eq, PartialEq)]
pub enum ResolveScheduleOutcome {
    Scheduled,
    Empty,
    Deduped,
}

#[derive(Debug)]
struct SchedulerState {
    regions: HashSet<u64>,
}

#[derive(Debug)]
struct LimiterState {
    configured_concurrency: usize,
    shrink_debt: usize,
}

/// A shared concurrency limiter for active txn-file lock resolve tasks.
#[derive(Clone)]
pub struct TxnFileLockResolveLimiter {
    semaphore: Arc<Semaphore>,
    state: Arc<Mutex<LimiterState>>,
}

/// A permit wrapper that retires permits when a concurrency decrease is
/// pending.
#[must_use]
pub struct TxnFileLockResolvePermit {
    permit: Option<OwnedSemaphorePermit>,
    limiter: TxnFileLockResolveLimiter,
}

impl Drop for TxnFileLockResolveGuard {
    fn drop(&mut self) {
        self.scheduler.clear(self.region_id);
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
            state: Arc::new(Mutex::new(SchedulerState::new())),
        }
    }

    #[allow(dead_code)]
    #[cfg(any(test, feature = "testexport"))]
    pub(crate) fn dummy() -> Self {
        let (scheduler, _receiver) = tikv_util::worker::dummy_scheduler();
        Self::new(scheduler)
    }

    pub fn check(&self, region_id: u64) -> ResolveScheduleCheck {
        self.state.lock().unwrap().check(region_id)
    }

    /// Schedules a best-effort resolve attempt if the region is ready.
    pub fn schedule(
        &self,
        task: ResolveTxnFileLocksTask,
    ) -> Result<ResolveScheduleOutcome, ScheduleError<ResolveTxnFileLocksTask>> {
        if task.locks.is_empty() {
            return Ok(ResolveScheduleOutcome::Empty);
        }

        {
            let mut state = self.state.lock().unwrap();
            match state.try_schedule(task.region_id) {
                ResolveScheduleOutcome::Scheduled => {}
                outcome => return Ok(outcome),
            }
        }

        if let Err(err) = self.scheduler.schedule(task) {
            match err {
                ScheduleError::Stopped(task) => {
                    self.clear(task.region_id);
                    return Err(ScheduleError::Stopped(task));
                }
                ScheduleError::Full(task) => {
                    self.clear(task.region_id);
                    return Err(ScheduleError::Full(task));
                }
            }
        }
        Ok(ResolveScheduleOutcome::Scheduled)
    }

    pub fn clear(&self, region_id: u64) {
        self.state.lock().unwrap().clear(region_id);
    }

    pub fn attempt_guard(&self, region_id: u64) -> TxnFileLockResolveGuard {
        TxnFileLockResolveGuard {
            scheduler: self.clone(),
            region_id,
        }
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn is_inflight(&self, region_id: u64) -> bool {
        matches!(self.check(region_id), ResolveScheduleCheck::Inflight)
    }
}

impl SchedulerState {
    fn new() -> Self {
        Self {
            regions: HashSet::default(),
        }
    }

    fn check(&self, region_id: u64) -> ResolveScheduleCheck {
        if self.regions.contains(&region_id) {
            ResolveScheduleCheck::Inflight
        } else {
            ResolveScheduleCheck::Ready
        }
    }

    fn try_schedule(&mut self, region_id: u64) -> ResolveScheduleOutcome {
        if self.regions.insert(region_id) {
            ResolveScheduleOutcome::Scheduled
        } else {
            ResolveScheduleOutcome::Deduped
        }
    }

    fn clear(&mut self, region_id: u64) {
        self.regions.remove(&region_id);
    }
}

impl TxnFileLockResolveLimiter {
    pub fn new(concurrency: usize) -> Self {
        assert!(
            concurrency >= 1,
            "txn file lock resolve concurrency must be >= 1"
        );
        TXN_FILE_ACTIVE_RESOLVE_CONCURRENCY_LIMIT.set(concurrency as i64);
        Self {
            semaphore: Arc::new(Semaphore::new(concurrency)),
            state: Arc::new(Mutex::new(LimiterState {
                configured_concurrency: concurrency,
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

    pub fn update_concurrency(&self, new_concurrency: usize) {
        assert!(
            new_concurrency >= 1,
            "txn file lock resolve concurrency must be >= 1"
        );

        let mut state = self.state.lock().unwrap();
        let old_concurrency = state.configured_concurrency;
        match new_concurrency.cmp(&old_concurrency) {
            Ordering::Greater => {
                let mut delta = new_concurrency - old_concurrency;
                let canceled_debt = delta.min(state.shrink_debt);
                state.shrink_debt -= canceled_debt;
                delta -= canceled_debt;
                if delta > 0 {
                    self.semaphore.add_permits(delta);
                }
            }
            Ordering::Less => {
                let mut delta = old_concurrency - new_concurrency;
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

        state.configured_concurrency = new_concurrency;
        TXN_FILE_ACTIVE_RESOLVE_CONCURRENCY_LIMIT.set(new_concurrency as i64);
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn configured_concurrency(&self) -> usize {
        self.state.lock().unwrap().configured_concurrency
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::mpsc::RecvTimeoutError, time::Duration};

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
            state.configured_concurrency,
            state.shrink_debt,
            limiter.semaphore.available_permits(),
        )
    }

    fn acquire_permit(limiter: &TxnFileLockResolveLimiter) -> TxnFileLockResolvePermit {
        block_on(limiter.acquire()).unwrap()
    }

    fn build_task(region_id: u64) -> ResolveTxnFileLocksTask {
        let mut lock = kvrpcpb::LockInfo::default();
        lock.set_key(b"key".to_vec());
        lock.set_lock_version(1);
        ResolveTxnFileLocksTask {
            tag: PeerTag::default(),
            region_id,
            locks: vec![lock],
        }
    }

    #[test]
    fn test_scheduler_inflight_deduplicates_regions() {
        let (scheduler, mut receiver) = tikv_util::worker::dummy_scheduler();
        let resolve_scheduler = TxnFileLockResolveScheduler::new(scheduler);
        let region_id = 42;

        assert_eq!(
            resolve_scheduler.check(region_id),
            ResolveScheduleCheck::Ready
        );
        assert_eq!(
            resolve_scheduler.schedule(build_task(region_id)).unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        assert_eq!(
            resolve_scheduler.check(region_id),
            ResolveScheduleCheck::Inflight
        );
        assert_eq!(
            resolve_scheduler.schedule(build_task(region_id)).unwrap(),
            ResolveScheduleOutcome::Deduped
        );

        let task = receiver
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap();
        assert_eq!(task.region_id, region_id);
        assert!(matches!(
            receiver.recv_timeout(Duration::from_millis(50)),
            Err(RecvTimeoutError::Timeout)
        ));

        resolve_scheduler.clear(region_id);
    }

    #[test]
    fn test_scheduler_drop_guard_returns_region_to_ready() {
        let (scheduler, _receiver) = tikv_util::worker::dummy_scheduler();
        let resolve_scheduler = TxnFileLockResolveScheduler::new(scheduler);
        let region_id = 7;

        assert_eq!(
            resolve_scheduler.schedule(build_task(region_id)).unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        let guard = resolve_scheduler.attempt_guard(region_id);
        drop(guard);

        assert_eq!(
            resolve_scheduler.check(region_id),
            ResolveScheduleCheck::Ready
        );
        assert_eq!(
            resolve_scheduler.schedule(build_task(region_id)).unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        resolve_scheduler.clear(region_id);
    }

    #[test]
    fn test_scheduler_clear_returns_region_to_ready() {
        let (scheduler, _receiver) = tikv_util::worker::dummy_scheduler();
        let resolve_scheduler = TxnFileLockResolveScheduler::new(scheduler);
        let region_id = 8;

        assert_eq!(
            resolve_scheduler.schedule(build_task(region_id)).unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        resolve_scheduler.clear(region_id);

        assert_eq!(
            resolve_scheduler.check(region_id),
            ResolveScheduleCheck::Ready
        );
        assert_eq!(
            resolve_scheduler.schedule(build_task(region_id)).unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        resolve_scheduler.clear(region_id);
    }

    #[test]
    fn test_scheduler_full_error_rolls_region_back_to_ready() {
        let worker =
            tikv_util::worker::LazyWorker::<ResolveTxnFileLocksTask>::new_with_pending_capacity(
                "txn-file-lock-resolve-full-test",
                1,
            );
        let resolve_scheduler = TxnFileLockResolveScheduler::new(worker.scheduler());
        let region_id = 9;

        assert_eq!(
            resolve_scheduler.schedule(build_task(region_id)).unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        match resolve_scheduler.schedule(build_task(region_id + 1)) {
            Err(ScheduleError::Full(task)) => assert_eq!(task.region_id, region_id + 1),
            other => panic!("unexpected schedule result: {:?}", other),
        }
        assert_eq!(
            resolve_scheduler.check(region_id + 1),
            ResolveScheduleCheck::Ready
        );
        resolve_scheduler.clear(region_id);
    }

    #[test]
    fn test_scheduler_stopped_error_rolls_region_back_to_ready() {
        let (scheduler, receiver) = tikv_util::worker::dummy_scheduler();
        let resolve_scheduler = TxnFileLockResolveScheduler::new(scheduler);
        let region_id = 10;

        drop(receiver);
        match resolve_scheduler.schedule(build_task(region_id)) {
            Err(ScheduleError::Stopped(task)) => assert_eq!(task.region_id, region_id),
            other => panic!("unexpected schedule result: {:?}", other),
        }
        assert_eq!(
            resolve_scheduler.check(region_id),
            ResolveScheduleCheck::Ready
        );
    }

    #[test]
    fn test_scheduler_empty_task_is_rejected() {
        let (scheduler, mut receiver) = tikv_util::worker::dummy_scheduler();
        let resolve_scheduler = TxnFileLockResolveScheduler::new(scheduler);
        let region_id = 11;

        let empty_task = ResolveTxnFileLocksTask {
            tag: PeerTag::default(),
            region_id,
            locks: Vec::new(),
        };
        assert_eq!(
            resolve_scheduler.schedule(empty_task).unwrap(),
            ResolveScheduleOutcome::Empty
        );
        assert_eq!(
            resolve_scheduler.check(region_id),
            ResolveScheduleCheck::Ready
        );
        assert!(matches!(
            receiver.recv_timeout(Duration::from_millis(50)),
            Err(RecvTimeoutError::Timeout)
        ));
    }

    #[test]
    fn test_limiter_concurrency_increase_adds_permits() {
        let limiter = TxnFileLockResolveLimiter::new(1);
        limiter.update_concurrency(4);
        assert_eq!(state_snapshot(&limiter), (4, 0, 4));
    }

    #[test]
    fn test_limiter_concurrency_decrease_retires_idle_permits_immediately() {
        let limiter = TxnFileLockResolveLimiter::new(4);
        limiter.update_concurrency(1);
        assert_eq!(state_snapshot(&limiter), (1, 0, 1));
    }

    #[test]
    fn test_limiter_concurrency_decrease_under_load_uses_shrink_debt() {
        let limiter = TxnFileLockResolveLimiter::new(4);
        let permit_1 = acquire_permit(&limiter);
        let permit_2 = acquire_permit(&limiter);
        let permit_3 = acquire_permit(&limiter);

        limiter.update_concurrency(1);
        assert_eq!(state_snapshot(&limiter), (1, 2, 0));

        drop(permit_1);
        assert_eq!(state_snapshot(&limiter), (1, 1, 0));

        drop(permit_2);
        assert_eq!(state_snapshot(&limiter), (1, 0, 0));

        drop(permit_3);
        assert_eq!(state_snapshot(&limiter), (1, 0, 1));
    }

    #[test]
    fn test_limiter_concurrency_increase_cancels_shrink_debt_before_adding_permits() {
        let limiter = TxnFileLockResolveLimiter::new(4);
        let permit_1 = acquire_permit(&limiter);
        let permit_2 = acquire_permit(&limiter);
        let permit_3 = acquire_permit(&limiter);
        let permit_4 = acquire_permit(&limiter);

        limiter.update_concurrency(1);
        assert_eq!(state_snapshot(&limiter), (1, 3, 0));

        limiter.update_concurrency(3);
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
    fn test_limiter_repeated_concurrency_updates_preserve_exact_target() {
        let limiter = TxnFileLockResolveLimiter::new(2);
        let permit = acquire_permit(&limiter);

        limiter.update_concurrency(5);
        assert_eq!(state_snapshot(&limiter), (5, 0, 4));

        limiter.update_concurrency(1);
        assert_eq!(state_snapshot(&limiter), (1, 0, 0));

        drop(permit);
        assert_eq!(state_snapshot(&limiter), (1, 0, 1));

        limiter.update_concurrency(3);
        assert_eq!(state_snapshot(&limiter), (3, 0, 3));
    }
}
