// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::Ordering,
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};

use collections::HashMap;
use kvproto::kvrpcpb;
use tikv_util::{
    time::Instant,
    worker::{ScheduleError, Scheduler},
};
use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore, TryAcquireError};

use crate::store::{PeerTag, metrics::TXN_FILE_ACTIVE_RESOLVE_CONCURRENCY_LIMIT};

const SCHEDULER_GC_INTERVAL: Duration = Duration::from_secs(1);

/// The leader-local split entry point that triggered active txn-file lock
/// resolution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResolveSource {
    AutoSplit,
    HalfSplit,
    UseKeySplit,
}

impl ResolveSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AutoSplit => "auto_split",
            Self::HalfSplit => "half_split",
            Self::UseKeySplit => "use_key_split",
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
    state: Arc<Mutex<SchedulerState>>,
}

#[must_use]
pub struct TxnFileLockResolveGuard {
    scheduler: TxnFileLockResolveScheduler,
    region_id: u64,
    status: GuardStatus,
}

/// Advisory schedule state for one region.
#[derive(Debug, Eq, PartialEq)]
pub enum ResolveScheduleCheck {
    Ready,
    Inflight,
    RateLimited { remaining: Duration },
}

/// Authoritative scheduling outcome for one region.
#[derive(Debug, Eq, PartialEq)]
pub enum ResolveScheduleOutcome {
    Scheduled,
    Empty,
    Deduped,
    RateLimited { remaining: Duration },
}

#[derive(Debug)]
struct LimiterState {
    configured_limit: usize,
    shrink_debt: usize,
}

#[derive(Debug)]
enum RegionResolveState {
    Inflight { rate_limit: Duration },
    CoolingDown { until: Instant },
}

#[derive(Debug)]
struct SchedulerState {
    regions: HashMap<u64, RegionResolveState>,
    next_gc_at: Instant,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GuardStatus {
    Pending,
    Started,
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
        match self.status {
            GuardStatus::Pending => self.scheduler.cancel(self.region_id),
            GuardStatus::Started => self.scheduler.finish_started(self.region_id),
        }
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
        let now = Instant::now_coarse();
        let mut state = self.state.lock().unwrap();
        state.maybe_gc(now);
        state.check(region_id, now)
    }

    /// Schedules a best-effort resolve attempt if the region is ready.
    pub fn schedule(
        &self,
        task: ResolveTxnFileLocksTask,
        rate_limit: Duration,
    ) -> Result<ResolveScheduleOutcome, ScheduleError<ResolveTxnFileLocksTask>> {
        if task.locks.is_empty() {
            return Ok(ResolveScheduleOutcome::Empty);
        }

        let now = Instant::now_coarse();
        {
            let mut state = self.state.lock().unwrap();
            state.maybe_gc(now);
            match state.try_schedule(task.region_id, rate_limit, now) {
                ResolveScheduleOutcome::Scheduled => {}
                outcome => return Ok(outcome),
            }
        }

        if let Err(err) = self.scheduler.schedule(task) {
            match err {
                ScheduleError::Stopped(task) => {
                    self.cancel(task.region_id);
                    return Err(ScheduleError::Stopped(task));
                }
                ScheduleError::Full(task) => {
                    self.cancel(task.region_id);
                    return Err(ScheduleError::Full(task));
                }
            }
        }
        Ok(ResolveScheduleOutcome::Scheduled)
    }

    pub fn cancel(&self, region_id: u64) {
        let now = Instant::now_coarse();
        let mut state = self.state.lock().unwrap();
        state.maybe_gc(now);
        state.cancel(region_id);
    }

    pub fn attempt_guard(&self, region_id: u64) -> TxnFileLockResolveGuard {
        TxnFileLockResolveGuard {
            scheduler: self.clone(),
            region_id,
            status: GuardStatus::Pending,
        }
    }

    fn finish_started(&self, region_id: u64) {
        let now = Instant::now_coarse();
        let mut state = self.state.lock().unwrap();
        state.maybe_gc(now);
        state.finish_started(region_id, now);
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn is_inflight(&self, region_id: u64) -> bool {
        matches!(self.check(region_id), ResolveScheduleCheck::Inflight)
    }
}

impl TxnFileLockResolveGuard {
    /// Marks that the spawned resolve future has started real work.
    pub fn mark_started(&mut self) {
        debug_assert_eq!(self.status, GuardStatus::Pending);
        self.status = GuardStatus::Started;
    }
}

impl SchedulerState {
    fn new() -> Self {
        let now = Instant::now_coarse();
        Self {
            regions: HashMap::default(),
            next_gc_at: now + SCHEDULER_GC_INTERVAL,
        }
    }

    fn maybe_gc(&mut self, now: Instant) {
        if now < self.next_gc_at {
            return;
        }
        self.regions.retain(|_, state| {
            !matches!(
                state,
                RegionResolveState::CoolingDown { until } if *until <= now
            )
        });
        self.next_gc_at = now + SCHEDULER_GC_INTERVAL;
    }

    fn check(&mut self, region_id: u64, now: Instant) -> ResolveScheduleCheck {
        match self.region_status(region_id, now) {
            RegionStatus::Missing => ResolveScheduleCheck::Ready,
            RegionStatus::Inflight => ResolveScheduleCheck::Inflight,
            RegionStatus::CoolingDown { remaining } => {
                ResolveScheduleCheck::RateLimited { remaining }
            }
            RegionStatus::Expired => {
                self.regions.remove(&region_id);
                ResolveScheduleCheck::Ready
            }
        }
    }

    fn try_schedule(
        &mut self,
        region_id: u64,
        rate_limit: Duration,
        now: Instant,
    ) -> ResolveScheduleOutcome {
        match self.region_status(region_id, now) {
            RegionStatus::Missing | RegionStatus::Expired => {
                self.regions
                    .insert(region_id, RegionResolveState::Inflight { rate_limit });
                ResolveScheduleOutcome::Scheduled
            }
            RegionStatus::Inflight => ResolveScheduleOutcome::Deduped,
            RegionStatus::CoolingDown { remaining } => {
                ResolveScheduleOutcome::RateLimited { remaining }
            }
        }
    }

    fn cancel(&mut self, region_id: u64) {
        if matches!(
            self.regions.get(&region_id),
            Some(RegionResolveState::Inflight { .. })
        ) {
            self.regions.remove(&region_id);
        }
    }

    fn finish_started(&mut self, region_id: u64, now: Instant) {
        let Some(RegionResolveState::Inflight { rate_limit }) = self.regions.remove(&region_id)
        else {
            debug_assert!(
                false,
                "txn file lock resolve finished without an in-flight region state"
            );
            return;
        };

        if rate_limit != Duration::ZERO {
            let until = now + rate_limit;
            self.regions
                .insert(region_id, RegionResolveState::CoolingDown { until });
        }
    }

    fn region_status(&self, region_id: u64, now: Instant) -> RegionStatus {
        match self.regions.get(&region_id) {
            None => RegionStatus::Missing,
            Some(RegionResolveState::Inflight { .. }) => RegionStatus::Inflight,
            Some(RegionResolveState::CoolingDown { until }) => {
                if *until <= now {
                    RegionStatus::Expired
                } else {
                    RegionStatus::CoolingDown {
                        remaining: until.saturating_duration_since(now),
                    }
                }
            }
        }
    }
}

enum RegionStatus {
    Missing,
    Inflight,
    CoolingDown { remaining: Duration },
    Expired,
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
    use std::sync::mpsc::RecvTimeoutError;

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

    fn build_task(region_id: u64) -> ResolveTxnFileLocksTask {
        let mut lock = kvrpcpb::LockInfo::default();
        lock.set_key(b"key".to_vec());
        lock.set_lock_version(1);
        ResolveTxnFileLocksTask {
            tag: PeerTag::default(),
            region_id,
            source: ResolveSource::HalfSplit,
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
            resolve_scheduler
                .schedule(build_task(region_id), Duration::from_millis(10))
                .unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        assert_eq!(
            resolve_scheduler.check(region_id),
            ResolveScheduleCheck::Inflight
        );
        assert_eq!(
            resolve_scheduler
                .schedule(build_task(region_id), Duration::from_millis(10))
                .unwrap(),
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

        resolve_scheduler.cancel(region_id);
    }

    #[test]
    fn test_scheduler_completion_enters_cooldown() {
        let (scheduler, _receiver) = tikv_util::worker::dummy_scheduler();
        let resolve_scheduler = TxnFileLockResolveScheduler::new(scheduler);
        let region_id = 7;
        let rate_limit = Duration::from_millis(20);

        assert_eq!(
            resolve_scheduler
                .schedule(build_task(region_id), rate_limit)
                .unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        let mut guard = resolve_scheduler.attempt_guard(region_id);
        guard.mark_started();
        drop(guard);

        assert!(matches!(
            resolve_scheduler.check(region_id),
            ResolveScheduleCheck::RateLimited { remaining } if remaining > Duration::ZERO
        ));
        assert!(matches!(
            resolve_scheduler
                .schedule(build_task(region_id), rate_limit)
                .unwrap(),
            ResolveScheduleOutcome::RateLimited { remaining } if remaining > Duration::ZERO
        ));

        std::thread::sleep(rate_limit + Duration::from_millis(10));
        assert_eq!(
            resolve_scheduler.check(region_id),
            ResolveScheduleCheck::Ready
        );
        assert_eq!(
            resolve_scheduler
                .schedule(build_task(region_id), rate_limit)
                .unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        resolve_scheduler.cancel(region_id);
    }

    #[test]
    fn test_scheduler_cancel_skips_cooldown() {
        let (scheduler, _receiver) = tikv_util::worker::dummy_scheduler();
        let resolve_scheduler = TxnFileLockResolveScheduler::new(scheduler);
        let region_id = 8;

        assert_eq!(
            resolve_scheduler
                .schedule(build_task(region_id), Duration::from_millis(20))
                .unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        let guard = resolve_scheduler.attempt_guard(region_id);
        drop(guard);

        assert_eq!(
            resolve_scheduler.check(region_id),
            ResolveScheduleCheck::Ready
        );
        assert_eq!(
            resolve_scheduler
                .schedule(build_task(region_id), Duration::from_millis(20))
                .unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        resolve_scheduler.cancel(region_id);
    }

    #[test]
    fn test_scheduler_expired_cooldown_is_ready_before_global_gc() {
        let (scheduler, _receiver) = tikv_util::worker::dummy_scheduler();
        let resolve_scheduler = TxnFileLockResolveScheduler::new(scheduler);
        let region_id = 9;
        let rate_limit = Duration::from_millis(10);

        assert_eq!(
            resolve_scheduler
                .schedule(build_task(region_id), rate_limit)
                .unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        let mut guard = resolve_scheduler.attempt_guard(region_id);
        guard.mark_started();
        drop(guard);

        std::thread::sleep(rate_limit + Duration::from_millis(5));
        assert_eq!(
            resolve_scheduler.check(region_id),
            ResolveScheduleCheck::Ready
        );
        assert_eq!(
            resolve_scheduler
                .schedule(build_task(region_id), rate_limit)
                .unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        resolve_scheduler.cancel(region_id);
    }

    #[test]
    fn test_scheduler_zero_rate_limit_has_no_cooldown() {
        let (scheduler, _receiver) = tikv_util::worker::dummy_scheduler();
        let resolve_scheduler = TxnFileLockResolveScheduler::new(scheduler);
        let region_id = 10;

        assert_eq!(
            resolve_scheduler
                .schedule(build_task(region_id), Duration::ZERO)
                .unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        let mut guard = resolve_scheduler.attempt_guard(region_id);
        guard.mark_started();
        drop(guard);

        assert_eq!(
            resolve_scheduler.check(region_id),
            ResolveScheduleCheck::Ready
        );
        assert_eq!(
            resolve_scheduler
                .schedule(build_task(region_id), Duration::ZERO)
                .unwrap(),
            ResolveScheduleOutcome::Scheduled
        );
        resolve_scheduler.cancel(region_id);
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
