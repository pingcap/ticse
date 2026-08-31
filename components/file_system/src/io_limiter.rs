// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    convert::TryFrom,
    num::NonZeroU64,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use arc_swap::ArcSwapOption;
use parking_lot::{Condvar, Mutex};

const PROTOTYPE_LOW_GUARANTEE_PERCENT: u64 = 15;

/// Sustained throughput and operation-rate budget for one physical device.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IoBudget {
    pub iops_per_sec: NonZeroU64,
    pub bytes_per_sec: NonZeroU64,
}

impl IoBudget {
    /// Creates a budget only when both dimensions are known and non-zero.
    pub fn new(iops_per_sec: u64, bytes_per_sec: u64) -> Option<Self> {
        Some(Self {
            iops_per_sec: NonZeroU64::new(iops_per_sec)?,
            bytes_per_sec: NonZeroU64::new(bytes_per_sec)?,
        })
    }

    fn checked_sub(self, other: Self) -> Option<Self> {
        Self::new(
            self.iops_per_sec
                .get()
                .checked_sub(other.iops_per_sec.get())?,
            self.bytes_per_sec
                .get()
                .checked_sub(other.bytes_per_sec.get())?,
        )
    }

    fn prototype_low_guarantee(self) -> Self {
        fn scale(value: NonZeroU64) -> NonZeroU64 {
            let scaled = (u128::from(value.get()) * u128::from(PROTOTYPE_LOW_GUARANTEE_PERCENT))
                .div_ceil(100);
            NonZeroU64::new(u64::try_from(scaled).unwrap()).unwrap()
        }

        Self {
            iops_per_sec: scale(self.iops_per_sec),
            bytes_per_sec: scale(self.bytes_per_sec),
        }
    }

    fn prototype_shares(self) -> Option<(Self, Self)> {
        let low = self.prototype_low_guarantee();
        Some((self.checked_sub(low)?, low))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum IoClass {
    High,
    Low,
}

#[derive(Debug)]
struct DimensionState {
    rate_per_sec: f64,
    capacity: f64,
    available: f64,
    last_refill: Instant,
}

impl DimensionState {
    fn new(rate_per_sec: NonZeroU64, now: Instant) -> Self {
        let rate_per_sec = rate_per_sec.get() as f64;
        Self {
            rate_per_sec,
            capacity: rate_per_sec,
            available: rate_per_sec,
            last_refill: now,
        }
    }

    fn reset(&mut self, now: Instant) {
        self.available = self.rate_per_sec;
        self.last_refill = now;
    }

    fn set_rate(&mut self, rate_per_sec: NonZeroU64, now: Instant) {
        self.refill(now);
        self.rate_per_sec = rate_per_sec.get() as f64;
        self.capacity = self.capacity.max(self.rate_per_sec);
        self.available = self.available.min(self.capacity);
    }

    fn wait_time(&mut self, amount: u64, now: Instant) -> Duration {
        self.capacity = self.capacity.max(amount as f64);
        self.refill(now);

        let deficit = amount as f64 - self.available;
        if deficit <= 0.0 {
            Duration::ZERO
        } else {
            Duration::try_from_secs_f64(deficit / self.rate_per_sec).unwrap_or(Duration::MAX)
        }
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now
            .checked_duration_since(self.last_refill)
            .unwrap_or_default()
            .as_secs_f64();
        self.available = (self.available + elapsed * self.rate_per_sec).min(self.capacity);
        self.last_refill = now;
    }

    fn consume(&mut self, amount: u64) {
        debug_assert!(self.available >= amount as f64);
        self.available -= amount as f64;
    }
}

#[derive(Debug)]
struct CompositeIoLimiterState {
    active_low_sessions: usize,
    high_waiting: bool,
    low_waiting: bool,
    total_iops: DimensionState,
    total_bytes: DimensionState,
    high_iops: DimensionState,
    high_bytes: DimensionState,
    low_iops: DimensionState,
    low_bytes: DimensionState,
}

impl CompositeIoLimiterState {
    fn reset(&mut self, now: Instant) {
        self.high_waiting = false;
        self.low_waiting = false;
        self.total_iops.reset(now);
        self.total_bytes.reset(now);
        self.high_iops.reset(now);
        self.high_bytes.reset(now);
        self.low_iops.reset(now);
        self.low_bytes.reset(now);
    }

    fn set_waiting(&mut self, class: IoClass, waiting: bool) {
        match class {
            IoClass::High => self.high_waiting = waiting,
            IoClass::Low => self.low_waiting = waiting,
        }
    }

    fn set_budget(&mut self, total: IoBudget, high: IoBudget, low: IoBudget, now: Instant) {
        self.total_iops.set_rate(total.iops_per_sec, now);
        self.total_bytes.set_rate(total.bytes_per_sec, now);
        self.high_iops.set_rate(high.iops_per_sec, now);
        self.high_bytes.set_rate(high.bytes_per_sec, now);
        self.low_iops.set_rate(low.iops_per_sec, now);
        self.low_bytes.set_rate(low.bytes_per_sec, now);
    }

    fn is_contended(&self, class: IoClass) -> bool {
        match class {
            IoClass::High => self.low_waiting,
            IoClass::Low => self.high_waiting,
        }
    }

    fn try_reserve(&mut self, class: IoClass, iops: u64, bytes: u64, now: Instant) -> Duration {
        let contended = self.is_contended(class);
        let mut wait = self
            .total_iops
            .wait_time(iops, now)
            .max(self.total_bytes.wait_time(bytes, now));
        if contended {
            wait = wait.max(match class {
                IoClass::High => self
                    .high_iops
                    .wait_time(iops, now)
                    .max(self.high_bytes.wait_time(bytes, now)),
                IoClass::Low => self
                    .low_iops
                    .wait_time(iops, now)
                    .max(self.low_bytes.wait_time(bytes, now)),
            });
        }
        if !wait.is_zero() {
            return wait;
        }

        self.total_iops.consume(iops);
        self.total_bytes.consume(bytes);
        if contended {
            match class {
                IoClass::High => {
                    self.high_iops.consume(iops);
                    self.high_bytes.consume(bytes);
                }
                IoClass::Low => {
                    self.low_iops.consume(iops);
                    self.low_bytes.consume(bytes);
                }
            }
        }
        Duration::ZERO
    }
}

/// Work-conserving throughput and IOPS limiter for one physical device.
///
/// High I/O is admitted immediately while no Low session is active. During a
/// Low session, a class may use the entire device budget while the other class
/// has no pending request. When both classes have demand, High and Low are also
/// constrained by their 85% and 15% shares. Every request is admitted in full
/// only after both dimensions are available; no partial grant is returned.
#[derive(Debug)]
pub struct CompositeIoLimiter {
    low_active: AtomicBool,
    high_gate: Mutex<()>,
    low_gate: Mutex<()>,
    state: Mutex<CompositeIoLimiterState>,
    state_changed: Condvar,
}

impl CompositeIoLimiter {
    /// Creates a limiter with an on-demand 15% minimum Low guarantee.
    ///
    /// Both IOPS and throughput guarantees are rounded up independently. The
    /// total budget must be large enough to retain a non-zero High share.
    pub fn new(total: IoBudget) -> Option<Self> {
        Self::new_at(total, Instant::now())
    }

    fn new_at(total: IoBudget, now: Instant) -> Option<Self> {
        Self::new_with_low_guarantee_at(total, total.prototype_low_guarantee(), now)
    }

    fn new_with_low_guarantee_at(
        total: IoBudget,
        low_guarantee: IoBudget,
        now: Instant,
    ) -> Option<Self> {
        let high = total.checked_sub(low_guarantee)?;
        Some(Self {
            low_active: AtomicBool::new(false),
            high_gate: Mutex::new(()),
            low_gate: Mutex::new(()),
            state: Mutex::new(CompositeIoLimiterState {
                active_low_sessions: 0,
                high_waiting: false,
                low_waiting: false,
                total_iops: DimensionState::new(total.iops_per_sec, now),
                total_bytes: DimensionState::new(total.bytes_per_sec, now),
                high_iops: DimensionState::new(high.iops_per_sec, now),
                high_bytes: DimensionState::new(high.bytes_per_sec, now),
                low_iops: DimensionState::new(low_guarantee.iops_per_sec, now),
                low_bytes: DimensionState::new(low_guarantee.bytes_per_sec, now),
            }),
            state_changed: Condvar::new(),
        })
    }

    /// Updates the total device budget while preserving the active queue.
    pub fn set_budget(&self, total: IoBudget) -> bool {
        let Some((high, low)) = total.prototype_shares() else {
            return false;
        };
        self.state
            .lock()
            .set_budget(total, high, low, Instant::now());
        self.state_changed.notify_all();
        true
    }

    /// Starts a Low materialization session.
    ///
    /// The returned session must cover the complete materialization lifetime,
    /// not an individual file operation or batch. A session without a pending
    /// request does not reserve capacity or prevent High from borrowing it.
    pub fn begin_low(self: &Arc<Self>) -> LowIoSession {
        self.begin_low_at(Instant::now())
    }

    /// Admits one complete High request.
    ///
    /// The normal path performs only one atomic load. During a Low session the
    /// request enters the work-conserving scheduler and may wait, but IOPS and
    /// throughput are still handled by one composite admission call.
    pub fn reserve_high(&self, iops: u64, bytes: u64) -> Duration {
        if !self.low_active.load(Ordering::Acquire) {
            return Duration::ZERO;
        }
        self.reserve_controlled(IoClass::High, iops, bytes)
    }

    fn begin_low_at(self: &Arc<Self>, now: Instant) -> LowIoSession {
        let mut state = self.state.lock();
        if state.active_low_sessions == 0 {
            // Historical High traffic must not become debt for a snapshot that
            // did not exist at the time. Start a fresh contention epoch.
            state.reset(now);
        }
        state.active_low_sessions += 1;
        self.low_active.store(true, Ordering::Release);
        drop(state);
        self.state_changed.notify_all();

        LowIoSession {
            limiter: Arc::clone(self),
        }
    }

    fn end_low(&self) {
        let mut state = self.state.lock();
        debug_assert!(state.active_low_sessions > 0);
        state.active_low_sessions -= 1;
        if state.active_low_sessions == 0 {
            self.low_active.store(false, Ordering::Release);
        }
        drop(state);
        self.state_changed.notify_all();
    }

    fn reserve_controlled(&self, class: IoClass, iops: u64, bytes: u64) -> Duration {
        let started_at = Instant::now();
        let gate = match class {
            IoClass::High => &self.high_gate,
            IoClass::Low => &self.low_gate,
        };
        let _gate = gate.lock();
        let mut state = self.state.lock();
        if class == IoClass::High && state.active_low_sessions == 0 {
            return Duration::ZERO;
        }

        state.set_waiting(class, true);
        self.state_changed.notify_all();
        loop {
            if class == IoClass::High && state.active_low_sessions == 0 {
                state.set_waiting(class, false);
                self.state_changed.notify_all();
                return started_at.elapsed();
            }

            let wait = state.try_reserve(class, iops, bytes, Instant::now());
            if wait.is_zero() {
                state.set_waiting(class, false);
                self.state_changed.notify_all();
                return started_at.elapsed();
            }
            self.state_changed.wait_for(&mut state, wait);
        }
    }
}

/// Stable per-device handle cached by open files.
///
/// Capacity discovery can activate, update, or deactivate the automatic
/// limiter without reopening files. An inactive handle tells callers to use
/// the legacy manually configured limiter.
pub(crate) struct DeviceIoLimiter {
    current: ArcSwapOption<CompositeIoLimiter>,
    update_lock: Mutex<()>,
}

impl DeviceIoLimiter {
    pub(crate) fn new() -> Self {
        Self {
            current: ArcSwapOption::empty(),
            update_lock: Mutex::new(()),
        }
    }

    pub(crate) fn activate(&self, budget: IoBudget) -> bool {
        let _update = self.update_lock.lock();
        if let Some(limiter) = self.current.load_full() {
            return limiter.set_budget(budget);
        }
        let Some(limiter) = CompositeIoLimiter::new(budget).map(Arc::new) else {
            return false;
        };
        self.current.store(Some(limiter));
        true
    }

    pub(crate) fn deactivate(&self) {
        let _update = self.update_lock.lock();
        self.current.store(None);
    }

    #[cfg(test)]
    pub(crate) fn is_active(&self) -> bool {
        self.current.load().is_some()
    }

    pub(crate) fn begin_low(&self) -> Option<LowIoSession> {
        self.current.load_full().map(|limiter| limiter.begin_low())
    }

    /// Returns false when automatic admission is inactive and the caller must
    /// use the legacy limiter instead.
    pub(crate) fn reserve_high(&self, iops: u64, bytes: u64) -> bool {
        let limiter = self.current.load();
        let Some(limiter) = limiter.as_ref() else {
            return false;
        };
        limiter.reserve_high(iops, bytes);
        true
    }
}

/// Active Low materialization session for one physical device.
///
/// Dropping the final session restores the mutex-free High admission path.
#[derive(Debug)]
pub struct LowIoSession {
    limiter: Arc<CompositeIoLimiter>,
}

impl LowIoSession {
    /// Admits one complete Low request against both device dimensions.
    pub fn reserve(&self, iops: u64, bytes: u64) -> Duration {
        self.limiter.reserve_controlled(IoClass::Low, iops, bytes)
    }
}

impl Drop for LowIoSession {
    fn drop(&mut self) {
        self.limiter.end_low();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn budget(iops_per_sec: u64, bytes_per_sec: u64) -> IoBudget {
        IoBudget::new(iops_per_sec, bytes_per_sec).unwrap()
    }

    fn limiter_at(now: Instant) -> Arc<CompositeIoLimiter> {
        Arc::new(
            CompositeIoLimiter::new_with_low_guarantee_at(budget(100, 1_000), budget(20, 200), now)
                .unwrap(),
        )
    }

    fn set_demand(state: &mut CompositeIoLimiterState, high: bool, low: bool) {
        state.high_waiting = high;
        state.low_waiting = low;
    }

    #[test]
    fn budget_requires_both_dimensions() {
        assert!(IoBudget::new(0, 1).is_none());
        assert!(IoBudget::new(1, 0).is_none());
    }

    #[test]
    fn low_guarantee_must_leave_high_capacity_in_both_dimensions() {
        let now = Instant::now();

        assert!(
            CompositeIoLimiter::new_with_low_guarantee_at(
                budget(100, 1_000),
                budget(100, 200),
                now
            )
            .is_none()
        );
        assert!(
            CompositeIoLimiter::new_with_low_guarantee_at(
                budget(100, 1_000),
                budget(20, 1_000),
                now
            )
            .is_none()
        );
    }

    #[test]
    fn default_contended_shares_are_eighty_five_and_fifteen_percent() {
        let now = Instant::now();

        let high_limiter = CompositeIoLimiter::new_at(budget(100, 1_000), now).unwrap();
        let mut high_state = high_limiter.state.lock();
        set_demand(&mut high_state, true, true);
        assert_eq!(
            high_state.try_reserve(IoClass::High, 85, 850, now),
            Duration::ZERO
        );
        assert!(!high_state.try_reserve(IoClass::High, 1, 1, now).is_zero());

        let low_limiter = CompositeIoLimiter::new_at(budget(100, 1_000), now).unwrap();
        let mut low_state = low_limiter.state.lock();
        set_demand(&mut low_state, true, true);
        assert_eq!(
            low_state.try_reserve(IoClass::Low, 15, 150, now),
            Duration::ZERO
        );
        assert!(!low_state.try_reserve(IoClass::Low, 1, 1, now).is_zero());
    }

    #[test]
    fn budget_update_keeps_the_device_handle_and_recomputes_both_shares() {
        let limiter = CompositeIoLimiter::new(budget(100, 1_000)).unwrap();

        assert!(limiter.set_budget(budget(200, 2_000)));

        let state = limiter.state.lock();
        assert_eq!(state.total_iops.rate_per_sec, 200.0);
        assert_eq!(state.total_bytes.rate_per_sec, 2_000.0);
        assert_eq!(state.high_iops.rate_per_sec, 170.0);
        assert_eq!(state.high_bytes.rate_per_sec, 1_700.0);
        assert_eq!(state.low_iops.rate_per_sec, 30.0);
        assert_eq!(state.low_bytes.rate_per_sec, 300.0);
    }

    #[test]
    fn stable_device_handle_can_activate_and_fall_back() {
        let device = DeviceIoLimiter::new();
        assert!(!device.is_active());
        assert!(!device.reserve_high(1, 1));

        assert!(device.activate(budget(100, 1_000)));
        assert!(device.is_active());
        assert!(device.reserve_high(1, 1));

        device.deactivate();
        assert!(!device.is_active());
        assert!(!device.reserve_high(1, 1));
    }

    #[test]
    fn low_borrows_the_entire_device_when_high_has_no_demand() {
        let now = Instant::now();
        let limiter = limiter_at(now);
        let mut state = limiter.state.lock();
        set_demand(&mut state, false, true);

        assert_eq!(
            state.try_reserve(IoClass::Low, 100, 1_000, now),
            Duration::ZERO
        );
    }

    #[test]
    fn high_borrows_the_entire_device_when_low_has_no_demand() {
        let now = Instant::now();
        let limiter = limiter_at(now);
        let mut state = limiter.state.lock();
        set_demand(&mut state, true, false);

        assert_eq!(
            state.try_reserve(IoClass::High, 100, 1_000, now),
            Duration::ZERO
        );
    }

    #[test]
    fn queued_high_does_not_consume_the_low_guarantee() {
        let now = Instant::now();
        let limiter = limiter_at(now);
        let mut state = limiter.state.lock();
        set_demand(&mut state, true, true);

        assert_eq!(
            state.try_reserve(IoClass::High, 80, 800, now),
            Duration::ZERO
        );
        assert!(!state.try_reserve(IoClass::High, 800, 8_000, now).is_zero());
        assert_eq!(
            state.try_reserve(IoClass::Low, 20, 200, now),
            Duration::ZERO
        );
    }

    #[test]
    fn low_keeps_its_guarantee_during_sustained_high_traffic() {
        let now = Instant::now();
        let limiter = limiter_at(now);
        let mut state = limiter.state.lock();
        set_demand(&mut state, true, true);

        assert_eq!(
            state.try_reserve(IoClass::High, 80, 800, now),
            Duration::ZERO
        );
        assert_eq!(
            state.try_reserve(IoClass::Low, 20, 200, now),
            Duration::ZERO
        );

        let next_second = now + Duration::from_secs(1);
        assert_eq!(
            state.try_reserve(IoClass::High, 80, 800, next_second),
            Duration::ZERO
        );
        assert_eq!(
            state.try_reserve(IoClass::Low, 20, 200, next_second),
            Duration::ZERO
        );
    }

    #[test]
    fn both_dimensions_use_the_later_deadline() {
        let now = Instant::now();
        let limiter = limiter_at(now);
        let mut state = limiter.state.lock();
        set_demand(&mut state, true, true);

        assert_eq!(
            state.try_reserve(IoClass::Low, 20, 200, now),
            Duration::ZERO
        );
        assert_eq!(
            state.try_reserve(IoClass::Low, 1, 20, now),
            Duration::from_millis(100)
        );
    }

    #[test]
    fn high_is_not_charged_before_a_low_session_exists() {
        let limiter = limiter_at(Instant::now());

        assert_eq!(limiter.reserve_high(1_000, 10_000), Duration::ZERO);
    }

    #[test]
    fn final_low_session_restores_the_high_fast_path() {
        let now = Instant::now();
        let limiter = limiter_at(now);
        let low_a = limiter.begin_low_at(now);
        let low_b = limiter.begin_low_at(now);

        drop(low_a);
        assert!(limiter.low_active.load(Ordering::Acquire));

        drop(low_b);
        assert!(!limiter.low_active.load(Ordering::Acquire));
        assert_eq!(limiter.reserve_high(1_000, 10_000), Duration::ZERO);
    }
}
