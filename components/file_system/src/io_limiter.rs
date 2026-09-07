// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    num::NonZeroU64,
    sync::Arc,
    time::{Duration, Instant},
};

use parking_lot::{Condvar, Mutex};

use super::metrics::{DeviceIoLimiterWaitGuard, DeviceIoLimiterWaitReason};

const PROTOTYPE_DEVICE_TARGET_PERCENT: u64 = 90;
const PROTOTYPE_LOW_SHARE_PERCENT: u64 = 15;
/// Maximum age of one block-device feedback observation.
pub const DEVICE_IO_OBSERVATION_TTL: Duration = Duration::from_secs(1);
const NANOS_PER_SEC: u128 = 1_000_000_000;

/// Sustained throughput and operation-rate capacity for one physical device.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IoBudget {
    pub iops_per_sec: NonZeroU64,
    pub bytes_per_sec: NonZeroU64,
}

impl IoBudget {
    /// Creates a capacity only when both dimensions are known and non-zero.
    pub fn new(iops_per_sec: u64, bytes_per_sec: u64) -> Option<Self> {
        Some(Self {
            iops_per_sec: NonZeroU64::new(iops_per_sec)?,
            bytes_per_sec: NonZeroU64::new(bytes_per_sec)?,
        })
    }

    fn feedback_target(self) -> IoRate {
        fn scale(value: NonZeroU64) -> u64 {
            ((u128::from(value.get()) * u128::from(PROTOTYPE_DEVICE_TARGET_PERCENT)).div_ceil(100))
                as u64
        }
        IoRate {
            iops_per_sec: scale(self.iops_per_sec),
            bytes_per_sec: scale(self.bytes_per_sec),
        }
    }

    fn low_floor(self) -> IoRate {
        self.feedback_target().scale(PROTOTYPE_LOW_SHARE_PERCENT)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct IoRate {
    iops_per_sec: u64,
    bytes_per_sec: u64,
}

impl IoRate {
    fn scale(self, percent: u64) -> Self {
        fn scale_dimension(value: u64, percent: u64) -> u64 {
            ((u128::from(value) * u128::from(percent)).div_ceil(100)) as u64
        }
        Self {
            iops_per_sec: scale_dimension(self.iops_per_sec, percent),
            bytes_per_sec: scale_dimension(self.bytes_per_sec, percent),
        }
    }

    fn warm_up(target: Self, floor: Self, observed: Self) -> Self {
        Self {
            // Physical block completions and logical file batches have
            // different IOPS units. The floor is therefore a nominal logical
            // operation rate, while physical IOPS remains a feedback signal.
            iops_per_sec: u64::from(observed.iops_per_sec < target.iops_per_sec)
                .max(floor.iops_per_sec),
            bytes_per_sec: target
                .bytes_per_sec
                .saturating_sub(observed.bytes_per_sec)
                .max(floor.bytes_per_sec),
        }
    }

    fn update(self, target: Self, floor: Self, observed: Self, waited: [bool; 2]) -> Self {
        Self {
            iops_per_sec: update_iops(
                self.iops_per_sec,
                target.iops_per_sec,
                floor.iops_per_sec,
                observed.iops_per_sec,
                waited[0],
            ),
            bytes_per_sec: update_dimension(
                self.bytes_per_sec,
                target.bytes_per_sec,
                floor.bytes_per_sec,
                observed.bytes_per_sec,
                waited[1],
            ),
        }
    }
}

/// Uses physical completed IOPS only as a feedback signal for the logical
/// batch rate; the two quantities are deliberately not subtracted.
fn update_iops(current: u64, target: u64, floor: u64, observed: u64, waited: bool) -> u64 {
    let next = if observed > target {
        let scaled = ((u128::from(current) * u128::from(target)) / u128::from(observed)) as u64;
        scaled.min(current.saturating_sub(1))
    } else if observed < target && waited {
        current.saturating_add((current / 2).max(1))
    } else {
        current
    };
    next.max(floor).min(target)
}

fn update_dimension(current: u64, target: u64, floor: u64, observed: u64, waited: bool) -> u64 {
    let next = if observed > target {
        current.saturating_sub(observed - target)
    } else if waited {
        current.saturating_add(target - observed)
    } else {
        current
    };
    next.max(floor).min(target)
}

#[derive(Clone, Copy, Debug)]
struct DeviceObservation {
    rate: IoRate,
    observed_at: Instant,
    backlogged: bool,
}

/// A provider signal supplies a lower bound on demand, not a measured rate.
#[derive(Clone, Copy, Debug)]
struct ExceededObservation {
    dimensions: [bool; 2],
    expires_at: Instant,
}

impl DeviceIoLimiterWaitReason {
    fn from_dimensions(iops: bool, bandwidth: bool) -> Option<Self> {
        match (iops, bandwidth) {
            (true, false) => Some(Self::Iops),
            (false, true) => Some(Self::Bandwidth),
            (true, true) => Some(Self::Both),
            (false, false) => None,
        }
    }

    fn from_pacing_waits(iops: Duration, bandwidth: Duration) -> Option<Self> {
        if iops.is_zero() && bandwidth.is_zero() {
            None
        } else if iops > bandwidth {
            Some(Self::Iops)
        } else if bandwidth > iops {
            Some(Self::Bandwidth)
        } else {
            Some(Self::Both)
        }
    }
}

fn track_low_wait(
    guard: &mut Option<DeviceIoLimiterWaitGuard>,
    reason: DeviceIoLimiterWaitReason,
    now: Instant,
) {
    match guard {
        Some(guard) => guard.update_reason(reason),
        None => *guard = Some(DeviceIoLimiterWaitGuard::new(reason, now)),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct LowPacerWait {
    duration: Duration,
    waited_dimensions: [bool; 2],
    reason: DeviceIoLimiterWaitReason,
}

#[derive(Debug)]
struct LowPacer {
    next_iops: Instant,
    next_bytes: Instant,
}

impl LowPacer {
    fn new(now: Instant) -> Self {
        Self {
            next_iops: now,
            next_bytes: now,
        }
    }

    fn rescale(&mut self, old_rate: IoRate, new_rate: IoRate, now: Instant) {
        rescale_deadline(
            &mut self.next_iops,
            old_rate.iops_per_sec,
            new_rate.iops_per_sec,
            now,
        );
        rescale_deadline(
            &mut self.next_bytes,
            old_rate.bytes_per_sec,
            new_rate.bytes_per_sec,
            now,
        );
    }

    fn wait_for(&self, iops: u64, bytes: u64, now: Instant) -> Option<LowPacerWait> {
        let iops_wait = if iops == 0 {
            Duration::ZERO
        } else {
            self.next_iops.saturating_duration_since(now)
        };
        let bytes_wait = if bytes == 0 {
            Duration::ZERO
        } else {
            self.next_bytes.saturating_duration_since(now)
        };
        Some(LowPacerWait {
            duration: iops_wait.max(bytes_wait),
            waited_dimensions: [!iops_wait.is_zero(), !bytes_wait.is_zero()],
            reason: DeviceIoLimiterWaitReason::from_pacing_waits(iops_wait, bytes_wait)?,
        })
    }

    fn commit(&mut self, iops: u64, bytes: u64, rate: IoRate, now: Instant) {
        if iops > 0 {
            self.next_iops = now + pacing_interval(iops, rate.iops_per_sec);
        }
        if bytes > 0 {
            self.next_bytes = now + pacing_interval(bytes, rate.bytes_per_sec);
        }
    }
}

fn rescale_deadline(deadline: &mut Instant, old_rate: u64, new_rate: u64, now: Instant) {
    if new_rate == 0 {
        return;
    }
    if old_rate == 0 {
        // Keep debt from before a pause. A never-used pacer already has a
        // deadline at or before now, so its first reservation stays immediate.
        return;
    }
    let remaining_nanos = deadline.saturating_duration_since(now).as_nanos();
    let scaled_nanos = (remaining_nanos * u128::from(old_rate))
        .div_ceil(u128::from(new_rate))
        .min(u128::from(u64::MAX));
    *deadline = now + Duration::from_nanos(scaled_nanos as u64);
}

fn pacing_interval(amount: u64, rate_per_sec: u64) -> Duration {
    debug_assert!(amount > 0);
    debug_assert!(rate_per_sec > 0);
    let nanos = (u128::from(amount) * NANOS_PER_SEC).div_ceil(u128::from(rate_per_sec));
    Duration::from_nanos(nanos.min(u128::from(u64::MAX)) as u64)
}

#[derive(Debug)]
struct DeviceIoLimiterState {
    capacity: Option<IoBudget>,
    manual_low_rate: Option<IoRate>,
    observed: Option<DeviceObservation>,
    exceeded: Option<ExceededObservation>,
    static_low_fallback: bool,
    low_rate: IoRate,
    active_low_sessions: usize,
    waited_since_observation: [bool; 2],
    pacer: LowPacer,
    #[cfg(test)]
    admitted_reservations: Vec<(u64, u64)>,
}

impl DeviceIoLimiterState {
    fn new(now: Instant) -> Self {
        Self {
            capacity: None,
            manual_low_rate: None,
            observed: None,
            exceeded: None,
            static_low_fallback: false,
            low_rate: IoRate::default(),
            active_low_sessions: 0,
            waited_since_observation: [false; 2],
            pacer: LowPacer::new(now),
            #[cfg(test)]
            admitted_reservations: Vec::new(),
        }
    }

    fn set_low_rate(&mut self, rate: IoRate, now: Instant) {
        self.pacer.rescale(self.low_rate, rate, now);
        self.low_rate = rate;
    }

    fn expire_observation(&mut self, now: Instant) -> bool {
        let expired = self.observed.is_some_and(|observed| {
            now.saturating_duration_since(observed.observed_at) >= DEVICE_IO_OBSERVATION_TTL
        });
        if expired {
            self.observed = None;
            self.set_low_rate(IoRate::default(), now);
            self.waited_since_observation = [false; 2];
        }
        expired
    }

    fn observation_expires_in(&self, now: Instant) -> Option<Duration> {
        self.observed.map(|observed| {
            DEVICE_IO_OBSERVATION_TTL
                .saturating_sub(now.saturating_duration_since(observed.observed_at))
        })
    }

    fn feedback_rate(&self, observed: IoRate, capacity: IoBudget, now: Instant) -> IoRate {
        let Some(exceeded) = self.exceeded.filter(|signal| signal.expires_at > now) else {
            return observed;
        };
        // Reaching a provisioned limit proves demand is at least that limit.
        // Feed this lower bound through the ordinary per-dimension rate update;
        // preserve higher Linux rates and the original observation timestamp.
        IoRate {
            iops_per_sec: observed.iops_per_sec.max(if exceeded.dimensions[0] {
                capacity.iops_per_sec.get()
            } else {
                0
            }),
            bytes_per_sec: observed.bytes_per_sec.max(if exceeded.dimensions[1] {
                capacity.bytes_per_sec.get()
            } else {
                0
            }),
        }
    }

    fn warm_up(&mut self, now: Instant) {
        if self.capacity.is_some() && !self.static_low_fallback {
            self.expire_observation(now);
        }
        let rate = match self.capacity {
            Some(capacity) if self.static_low_fallback => capacity.low_floor(),
            Some(capacity) => match self.observed {
                Some(observed) if observed.backlogged => capacity.low_floor(),
                Some(observed) => IoRate::warm_up(
                    capacity.feedback_target(),
                    capacity.low_floor(),
                    self.feedback_rate(observed.rate, capacity, now),
                ),
                None => IoRate::default(),
            },
            None => self.manual_low_rate.unwrap_or_default(),
        };
        self.set_low_rate(rate, now);
        self.waited_since_observation = [false; 2];
    }

    fn mark_waited(&mut self, iops: bool, bytes: bool) {
        self.waited_since_observation[0] |= iops;
        self.waited_since_observation[1] |= bytes;
    }
}

/// A stable Low-only feedback limiter for one local device.
///
/// The state lock serializes each eligibility check and pacer commit. Waiters
/// release it through the condition variable, so a request waiting on one
/// dimension does not hold an unrelated available dimension behind it. Wake-up
/// ordering is best effort rather than FIFO.
#[derive(Debug)]
pub(crate) struct DeviceIoLimiter {
    state: Mutex<DeviceIoLimiterState>,
    state_changed: Condvar,
}

impl DeviceIoLimiter {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(DeviceIoLimiterState::new(Instant::now())),
            state_changed: Condvar::new(),
        }
    }

    pub(crate) fn set_manual_low_rate(&self, rate: Option<(u64, u64)>) {
        let rate = rate.map(|(iops_per_sec, bytes_per_sec)| {
            debug_assert!(iops_per_sec > 0);
            debug_assert!(bytes_per_sec > 0);
            IoRate {
                iops_per_sec,
                bytes_per_sec,
            }
        });
        let now = Instant::now();
        let mut state = self.state.lock();
        state.manual_low_rate = rate;
        if state.capacity.is_none() {
            state.observed = None;
            state.exceeded = None;
            state.static_low_fallback = false;
            state.set_low_rate(rate.unwrap_or_default(), now);
            state.waited_since_observation = [false; 2];
        }
        drop(state);
        self.state_changed.notify_all();
    }

    pub(crate) fn activate(&self, capacity: IoBudget) {
        let now = Instant::now();
        let mut state = self.state.lock();
        let previous_capacity = state.capacity.replace(capacity);
        if state.active_low_sessions > 0 {
            if previous_capacity.is_none() {
                state.warm_up(now);
            } else if previous_capacity != Some(capacity) {
                let target = capacity.feedback_target();
                let floor = capacity.low_floor();
                let rate = if state.static_low_fallback {
                    floor
                } else {
                    match state.observed {
                        Some(_) => IoRate {
                            iops_per_sec: state
                                .low_rate
                                .iops_per_sec
                                .max(floor.iops_per_sec)
                                .min(target.iops_per_sec),
                            bytes_per_sec: state
                                .low_rate
                                .bytes_per_sec
                                .max(floor.bytes_per_sec)
                                .min(target.bytes_per_sec),
                        },
                        None => IoRate::default(),
                    }
                };
                state.set_low_rate(rate, now);
            }
        }
        drop(state);
        self.state_changed.notify_all();
    }

    /// Provider-capacity removal makes active Low sessions use the configured
    /// fixed Low rate, or become unrestricted when none is set.
    /// Persistent sampling failure uses a separate fallback flag so valid
    /// feedback can restore automatic pacing immediately.
    pub(crate) fn deactivate(&self) {
        let now = Instant::now();
        let mut state = self.state.lock();
        let manual_low_rate = state.manual_low_rate.unwrap_or_default();
        state.capacity = None;
        state.observed = None;
        state.exceeded = None;
        state.static_low_fallback = false;
        state.set_low_rate(manual_low_rate, now);
        state.waited_since_observation = [false; 2];
        drop(state);
        self.state_changed.notify_all();
    }

    pub(crate) fn has_provider_capacity(&self) -> bool {
        self.state.lock().capacity.is_some()
    }

    #[cfg(test)]
    pub(crate) fn observe(&self, iops_per_sec: u64, bytes_per_sec: u64, backlogged: bool) {
        let now = Instant::now();
        let accepted = self.observe_at(iops_per_sec, bytes_per_sec, backlogged, now, now);
        debug_assert!(accepted);
    }

    pub(crate) fn observe_sampled_at(
        &self,
        iops_per_sec: u64,
        bytes_per_sec: u64,
        backlogged: bool,
        observed_at: Instant,
    ) -> bool {
        self.observe_at(
            iops_per_sec,
            bytes_per_sec,
            backlogged,
            observed_at,
            Instant::now(),
        )
    }

    fn observe_at(
        &self,
        iops_per_sec: u64,
        bytes_per_sec: u64,
        backlogged: bool,
        observed_at: Instant,
        now: Instant,
    ) -> bool {
        if now.saturating_duration_since(observed_at) >= DEVICE_IO_OBSERVATION_TTL {
            return false;
        }
        let observed = IoRate {
            iops_per_sec,
            bytes_per_sec,
        };
        let mut state = self.state.lock();
        if state.capacity.is_none() {
            return true;
        }
        state.static_low_fallback = false;
        state.expire_observation(now);
        let had_observation = state.observed.is_some();
        state.observed = Some(DeviceObservation {
            rate: observed,
            observed_at,
            backlogged,
        });
        if state.active_low_sessions > 0 {
            if had_observation {
                if let Some(capacity) = state.capacity {
                    let waited = if backlogged {
                        [false; 2]
                    } else {
                        std::mem::take(&mut state.waited_since_observation)
                    };
                    let rate = state.low_rate.update(
                        capacity.feedback_target(),
                        capacity.low_floor(),
                        state.feedback_rate(observed, capacity, now),
                        waited,
                    );
                    state.set_low_rate(rate, now);
                }
            } else {
                state.warm_up(now);
            }
        } else {
            state.waited_since_observation = [false; 2];
        }
        drop(state);
        self.state_changed.notify_all();
        true
    }

    pub(crate) fn set_exceeded(&self, dimensions: [bool; 2], valid_for: Duration) {
        debug_assert!(!valid_for.is_zero());
        let mut state = self.state.lock();
        if state.capacity.is_none() {
            return;
        }
        state.exceeded =
            dimensions
                .iter()
                .any(|exceeded| *exceeded)
                .then_some(ExceededObservation {
                    dimensions,
                    expires_at: Instant::now() + valid_for,
                });
        // The next local sample consumes this evidence in the ordinary update
        // path. No independent pause, rate reset, or synthetic fresh sample.
    }

    /// Uses a static Low floor after repeated local feedback failures. A later
    /// valid observation restores dynamic pacing without requiring another
    /// provider probe. Returns whether this call enabled the fallback.
    pub(crate) fn fall_back_to_static_low(&self) -> bool {
        let now = Instant::now();
        let mut state = self.state.lock();
        let Some(capacity) = state.capacity else {
            return false;
        };
        if state.static_low_fallback {
            return false;
        }
        state.static_low_fallback = true;
        state.observed = None;
        state.set_low_rate(capacity.low_floor(), now);
        state.waited_since_observation = [false; 2];
        drop(state);
        self.state_changed.notify_all();
        true
    }

    #[cfg(test)]
    pub(crate) fn clear_observation(&self) {
        let now = Instant::now();
        let mut state = self.state.lock();
        state.observed = None;
        let rate = match state.capacity {
            Some(capacity) if state.static_low_fallback => capacity.low_floor(),
            Some(_) => IoRate::default(),
            None => state.manual_low_rate.unwrap_or_default(),
        };
        state.set_low_rate(rate, now);
        state.waited_since_observation = [false; 2];
        drop(state);
        self.state_changed.notify_all();
    }

    /// Starts a Low session whenever provider capacity or a fixed manual Low
    /// rate is available. Missing or stale automatic feedback waits unless the
    /// sampler has enabled the static Low fallback.
    pub(crate) fn begin_low(self: &Arc<Self>) -> Option<LowIoSession> {
        let now = Instant::now();
        let mut state = self.state.lock();
        if state.capacity.is_none() && state.manual_low_rate.is_none() {
            return None;
        }
        if state.capacity.is_some() && !state.static_low_fallback {
            state.expire_observation(now);
        }
        if state.active_low_sessions == 0 {
            state.warm_up(now);
        }
        state.active_low_sessions += 1;
        drop(state);
        Some(LowIoSession {
            limiter: Arc::clone(self),
        })
    }

    fn reserve_low(&self, iops: u64, bytes: u64) -> bool {
        let mut state = self.state.lock();
        let mut wait_guard = None;
        loop {
            if state.capacity.is_none() && state.manual_low_rate.is_none() {
                drop(state);
                return false;
            }

            let now = Instant::now();
            let expires_in = if state.capacity.is_none() || state.static_low_fallback {
                None
            } else {
                state.expire_observation(now);
                let Some(expires_in) = state.observation_expires_in(now) else {
                    state.mark_waited(iops > 0, bytes > 0);
                    track_low_wait(&mut wait_guard, DeviceIoLimiterWaitReason::Feedback, now);
                    self.state_changed.wait(&mut state);
                    continue;
                };
                Some(expires_in)
            };

            let iops_paused = iops > 0 && state.low_rate.iops_per_sec == 0;
            let bytes_paused = bytes > 0 && state.low_rate.bytes_per_sec == 0;
            if iops_paused || bytes_paused {
                state.mark_waited(iops_paused, bytes_paused);
                track_low_wait(
                    &mut wait_guard,
                    DeviceIoLimiterWaitReason::from_dimensions(iops_paused, bytes_paused).unwrap(),
                    now,
                );
                if let Some(wake_in) = expires_in {
                    self.state_changed.wait_for(&mut state, wake_in);
                } else {
                    self.state_changed.wait(&mut state);
                }
                continue;
            }

            if let Some(pacing_wait) = state.pacer.wait_for(iops, bytes, now) {
                state.mark_waited(
                    pacing_wait.waited_dimensions[0],
                    pacing_wait.waited_dimensions[1],
                );
                track_low_wait(&mut wait_guard, pacing_wait.reason, now);
                if let Some(expires_in) = expires_in {
                    self.state_changed
                        .wait_for(&mut state, pacing_wait.duration.min(expires_in));
                } else {
                    self.state_changed
                        .wait_for(&mut state, pacing_wait.duration);
                }
                continue;
            }

            let rate = state.low_rate;
            state.pacer.commit(iops, bytes, rate, now);
            #[cfg(test)]
            state.admitted_reservations.push((iops, bytes));
            drop(state);
            return true;
        }
    }

    fn end_low(&self) {
        let mut state = self.state.lock();
        debug_assert!(state.active_low_sessions > 0);
        state.active_low_sessions -= 1;
        if state.active_low_sessions == 0 {
            state.waited_since_observation = [false; 2];
        }
    }

    #[cfg(test)]
    pub(crate) fn is_active(&self) -> bool {
        let state = self.state.lock();
        state.capacity.is_some() || state.manual_low_rate.is_some()
    }

    #[cfg(test)]
    pub(crate) fn test_low_rate(&self) -> (u64, u64) {
        let state = self.state.lock();
        (state.low_rate.iops_per_sec, state.low_rate.bytes_per_sec)
    }

    #[cfg(test)]
    pub(crate) fn test_admitted_reservations(&self) -> Vec<(u64, u64)> {
        self.state.lock().admitted_reservations.clone()
    }

    #[cfg(test)]
    pub(crate) fn test_exceeded(&self) -> bool {
        self.state
            .lock()
            .exceeded
            .is_some_and(|signal| signal.expires_at > Instant::now())
    }

    #[cfg(test)]
    fn test_waited(&self) -> [bool; 2] {
        self.state.lock().waited_since_observation
    }

    #[cfg(test)]
    fn test_has_observation(&self) -> bool {
        self.state.lock().observed.is_some()
    }
}

#[derive(Debug)]
pub(crate) struct LowIoSession {
    limiter: Arc<DeviceIoLimiter>,
}

impl LowIoSession {
    /// Returns false only after provider capacity is deactivated and no fixed
    /// manual Low rate is configured.
    pub(crate) fn reserve_low(&self, iops: u64, bytes: u64) -> bool {
        self.limiter.reserve_low(iops, bytes)
    }
}

impl Drop for LowIoSession {
    fn drop(&mut self) {
        self.limiter.end_low();
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{mpsc, mpsc::TryRecvError},
        thread,
    };

    use super::*;

    fn budget(iops_per_sec: u64, bytes_per_sec: u64) -> IoBudget {
        IoBudget::new(iops_per_sec, bytes_per_sec).unwrap()
    }

    fn wait_until(mut predicate: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(1);
        while !predicate() {
            assert!(Instant::now() < deadline, "condition was not reached");
            thread::yield_now();
        }
    }

    #[test]
    fn target_and_low_floor_round_up_to_at_least_one() {
        assert_eq!(
            budget(1, 1).feedback_target(),
            IoRate {
                iops_per_sec: 1,
                bytes_per_sec: 1,
            }
        );
        assert_eq!(
            budget(100, 1_000).feedback_target(),
            IoRate {
                iops_per_sec: 90,
                bytes_per_sec: 900,
            }
        );
        assert_eq!(
            budget(1, 1).low_floor(),
            IoRate {
                iops_per_sec: 1,
                bytes_per_sec: 1,
            }
        );
        assert_eq!(
            budget(200, 2_000).low_floor(),
            IoRate {
                iops_per_sec: 27,
                bytes_per_sec: 270,
            }
        );
    }

    #[test]
    fn physical_iops_is_only_a_signal_for_logical_batch_rate() {
        assert_eq!(
            IoRate::warm_up(
                IoRate {
                    iops_per_sec: 90,
                    bytes_per_sec: 900,
                },
                IoRate {
                    iops_per_sec: 14,
                    bytes_per_sec: 135,
                },
                IoRate {
                    iops_per_sec: 70,
                    bytes_per_sec: 700,
                },
            ),
            IoRate {
                iops_per_sec: 14,
                bytes_per_sec: 200,
            }
        );
        assert_eq!(update_iops(20, 90, 14, 180, false), 14);
        assert_eq!(update_iops(20, 90, 14, 70, false), 20);
        assert_eq!(update_iops(20, 90, 14, 70, true), 30);
        assert_eq!(update_iops(80, 90, 14, 0, true), 90);
    }

    #[test]
    fn byte_feedback_reduces_unconditionally_and_increases_only_after_wait() {
        assert_eq!(update_dimension(80, 90, 14, 100, false), 70);
        assert_eq!(update_dimension(20, 90, 14, 70, false), 20);
        assert_eq!(update_dimension(20, 90, 14, 70, true), 40);
        assert_eq!(update_dimension(80, 90, 14, 0, true), 90);
        assert_eq!(update_dimension(20, 90, 14, 200, false), 14);
    }

    #[test]
    fn wait_reason_identifies_the_binding_dimension() {
        assert_eq!(
            DeviceIoLimiterWaitReason::from_dimensions(true, false),
            Some(DeviceIoLimiterWaitReason::Iops)
        );
        assert_eq!(
            DeviceIoLimiterWaitReason::from_dimensions(false, true),
            Some(DeviceIoLimiterWaitReason::Bandwidth)
        );
        assert_eq!(
            DeviceIoLimiterWaitReason::from_dimensions(true, true),
            Some(DeviceIoLimiterWaitReason::Both)
        );
        assert_eq!(
            DeviceIoLimiterWaitReason::from_dimensions(false, false),
            None
        );

        assert_eq!(
            DeviceIoLimiterWaitReason::from_pacing_waits(
                Duration::from_millis(2),
                Duration::from_millis(1)
            ),
            Some(DeviceIoLimiterWaitReason::Iops)
        );
        assert_eq!(
            DeviceIoLimiterWaitReason::from_pacing_waits(
                Duration::from_millis(1),
                Duration::from_millis(2)
            ),
            Some(DeviceIoLimiterWaitReason::Bandwidth)
        );
        assert_eq!(
            DeviceIoLimiterWaitReason::from_pacing_waits(
                Duration::from_millis(1),
                Duration::from_millis(1)
            ),
            Some(DeviceIoLimiterWaitReason::Both)
        );
        assert_eq!(
            DeviceIoLimiterWaitReason::from_pacing_waits(Duration::ZERO, Duration::ZERO),
            None
        );
    }

    #[test]
    fn rate_change_rescales_remaining_deadline() {
        let now = Instant::now();
        let mut pacer = LowPacer::new(now);
        let old = IoRate {
            iops_per_sec: 10,
            bytes_per_sec: 100,
        };
        pacer.commit(1, 10, old, now);
        let changed_at = now + Duration::from_millis(20);
        let new = IoRate {
            iops_per_sec: 20,
            bytes_per_sec: 200,
        };
        pacer.rescale(old, new, changed_at);
        assert_eq!(
            pacer.wait_for(1, 10, changed_at).unwrap().duration,
            Duration::from_millis(40)
        );

        let paused = IoRate::default();
        pacer.rescale(new, paused, changed_at);
        let resumed_at = changed_at + Duration::from_millis(1);
        pacer.rescale(paused, new, resumed_at);
        assert_eq!(
            pacer.wait_for(1, 10, resumed_at).unwrap().duration,
            Duration::from_millis(39)
        );
    }

    #[test]
    fn warm_up_preserves_pacing_debt_across_sessions() {
        let now = Instant::now();
        let mut state = DeviceIoLimiterState::new(now);
        state.capacity = Some(budget(100, 1_000));
        state.observed = Some(DeviceObservation {
            rate: IoRate::default(),
            observed_at: now,
            backlogged: false,
        });
        state.warm_up(now);
        state.pacer.commit(1, 0, state.low_rate, now);
        let deadline = state.pacer.next_iops;

        state.warm_up(now + Duration::from_millis(1));
        assert_eq!(state.pacer.next_iops, deadline);
    }

    #[test]
    fn first_session_uses_current_observed_headroom() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.activate(budget(100, 1_000));
        limiter.observe(70, 700, false);
        let low = limiter.begin_low().unwrap();
        assert_eq!(limiter.test_low_rate(), (14, 200));
        drop(low);
    }

    #[test]
    fn capacity_refresh_preserves_stable_low_rate() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        let capacity = budget(100, 1_000);
        limiter.activate(capacity);
        limiter.observe(0, 0, false);
        let low = limiter.begin_low().unwrap();
        limiter.observe(90, 900, false);
        assert_eq!(limiter.test_low_rate(), (14, 900));

        limiter.activate(capacity);
        assert_eq!(limiter.test_low_rate(), (14, 900));

        limiter.activate(budget(50, 500));
        assert_eq!(limiter.test_low_rate(), (14, 450));
        drop(low);
    }

    #[test]
    fn backlog_suppresses_growth_without_reducing_rate_on_zero_completions() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.activate(budget(100, 1_000));
        limiter.observe(0, 0, false);
        let low = limiter.begin_low().unwrap();
        assert_eq!(limiter.test_low_rate(), (14, 900));

        limiter.observe(70, 700, true);
        assert_eq!(limiter.test_low_rate(), (14, 900));
        for _ in 0..3 {
            limiter.state.lock().waited_since_observation = [true; 2];
            limiter.observe(0, 0, true);
            assert_eq!(limiter.test_low_rate(), (14, 900));
        }
        limiter.activate(budget(200, 2_000));
        assert_eq!(limiter.test_low_rate(), (27, 900));
        limiter.activate(budget(100, 1_000));
        assert_eq!(limiter.test_low_rate(), (27, 900));
        // Actual overload still contracts the rate while requests are in flight.
        limiter.observe(100, 1_000, true);
        assert_eq!(limiter.test_low_rate(), (24, 800));
        drop(low);
    }

    #[test]
    fn exceeded_dimensions_use_the_same_rate_update_as_local_overload() {
        for dimensions in [[true, false], [false, true], [true, true]] {
            let cloud = Arc::new(DeviceIoLimiter::new());
            let local = Arc::new(DeviceIoLimiter::new());
            let mut sessions = Vec::new();
            for limiter in [&cloud, &local] {
                limiter.activate(budget(1_000, 10_000));
                limiter.observe(0, 0, false);
                sessions.push(limiter.begin_low().unwrap());
                // Grow into spare capacity so contraction in either dimension
                // can be distinguished from merely remaining at the floor.
                for _ in 0..5 {
                    limiter.state.lock().waited_since_observation = [true; 2];
                    limiter.observe(0, 0, false);
                }
            }
            let before = cloud.test_low_rate();
            cloud.set_exceeded(dimensions, Duration::from_secs(6));
            for _ in 0..3 {
                cloud.observe(0, 0, false);
                local.observe(
                    if dimensions[0] { 1_000 } else { 0 },
                    if dimensions[1] { 10_000 } else { 0 },
                    false,
                );
                assert_eq!(cloud.test_low_rate(), local.test_low_rate());
            }
            let after = cloud.test_low_rate();
            assert_eq!(after.0 < before.0, dimensions[0]);
            assert_eq!(after.1 < before.1, dimensions[1]);
            assert!(after.0 > 0 && after.1 > 0);
            // An exceeded signal does not independently block Low admission.
            assert!(sessions[0].reserve_low(1, 1));
            assert_eq!(cloud.state.lock().observed.unwrap().rate, IoRate::default());
        }
    }

    #[test]
    fn exceeded_expiry_and_clear_restore_local_feedback_without_resetting_rate() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.activate(budget(100, 1_000));
        limiter.observe(0, 0, false);
        limiter.set_exceeded([false, true], Duration::from_millis(50));
        let _low = limiter.begin_low().unwrap();
        assert_eq!(limiter.test_low_rate(), (14, 135));
        let expires_at = limiter.state.lock().exceeded.unwrap().expires_at;
        let now = expires_at + Duration::from_millis(1);
        limiter.state.lock().waited_since_observation = [true; 2];
        limiter.observe_at(0, 0, false, now, now);
        assert_eq!(limiter.test_low_rate(), (21, 900));
        limiter.set_exceeded([true; 2], Duration::from_secs(6));
        limiter.set_exceeded([false; 2], Duration::from_secs(6));
        assert!(!limiter.test_exceeded());
        assert_eq!(limiter.test_low_rate(), (21, 900));
    }

    #[test]
    fn exceeded_does_not_refresh_missing_feedback_or_override_fallback() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.activate(budget(100, 1_000));
        limiter.set_exceeded([true; 2], Duration::from_secs(6));
        let low = limiter.begin_low().unwrap();
        assert!(!limiter.test_has_observation());
        assert_eq!(limiter.test_low_rate(), (0, 0));
        assert!(limiter.fall_back_to_static_low());
        assert!(low.reserve_low(1, 1));
        assert_eq!(limiter.test_low_rate(), (14, 135));
        limiter.observe(0, 0, true);
        assert_eq!(limiter.test_low_rate(), (14, 135));
        limiter.deactivate();
        assert!(!limiter.test_exceeded());
    }

    #[test]
    fn static_low_fallback_keeps_progress_and_recovers_from_valid_feedback() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.activate(budget(100, 1_000));
        assert!(limiter.fall_back_to_static_low());
        assert!(!limiter.fall_back_to_static_low());
        assert_eq!(limiter.test_low_rate(), (14, 135));
        limiter.clear_observation();
        assert_eq!(limiter.test_low_rate(), (14, 135));

        let low = limiter.begin_low().unwrap();
        assert!(low.reserve_low(1, 1));
        limiter.activate(budget(200, 2_000));
        assert_eq!(limiter.test_low_rate(), (27, 270));

        limiter.observe(0, 0, false);
        assert_eq!(limiter.test_low_rate(), (27, 1_800));
    }

    #[test]
    fn static_low_fallback_wakes_feedback_waiter() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.activate(budget(100, 1_000));
        let low = limiter.begin_low().unwrap();
        let (tx, rx) = mpsc::channel();
        let thread_limiter = Arc::clone(&limiter);
        let handle = thread::spawn(move || tx.send(low.reserve_low(1, 1)).unwrap());
        wait_until(|| thread_limiter.test_waited() == [true, true]);

        assert!(limiter.fall_back_to_static_low());

        assert!(rx.recv_timeout(Duration::from_secs(1)).unwrap());
        assert_eq!(limiter.test_low_rate(), (14, 135));
        handle.join().unwrap();
    }

    #[test]
    fn static_low_reservations_are_paced_and_capacity_refresh_rescales_debt() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.activate(budget(1, 1_000));
        assert!(limiter.fall_back_to_static_low());
        let low = limiter.begin_low().unwrap();
        assert!(low.reserve_low(1, 0));
        let deadline_before = limiter.state.lock().pacer.next_iops;

        let (tx, rx) = mpsc::channel();
        let thread_limiter = Arc::clone(&limiter);
        let handle = thread::spawn(move || tx.send(low.reserve_low(1, 0)).unwrap());
        wait_until(|| thread_limiter.test_waited()[0]);
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));

        limiter.activate(budget(10, 1_000));
        let deadline_after = limiter.state.lock().pacer.next_iops;
        assert!(
            deadline_after < deadline_before,
            "capacity increase should shorten pacing debt"
        );
        assert_eq!(limiter.test_low_rate(), (2, 135));
        assert!(rx.recv_timeout(Duration::from_secs(1)).unwrap());
        handle.join().unwrap();
    }

    #[test]
    fn eligible_iops_reservation_bypasses_bytes_waiter() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.activate(budget(100, 1));
        assert!(limiter.fall_back_to_static_low());
        let bytes_low = limiter.begin_low().unwrap();
        let iops_low = limiter.begin_low().unwrap();

        // Leave long-lived byte debt so the waiter cannot complete merely due
        // to scheduler delay while the independent IOPS reservation is tested.
        assert!(bytes_low.reserve_low(0, 10));
        let (bytes_tx, bytes_rx) = mpsc::channel();
        let thread_limiter = Arc::clone(&limiter);
        let bytes_handle =
            thread::spawn(move || bytes_tx.send(bytes_low.reserve_low(0, 1)).unwrap());
        wait_until(|| thread_limiter.test_waited() == [false, true]);

        let (iops_tx, iops_rx) = mpsc::channel();
        let iops_handle = thread::spawn(move || iops_tx.send(iops_low.reserve_low(1, 0)).unwrap());
        assert!(iops_rx.recv_timeout(Duration::from_secs(1)).unwrap());
        assert!(matches!(bytes_rx.try_recv(), Err(TryRecvError::Empty)));

        limiter.deactivate();
        assert!(!bytes_rx.recv_timeout(Duration::from_secs(1)).unwrap());
        bytes_handle.join().unwrap();
        iops_handle.join().unwrap();
    }

    #[test]
    fn delayed_observation_is_rejected_without_leaving_static_fallback() {
        let limiter = DeviceIoLimiter::new();
        limiter.activate(budget(100, 1_000));
        assert!(limiter.fall_back_to_static_low());
        let now = Instant::now();
        let expired_at = now.checked_sub(DEVICE_IO_OBSERVATION_TTL).unwrap();

        assert!(!limiter.observe_at(0, 0, false, expired_at, now));

        let state = limiter.state.lock();
        assert!(state.static_low_fallback);
        assert!(state.observed.is_none());
        assert_eq!(state.low_rate, budget(100, 1_000).low_floor());
    }

    #[test]
    fn fresh_observation_preserves_source_timestamp() {
        let limiter = DeviceIoLimiter::new();
        limiter.activate(budget(100, 1_000));
        let now = Instant::now();
        let age = Duration::from_millis(400);
        let observed_at = now.checked_sub(age).unwrap();

        assert!(limiter.observe_at(0, 0, false, observed_at, now));

        let state = limiter.state.lock();
        assert_eq!(state.observed.unwrap().observed_at, observed_at);
        assert_eq!(
            state.observation_expires_in(now),
            Some(DEVICE_IO_OBSERVATION_TTL - age)
        );
    }

    #[test]
    fn stale_observation_pauses_until_feedback_recovers() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.activate(budget(100, 1_000));
        let stale_at = Instant::now()
            .checked_sub(DEVICE_IO_OBSERVATION_TTL + Duration::from_millis(1))
            .unwrap();
        assert!(limiter.observe_at(0, 0, false, stale_at, stale_at));
        let low = limiter.begin_low().unwrap();
        assert!(!limiter.test_has_observation());

        let (tx, rx) = mpsc::channel();
        let thread_limiter = Arc::clone(&limiter);
        let handle = thread::spawn(move || tx.send(low.reserve_low(1, 1)).unwrap());
        wait_until(|| thread_limiter.test_waited() == [true, true]);
        limiter.observe(0, 0, false);
        assert!(rx.recv_timeout(Duration::from_secs(1)).unwrap());
        handle.join().unwrap();
    }

    #[test]
    fn missing_observation_keeps_low_waiting_and_deactivate_falls_back() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.activate(budget(100, 1_000));
        limiter.observe(90, 900, false);
        let low = limiter.begin_low().unwrap();
        limiter.clear_observation();

        let (tx, rx) = mpsc::channel();
        let thread_limiter = Arc::clone(&limiter);
        let handle = thread::spawn(move || tx.send(low.reserve_low(1, 1)).unwrap());
        wait_until(|| thread_limiter.test_waited() == [true, true]);
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        limiter.deactivate();
        assert!(!rx.recv_timeout(Duration::from_secs(1)).unwrap());
        handle.join().unwrap();
    }

    #[test]
    fn observation_without_capacity_is_ignored() {
        let limiter = DeviceIoLimiter::new();
        limiter.observe(10, 100, false);

        assert!(!limiter.test_has_observation());
    }

    #[test]
    fn capacity_without_observation_still_creates_fail_closed_session() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.activate(budget(100, 1_000));
        assert!(limiter.is_active());
        assert!(limiter.begin_low().is_some());
    }

    #[test]
    fn manual_low_rate_works_without_provider_capacity() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.set_manual_low_rate(Some((100, 1_000)));

        assert!(limiter.is_active());
        assert_eq!(limiter.test_low_rate(), (100, 1_000));
        let low = limiter.begin_low().unwrap();
        assert!(low.reserve_low(1, 1));

        limiter.clear_observation();
        assert_eq!(limiter.test_low_rate(), (100, 1_000));

        assert!(!limiter.fall_back_to_static_low());
        assert_eq!(limiter.test_low_rate(), (100, 1_000));
        assert!(low.reserve_low(1, 1));

        limiter.set_manual_low_rate(None);
        assert!(!limiter.is_active());
        assert!(!low.reserve_low(1, 1));
    }

    #[test]
    fn provider_deactivation_resumes_manual_low_rate() {
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.set_manual_low_rate(Some((10, 100)));
        limiter.activate(budget(100, 1_000));
        limiter.observe(90, 900, false);
        let low = limiter.begin_low().unwrap();
        assert_ne!(limiter.test_low_rate(), (10, 100));
        limiter.clear_observation();

        let (tx, rx) = mpsc::channel();
        let thread_limiter = Arc::clone(&limiter);
        let handle = thread::spawn(move || tx.send(low.reserve_low(1, 1)).unwrap());
        wait_until(|| thread_limiter.test_waited() == [true, true]);

        limiter.deactivate();

        assert!(limiter.is_active());
        assert_eq!(limiter.test_low_rate(), (10, 100));
        assert!(rx.recv_timeout(Duration::from_secs(1)).unwrap());
        handle.join().unwrap();
    }
}
