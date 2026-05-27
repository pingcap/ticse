// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashSet,
    sync::{Arc, Condvar, Mutex, RwLock},
    time::Duration,
};

use tikv_util::{config::ReadableSize, time::Limiter};

use crate::metrics::{
    ENGINE_IA_TO_STANDARD_TRANSITION_REGION_INFLIGHT,
    ENGINE_IA_TO_STANDARD_TRANSITION_REGION_PENDING,
    ENGINE_IA_TO_STANDARD_TRANSITION_REMOTE_READ_BYTES,
    ENGINE_IA_TO_STANDARD_TRANSITION_REMOTE_READ_THROTTLE_DURATION,
};

/// Per-store limiter for IA to Standard storage-class materialization.
///
/// Region permits bound how many regions can materialize concurrently, while
/// the remote-read limiter paces full-file loads from DFS at file granularity.
#[derive(Clone)]
pub struct IaToStandardTransitionLimiter {
    inner: Arc<IaToStandardTransitionLimiterInner>,
}

struct IaToStandardTransitionLimiterInner {
    region: Mutex<RegionLimitState>,
    region_ready: Condvar,
    remote_read: Limiter,
    wait_timeout: RwLock<Duration>,
}

struct RegionLimitState {
    max_regions: usize,
    active_regions: HashSet<u64>,
}

/// Holds one IA to Standard transition region permit until dropped.
pub struct IaToStandardTransitionRegionGuard {
    limiter: IaToStandardTransitionLimiter,
    region_id: u64,
    release_on_drop: bool,
}

impl IaToStandardTransitionLimiter {
    /// Creates a limiter with a per-store remote-read cap, region cap, and
    /// per-region wait timeout.
    pub fn new(max_throughput: ReadableSize, max_regions: usize, wait_timeout: Duration) -> Self {
        assert!(max_regions > 0, "max regions must be positive");
        assert!(!wait_timeout.is_zero(), "wait timeout must be positive");
        Self {
            inner: Arc::new(IaToStandardTransitionLimiterInner {
                region: Mutex::new(RegionLimitState {
                    max_regions,
                    active_regions: HashSet::default(),
                }),
                region_ready: Condvar::new(),
                remote_read: <Limiter>::builder(speed_limit(max_throughput))
                    .refill(Duration::from_millis(10))
                    .build(),
                wait_timeout: RwLock::new(wait_timeout),
            }),
        }
    }

    /// Blocks until the current store has capacity to run another transition
    /// region.
    ///
    /// Returns `None` when the same region already has an unresolved transition
    /// on this store.
    pub fn acquire_region(&self, region_id: u64) -> Option<IaToStandardTransitionRegionGuard> {
        let mut state = self.inner.region.lock().unwrap();
        if state.active_regions.contains(&region_id) {
            return None;
        }
        ENGINE_IA_TO_STANDARD_TRANSITION_REGION_PENDING.inc();
        while state.active_regions.len() >= state.max_regions {
            state = self.inner.region_ready.wait(state).unwrap();
            if state.active_regions.contains(&region_id) {
                ENGINE_IA_TO_STANDARD_TRANSITION_REGION_PENDING.dec();
                return None;
            }
        }
        ENGINE_IA_TO_STANDARD_TRANSITION_REGION_PENDING.dec();
        state.active_regions.insert(region_id);
        ENGINE_IA_TO_STANDARD_TRANSITION_REGION_INFLIGHT.inc();
        Some(IaToStandardTransitionRegionGuard {
            limiter: self.clone(),
            region_id,
            release_on_drop: true,
        })
    }

    /// Throttles one remote file read by the file size known before reading.
    pub async fn throttle_remote_read(&self, bytes: u64) {
        let duration = self.inner.remote_read.consume_duration(bytes as usize);
        if !duration.is_zero() {
            tokio::time::sleep(duration).await;
            ENGINE_IA_TO_STANDARD_TRANSITION_REMOTE_READ_THROTTLE_DURATION
                .inc_by(duration.as_secs_f64());
        }
        ENGINE_IA_TO_STANDARD_TRANSITION_REMOTE_READ_BYTES.inc_by(bytes);
    }

    /// Updates the per-store remote-read throughput cap. `0` means unlimited.
    pub fn update_max_throughput(&self, max_throughput: ReadableSize) {
        let speed_limit = speed_limit(max_throughput);
        let old_speed_limit = self.inner.remote_read.speed_limit();
        if speed_limit != old_speed_limit {
            info!(
                "update IA to Standard transition remote read limiter";
                "old_speed_limit" => old_speed_limit,
                "speed_limit" => speed_limit,
            );
            self.inner.remote_read.set_speed_limit(speed_limit);
        }
    }

    /// Updates the per-store transition region cap.
    ///
    /// Lowering the cap does not cancel existing regions; future acquires wait
    /// until inflight regions naturally drop below the new cap.
    pub fn update_max_regions(&self, max_regions: usize) {
        assert!(max_regions > 0, "max regions must be positive");
        let mut state = self.inner.region.lock().unwrap();
        let old_max_regions = state.max_regions;
        if old_max_regions != max_regions {
            state.max_regions = max_regions;
            info!(
                "update IA to Standard transition region limiter";
                "old_max_regions" => old_max_regions,
                "max_regions" => max_regions,
                "inflight_regions" => state.active_regions.len(),
            );
            self.inner.region_ready.notify_all();
        }
    }

    /// Updates the timeout used by subsequent transition regions.
    pub fn update_wait_timeout(&self, wait_timeout: Duration) {
        assert!(!wait_timeout.is_zero(), "wait timeout must be positive");
        let mut current = self.inner.wait_timeout.write().unwrap();
        if *current != wait_timeout {
            info!(
                "update IA to Standard transition wait timeout";
                "old_wait_timeout" => ?*current,
                "wait_timeout" => ?wait_timeout,
            );
            *current = wait_timeout;
        }
    }

    /// Returns the timeout to use for the next transition region.
    pub fn wait_timeout(&self) -> Duration {
        *self.inner.wait_timeout.read().unwrap()
    }

    fn release_region(&self, region_id: u64) -> bool {
        let mut state = self.inner.region.lock().unwrap();
        if !state.active_regions.remove(&region_id) {
            return false;
        }
        ENGINE_IA_TO_STANDARD_TRANSITION_REGION_INFLIGHT.dec();
        self.inner.region_ready.notify_all();
        true
    }

    #[cfg(test)]
    pub(crate) fn max_regions(&self) -> usize {
        self.inner.region.lock().unwrap().max_regions
    }

    #[cfg(test)]
    pub(crate) fn active_regions(&self) -> usize {
        self.inner.region.lock().unwrap().active_regions.len()
    }

    #[cfg(test)]
    pub(crate) fn remote_read_speed_limit(&self) -> f64 {
        self.inner.remote_read.speed_limit()
    }
}

impl Drop for IaToStandardTransitionRegionGuard {
    fn drop(&mut self) {
        if self.release_on_drop {
            self.limiter.release_region(self.region_id);
        }
    }
}

impl IaToStandardTransitionRegionGuard {
    /// Keeps the region counted as inflight after the schema worker returns.
    ///
    /// This is used when the raft proposal has already been accepted but the
    /// materialized storage class is not visible before the schema-worker wait
    /// timeout. The caller must move the guard to a watcher that drops it after
    /// observing success or stale schema.
    pub fn keep_inflight_after_timeout(self) -> Self {
        self
    }
}

fn speed_limit(max_throughput: ReadableSize) -> f64 {
    if max_throughput.0 == 0 {
        f64::INFINITY
    } else {
        max_throughput.0 as f64
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::mpsc, thread};

    use super::*;

    #[test]
    fn test_ia_to_standard_transition_lowering_max_regions_waits_for_inflight_to_drain() {
        let limiter =
            IaToStandardTransitionLimiter::new(ReadableSize::gb(1), 2, Duration::from_secs(60));
        let guard1 = limiter.acquire_region(1).unwrap();
        let guard2 = limiter.acquire_region(2).unwrap();
        let (tx, rx) = mpsc::channel();
        let worker_limiter = limiter.clone();
        let handle = thread::spawn(move || {
            let _guard = worker_limiter.acquire_region(3).unwrap();
            tx.send(()).unwrap();
        });

        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());

        limiter.update_max_regions(1);
        drop(guard1);
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());

        drop(guard2);
        rx.recv_timeout(Duration::from_secs(1)).unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn test_ia_to_standard_transition_skips_duplicate_region() {
        let limiter =
            IaToStandardTransitionLimiter::new(ReadableSize::mb(100), 4, Duration::from_secs(60));
        let _guard = limiter.acquire_region(1).unwrap();

        assert!(limiter.acquire_region(1).is_none());
        assert_eq!(limiter.active_regions(), 1);
    }

    #[test]
    fn test_ia_to_standard_transition_dynamic_updates() {
        let limiter =
            IaToStandardTransitionLimiter::new(ReadableSize::mb(100), 4, Duration::from_secs(60));

        limiter.update_max_throughput(ReadableSize(0));
        limiter.update_max_regions(2);
        limiter.update_wait_timeout(Duration::from_secs(120));

        assert_eq!(limiter.remote_read_speed_limit(), f64::INFINITY);
        assert_eq!(limiter.max_regions(), 2);
        assert_eq!(limiter.wait_timeout(), Duration::from_secs(120));
    }
}
