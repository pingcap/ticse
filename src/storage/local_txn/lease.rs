// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cell::Cell,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use arc_swap::ArcSwapOption;
use crossbeam::utils::CachePadded;
use futures_timer::Delay;
use pd_client::{IdRange, PdClient};
use txn_types::{TSO_PHYSICAL_SHIFT_BITS, TimeStamp};

use super::{
    Error, LeaseBudget, LeaseGrant, LeaseKind, LeaseValidation, MeasurementEpoch, Result,
    metrics::LOCAL_TXN_LEASE_TOTAL,
};
use crate::storage::config::LocalTransactionConfig;

const PREFETCHING: u8 = 1;
const MEASURING: u8 = 1 << 1;
const STARTING_MEASUREMENT: u8 = 1 << 2;
const STOPPING_MEASUREMENT: u8 = 1 << 3;
const LEASE_STRIPE_COUNT: usize = 16;
const TIMESTAMP_PREFETCH_MAX_ATTEMPTS: usize = 5;
const TIMESTAMP_PREFETCH_RETRY_INTERVAL: Duration = Duration::from_millis(10);
static NEXT_LEASE_SET_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Default)]
struct LocalLeaseStripe {
    lease_set_id: u64,
    stripe: usize,
}

thread_local! {
    static LOCAL_LEASE_STRIPE: Cell<LocalLeaseStripe> = Cell::new(LocalLeaseStripe::default());
}

#[derive(Clone, Copy, Debug)]
struct TimestampWindow {
    first: TimeStamp,
    last: TimeStamp,
    value_end: u64,
}

struct TimestampLeaseSet {
    windows: Box<[TimestampWindow]>,
    cursor: CachePadded<AtomicU64>,
    commit_ceiling: TimeStamp,
    total_values: u64,
}

impl TimestampLeaseSet {
    fn allocate(&self, value_count: u64) -> Result<TimeStamp> {
        let value = self.cursor.fetch_add(value_count, Ordering::Relaxed);
        if value
            .checked_add(value_count)
            .is_none_or(|end| end > self.total_values)
        {
            self.cursor.fetch_min(self.total_values, Ordering::Relaxed);
            return Err(Error::LeaseExhausted {
                kind: LeaseKind::Timestamp,
            });
        }
        let window_index = self
            .windows
            .partition_point(|window| value >= window.value_end);
        let window = self
            .windows
            .get(window_index)
            .expect("reserved timestamp value has a containing window");
        let previous_end = window_index
            .checked_sub(1)
            .map_or(0, |index| self.windows[index].value_end);
        let timestamp = window
            .first
            .into_inner()
            .checked_add(value - previous_end)
            .map(TimeStamp::new)
            .expect("validated timestamp window contains every reserved value");
        LOCAL_TXN_LEASE_TOTAL.timestamp.allocate.inc();
        Ok(timestamp)
    }

    fn allocate_grant(&self, generation: u64, value_count: u64) -> Result<LeaseGrant> {
        let start_ts = self.allocate(value_count)?;
        debug_assert!(start_ts < self.commit_ceiling);
        Ok(LeaseGrant::new(start_ts, self.commit_ceiling, generation))
    }
}

#[derive(Clone, Copy, Debug)]
struct IdWindow {
    first: u64,
    last: u64,
    value_end: u64,
}

struct IdLeaseSet {
    windows: Box<[IdWindow]>,
    cursors: [CachePadded<AtomicU64>; LEASE_STRIPE_COUNT],
    stripe_ends: [u64; LEASE_STRIPE_COUNT],
    total_values: u64,
}

impl IdLeaseSet {
    fn allocate(&self, preferred_stripe: usize) -> Result<u64> {
        let value = allocate_striped(&self.cursors, &self.stripe_ends, preferred_stripe).ok_or(
            Error::LeaseExhausted {
                kind: LeaseKind::ObjectId,
            },
        )?;
        let window_index = self
            .windows
            .partition_point(|window| value >= window.value_end);
        let window = self
            .windows
            .get(window_index)
            .expect("reserved object ID has a containing window");
        let previous_end = window_index
            .checked_sub(1)
            .map_or(0, |index| self.windows[index].value_end);
        let id = window
            .first
            .checked_add(value - previous_end)
            .expect("validated ID window contains every reserved value");
        debug_assert!(id <= window.last);
        LOCAL_TXN_LEASE_TOTAL.object_id.allocate.inc();
        Ok(id)
    }
}

pub(super) struct LeaseSet {
    allocation_id: u64,
    next_stripe: AtomicUsize,
    generation: u64,
    timestamps: TimestampLeaseSet,
    ids: IdLeaseSet,
}

impl LeaseSet {
    fn local_stripe(&self) -> usize {
        LOCAL_LEASE_STRIPE.with(|local| {
            let current = local.get();
            if current.lease_set_id == self.allocation_id {
                return current.stripe;
            }
            let stripe = self.next_stripe.fetch_add(1, Ordering::Relaxed) % LEASE_STRIPE_COUNT;
            local.set(LocalLeaseStripe {
                lease_set_id: self.allocation_id,
                stripe,
            });
            stripe
        })
    }

    fn budget(&self) -> LeaseBudget {
        LeaseBudget {
            timestamp_values: self.timestamps.total_values,
            object_ids: self.ids.total_values,
        }
    }

    fn last_timestamp(&self) -> TimeStamp {
        self.timestamps
            .windows
            .last()
            .expect("installed timestamp windows are non-empty")
            .last
    }

    fn last_id(&self) -> u64 {
        self.ids
            .windows
            .last()
            .expect("installed ID windows are non-empty")
            .last
    }
}

pub(super) struct LeaseManager {
    pd_client: Arc<dyn PdClient>,
    config: LocalTransactionConfig,
    installed: ArcSwapOption<LeaseSet>,
    activity: AtomicU8,
    install_generation: AtomicU64,
    measurement_generation: AtomicU64,
    measurement_valid: AtomicBool,
    measurement_refills: AtomicU64,
}

impl LeaseManager {
    pub(super) fn new(pd_client: Arc<dyn PdClient>, config: LocalTransactionConfig) -> Self {
        Self {
            pd_client,
            config,
            installed: ArcSwapOption::empty(),
            activity: AtomicU8::new(0),
            install_generation: AtomicU64::new(0),
            measurement_generation: AtomicU64::new(0),
            measurement_valid: AtomicBool::new(false),
            measurement_refills: AtomicU64::new(0),
        }
    }

    pub(super) async fn prefetch_with<F>(&self, install: F) -> Result<LeaseBudget>
    where
        F: FnOnce(Arc<LeaseSet>) -> Result<LeaseBudget>,
    {
        let previous_activity = self
            .activity
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |activity| {
                (activity & (PREFETCHING | STARTING_MEASUREMENT) == 0)
                    .then_some(activity | PREFETCHING)
            })
            .map_err(|_| Error::PrefetchInProgress)?;
        let _guard = PrefetchGuard {
            activity: &self.activity,
        };
        if previous_activity & MEASURING != 0 {
            self.measurement_refills.fetch_add(1, Ordering::Relaxed);
            self.measurement_valid.store(false, Ordering::Release);
            LOCAL_TXN_LEASE_TOTAL.timestamp.refill.inc();
            LOCAL_TXN_LEASE_TOTAL.object_id.refill.inc();
        }

        let installed = self.installed.load();
        let previous_timestamp = installed.as_ref().map(|leases| leases.last_timestamp());
        let previous_id = installed.as_ref().map(|leases| leases.last_id());
        drop(installed);

        let mut timestamp_windows = Vec::with_capacity(self.config.timestamp_lease_windows);
        let mut timestamp_values = 0;
        let mut last_timestamp = previous_timestamp;
        for _ in 0..self.config.timestamp_lease_windows {
            LOCAL_TXN_LEASE_TOTAL.timestamp.prefetch.inc();
            let upper = self.prefetch_timestamp_window().await?;
            let window = timestamp_window(
                upper,
                self.config.timestamp_lease_count,
                last_timestamp,
                timestamp_values,
            )?;
            timestamp_values = window.value_end;
            last_timestamp = Some(window.last);
            timestamp_windows.push(window);
        }

        let mut id_windows = Vec::with_capacity(self.config.id_lease_windows);
        let mut id_values = 0;
        let mut last_id = previous_id;
        for _ in 0..self.config.id_lease_windows {
            LOCAL_TXN_LEASE_TOTAL.object_id.prefetch.inc();
            let range = self
                .pd_client
                .alloc_id_range(self.config.id_lease_count)
                .map_err(Error::from)?;
            let window = id_window(range, last_id, id_values)?;
            id_values = window.value_end;
            last_id = Some(window.last);
            id_windows.push(window);
        }

        let generation = self
            .install_generation
            .load(Ordering::Acquire)
            .checked_add(1)
            .ok_or(Error::InvalidLease {
                kind: LeaseKind::Timestamp,
                reason: LeaseValidation::Overflow,
            })?;
        let allocation_id = NEXT_LEASE_SET_ID
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| Error::InvalidLease {
                kind: LeaseKind::Timestamp,
                reason: LeaseValidation::Overflow,
            })?;
        let (id_cursors, id_stripe_ends) = striped_cursors(id_values);
        let commit_ceiling = timestamp_windows
            .last()
            .expect("configured timestamp windows are non-empty")
            .last;
        let leases = Arc::new(LeaseSet {
            allocation_id,
            next_stripe: AtomicUsize::new(0),
            generation,
            timestamps: TimestampLeaseSet {
                windows: timestamp_windows.into_boxed_slice(),
                cursor: CachePadded::new(AtomicU64::new(0)),
                commit_ceiling,
                total_values: timestamp_values,
            },
            ids: IdLeaseSet {
                windows: id_windows.into_boxed_slice(),
                cursors: id_cursors,
                stripe_ends: id_stripe_ends,
                total_values: id_values,
            },
        });
        install(leases)
    }

    /// Retries only failures for which abandoning a possibly reserved TSO
    /// range and requesting a new one is safe.
    async fn prefetch_timestamp_window(&self) -> Result<TimeStamp> {
        for attempt in 1..=TIMESTAMP_PREFETCH_MAX_ATTEMPTS {
            match self
                .pd_client
                .batch_get_tso(self.config.timestamp_lease_count)
                .await
            {
                Ok(timestamp) => return Ok(timestamp),
                Err(error) if error.retryable() && attempt < TIMESTAMP_PREFETCH_MAX_ATTEMPTS => {
                    Delay::new(TIMESTAMP_PREFETCH_RETRY_INTERVAL).await;
                }
                Err(error) => return Err(Error::from(error)),
            }
        }
        unreachable!("timestamp prefetch attempts are non-empty")
    }

    pub(super) fn install(&self, leases: Arc<LeaseSet>) -> Result<LeaseBudget> {
        let generation = leases.generation;
        let budget = leases.budget();
        self.installed.store(Some(leases));
        self.install_generation.store(generation, Ordering::Release);
        LOCAL_TXN_LEASE_TOTAL.timestamp.install.inc();
        LOCAL_TXN_LEASE_TOTAL.object_id.install.inc();
        Ok(budget)
    }

    #[cfg(test)]
    async fn prefetch(&self) -> Result<LeaseBudget> {
        self.prefetch_with(|leases| self.install(leases)).await
    }

    pub(super) fn allocate_timestamp(&self) -> Result<LeaseGrant> {
        let leases = self.installed.load();
        let leases = leases.as_ref().ok_or(Error::LeaseUnavailable {
            kind: LeaseKind::Timestamp,
        })?;
        leases.timestamps.allocate_grant(leases.generation, 2)
    }

    pub(super) fn allocate_local_timestamp(&self) -> Result<LeaseGrant> {
        let leases = self.installed.load();
        let leases = leases.as_ref().ok_or(Error::LeaseUnavailable {
            kind: LeaseKind::Timestamp,
        })?;
        leases.timestamps.allocate_grant(leases.generation, 1)
    }

    pub(super) fn allocate_id(&self) -> Result<u64> {
        let leases = self.installed.load();
        let leases = leases.as_ref().ok_or(Error::LeaseUnavailable {
            kind: LeaseKind::ObjectId,
        })?;
        leases.ids.allocate(leases.local_stripe())
    }

    pub(super) fn start_measurement(&self) -> Result<MeasurementEpoch> {
        if !self.config.measurement_enabled {
            return Err(Error::MeasurementDisabled);
        }
        if self.installed.load().is_none() {
            return Err(Error::LeaseUnavailable {
                kind: LeaseKind::Timestamp,
            });
        }
        self.activity
            .compare_exchange(0, STARTING_MEASUREMENT, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| Error::MeasurementActive)?;
        self.measurement_refills.store(0, Ordering::Relaxed);
        self.measurement_valid.store(true, Ordering::Release);
        let generation = match self.measurement_generation.fetch_update(
            Ordering::AcqRel,
            Ordering::Acquire,
            |generation| generation.checked_add(1),
        ) {
            Ok(generation) => generation + 1,
            Err(_) => {
                self.activity.store(0, Ordering::Release);
                return Err(Error::MeasurementEpochMismatch);
            }
        };
        self.activity.store(MEASURING, Ordering::Release);
        Ok(MeasurementEpoch(generation))
    }

    pub(super) fn stop_measurement(&self, epoch: MeasurementEpoch) -> Result<(bool, u64)> {
        if epoch.generation() != self.measurement_generation.load(Ordering::Acquire) {
            return Err(Error::MeasurementEpochMismatch);
        }
        self.activity
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |activity| {
                (activity & MEASURING != 0)
                    .then_some((activity & !MEASURING) | STOPPING_MEASUREMENT)
            })
            .map_err(|_| Error::MeasurementEpochMismatch)?;
        let lease_refills = self.measurement_refills.load(Ordering::Relaxed);
        let measurement_valid =
            self.measurement_valid.load(Ordering::Acquire) && lease_refills == 0;
        self.activity
            .fetch_and(!STOPPING_MEASUREMENT, Ordering::Release);
        Ok((measurement_valid, lease_refills))
    }

    pub(super) fn evidence(&self) -> (u64, bool, u64) {
        loop {
            let activity = self.activity.load(Ordering::Acquire);
            if activity & (STARTING_MEASUREMENT | STOPPING_MEASUREMENT) != 0 {
                std::hint::spin_loop();
                continue;
            }
            let generation = self.measurement_generation.load(Ordering::Acquire);
            let lease_refills = self.measurement_refills.load(Ordering::Relaxed);
            let measurement_valid =
                self.measurement_valid.load(Ordering::Acquire) && lease_refills == 0;
            if self.activity.load(Ordering::Acquire) == activity
                && self.measurement_generation.load(Ordering::Acquire) == generation
            {
                return (generation, measurement_valid, lease_refills);
            }
        }
    }
}

struct PrefetchGuard<'a> {
    activity: &'a AtomicU8,
}

impl Drop for PrefetchGuard<'_> {
    fn drop(&mut self) {
        self.activity.fetch_and(!PREFETCHING, Ordering::Release);
    }
}

fn striped_cursors(
    total: u64,
) -> (
    [CachePadded<AtomicU64>; LEASE_STRIPE_COUNT],
    [u64; LEASE_STRIPE_COUNT],
) {
    let base = total / LEASE_STRIPE_COUNT as u64;
    let remainder = total % LEASE_STRIPE_COUNT as u64;
    let mut next = 0_u64;
    let starts = std::array::from_fn(|stripe| {
        let start = next;
        next += base + u64::from((stripe as u64) < remainder);
        CachePadded::new(AtomicU64::new(start))
    });
    next = 0;
    let ends = std::array::from_fn(|stripe| {
        next += base + u64::from((stripe as u64) < remainder);
        next
    });
    debug_assert_eq!(next, total);
    (starts, ends)
}

fn allocate_striped(
    cursors: &[CachePadded<AtomicU64>; LEASE_STRIPE_COUNT],
    ends: &[u64; LEASE_STRIPE_COUNT],
    preferred_stripe: usize,
) -> Option<u64> {
    for offset in 0..LEASE_STRIPE_COUNT {
        let stripe = (preferred_stripe + offset) % LEASE_STRIPE_COUNT;
        let value = cursors[stripe].fetch_add(1, Ordering::Relaxed);
        if value < ends[stripe] {
            return Some(value);
        }
        cursors[stripe].fetch_min(ends[stripe], Ordering::Relaxed);
    }
    None
}

fn timestamp_window(
    upper: TimeStamp,
    count: u32,
    previous_last: Option<TimeStamp>,
    previous_value_end: u64,
) -> Result<TimestampWindow> {
    if count == 0 || !count.is_multiple_of(2) || u64::from(count) >= (1 << TSO_PHYSICAL_SHIFT_BITS)
    {
        return Err(Error::InvalidLease {
            kind: LeaseKind::Timestamp,
            reason: LeaseValidation::Count,
        });
    }
    if upper.is_zero() {
        return Err(Error::InvalidLease {
            kind: LeaseKind::Timestamp,
            reason: LeaseValidation::Endpoint,
        });
    }
    let first_logical =
        upper
            .logical()
            .checked_sub(u64::from(count - 1))
            .ok_or(Error::InvalidLease {
                kind: LeaseKind::Timestamp,
                reason: LeaseValidation::Underflow,
            })?;
    let first = TimeStamp::compose(upper.physical(), first_logical);
    if first.is_zero() {
        return Err(Error::InvalidLease {
            kind: LeaseKind::Timestamp,
            reason: LeaseValidation::Endpoint,
        });
    }
    if previous_last.is_some_and(|previous| previous >= first) {
        return Err(Error::InvalidLease {
            kind: LeaseKind::Timestamp,
            reason: LeaseValidation::NonMonotonic,
        });
    }
    let value_end =
        previous_value_end
            .checked_add(u64::from(count))
            .ok_or(Error::InvalidLease {
                kind: LeaseKind::Timestamp,
                reason: LeaseValidation::Overflow,
            })?;
    Ok(TimestampWindow {
        first,
        last: upper,
        value_end,
    })
}

fn id_window(range: IdRange, previous_last: Option<u64>, previous_end: u64) -> Result<IdWindow> {
    if previous_last.is_some_and(|previous| previous >= range.first()) {
        return Err(Error::InvalidLease {
            kind: LeaseKind::ObjectId,
            reason: LeaseValidation::NonMonotonic,
        });
    }
    let value_end = previous_end
        .checked_add(range.count())
        .ok_or(Error::InvalidLease {
            kind: LeaseKind::ObjectId,
            reason: LeaseValidation::Overflow,
        })?;
    Ok(IdWindow {
        first: range.first(),
        last: range.last(),
        value_end,
    })
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Barrier, Mutex},
        time::{Duration, Instant},
    };

    use futures::{FutureExt, executor::block_on, future};
    use security::GetSecurityManager;

    use super::*;

    struct MockPdClient {
        next_timestamp: AtomicU64,
        next_id: AtomicU64,
        calls: AtomicU64,
        fail_on_call: AtomicU64,
        fail_from_call: AtomicU64,
        call_kinds: Mutex<Vec<LeaseKind>>,
    }

    impl MockPdClient {
        fn new() -> Self {
            Self {
                next_timestamp: AtomicU64::new(TimeStamp::compose(1, 0).into_inner()),
                next_id: AtomicU64::new(1),
                calls: AtomicU64::new(0),
                fail_on_call: AtomicU64::new(0),
                fail_from_call: AtomicU64::new(0),
                call_kinds: Mutex::new(Vec::new()),
            }
        }

        fn begin_call(&self, kind: LeaseKind) -> pd_client::Result<()> {
            self.call_kinds.lock().unwrap().push(kind);
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let fail_from_call = self.fail_from_call.load(Ordering::SeqCst);
            if self.fail_on_call.load(Ordering::SeqCst) == call
                || (fail_from_call != 0 && call >= fail_from_call)
            {
                return Err(pd_client::Error::ChannelDrop);
            }
            Ok(())
        }
    }

    impl GetSecurityManager for MockPdClient {}

    impl PdClient for MockPdClient {
        fn batch_get_tso(&self, count: u32) -> pd_client::PdFuture<TimeStamp> {
            let result = self.begin_call(LeaseKind::Timestamp).map(|_| {
                let first = self
                    .next_timestamp
                    .fetch_add(u64::from(count), Ordering::SeqCst);
                TimeStamp::new(first + u64::from(count) - 1)
            });
            future::ready(result).boxed()
        }

        fn alloc_id_range(&self, count: u32) -> pd_client::Result<IdRange> {
            self.begin_call(LeaseKind::ObjectId)?;
            let first = self.next_id.fetch_add(u64::from(count), Ordering::SeqCst);
            Ok(IdRange::new(first, first + u64::from(count) - 1).unwrap())
        }
    }

    fn config(timestamp_count: u32, id_count: u32) -> LocalTransactionConfig {
        LocalTransactionConfig {
            enabled: true,
            measurement_enabled: true,
            timestamp_lease_windows: 2,
            timestamp_lease_count: timestamp_count,
            id_lease_windows: 2,
            id_lease_count: id_count,
            ..LocalTransactionConfig::default()
        }
    }

    #[test]
    fn prefetch_is_sequential_and_installs_complete_windows() {
        let pd = Arc::new(MockPdClient::new());
        let manager = LeaseManager::new(pd.clone(), config(4, 3));

        assert_eq!(
            block_on(manager.prefetch()).unwrap(),
            LeaseBudget {
                timestamp_values: 8,
                object_ids: 6,
            }
        );
        assert_eq!(
            *pd.call_kinds.lock().unwrap(),
            vec![
                LeaseKind::Timestamp,
                LeaseKind::Timestamp,
                LeaseKind::ObjectId,
                LeaseKind::ObjectId,
            ]
        );

        let grants = (0..4)
            .map(|_| manager.allocate_timestamp().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(grants[0].start_ts(), TimeStamp::compose(1, 0));
        assert_eq!(grants[0].max_commit_ts(), TimeStamp::compose(1, 7));
        assert_eq!(grants[2].start_ts(), TimeStamp::compose(1, 4));
        assert!(
            grants
                .iter()
                .all(|grant| grant.max_commit_ts() == TimeStamp::compose(1, 7))
        );
        let _ = manager.allocate_timestamp().unwrap_err();
        assert_eq!(
            (0..6)
                .map(|_| manager.allocate_id().unwrap())
                .collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5, 6]
        );
        let _ = manager.allocate_id().unwrap_err();
    }

    #[test]
    fn transient_timestamp_prefetch_failure_is_retried() {
        let pd = Arc::new(MockPdClient::new());
        pd.fail_on_call.store(1, Ordering::SeqCst);
        let manager = LeaseManager::new(pd.clone(), config(4, 3));

        assert_eq!(
            block_on(manager.prefetch()).unwrap(),
            LeaseBudget {
                timestamp_values: 8,
                object_ids: 6,
            }
        );
        assert_eq!(
            *pd.call_kinds.lock().unwrap(),
            vec![
                LeaseKind::Timestamp,
                LeaseKind::Timestamp,
                LeaseKind::Timestamp,
                LeaseKind::ObjectId,
                LeaseKind::ObjectId,
            ]
        );
    }

    #[test]
    fn failed_prefetch_does_not_replace_installed_budget() {
        let pd = Arc::new(MockPdClient::new());
        let manager = LeaseManager::new(pd.clone(), config(4, 3));
        block_on(manager.prefetch()).unwrap();
        let generation = manager.install_generation.load(Ordering::Acquire);
        let first = manager.allocate_timestamp().unwrap();

        pd.fail_from_call
            .store(pd.calls.load(Ordering::SeqCst) + 2, Ordering::SeqCst);
        let _ = block_on(manager.prefetch()).unwrap_err();
        assert_eq!(
            manager.install_generation.load(Ordering::Acquire),
            generation
        );
        assert_eq!(
            manager.allocate_timestamp().unwrap().generation(),
            first.generation()
        );
    }

    #[test]
    fn rejected_install_does_not_publish_a_fetched_budget() {
        let pd = Arc::new(MockPdClient::new());
        let manager = LeaseManager::new(pd, config(4, 3));
        block_on(manager.prefetch()).unwrap();
        let generation = manager.install_generation.load(Ordering::Acquire);

        assert!(matches!(
            block_on(manager.prefetch_with(|_| Err(Error::ShuttingDown))),
            Err(Error::ShuttingDown)
        ));
        assert_eq!(
            manager.install_generation.load(Ordering::Acquire),
            generation
        );
        assert_eq!(
            manager.allocate_timestamp().unwrap().generation(),
            generation
        );
    }

    #[test]
    fn timestamp_validation_handles_underflow_overlap_and_physical_rollover() {
        let _ = timestamp_window(TimeStamp::compose(1, 2), 4, None, 0).unwrap_err();
        let first = timestamp_window(TimeStamp::compose(1, 3), 4, None, 0).unwrap();
        let _ = timestamp_window(
            TimeStamp::compose(1, 5),
            4,
            Some(first.last),
            first.value_end,
        )
        .unwrap_err();
        let rollover = timestamp_window(
            TimeStamp::compose(2, 3),
            4,
            Some(first.last),
            first.value_end,
        )
        .unwrap();
        assert_eq!(rollover.first, TimeStamp::compose(2, 0));
        assert_eq!(rollover.value_end, 8);
    }

    #[test]
    fn measurement_refill_is_counted_before_dispatch_and_invalidates_epoch() {
        let pd = Arc::new(MockPdClient::new());
        let manager = LeaseManager::new(pd.clone(), config(4, 3));
        block_on(manager.prefetch()).unwrap();
        let epoch = manager.start_measurement().unwrap();

        pd.fail_from_call
            .store(pd.calls.load(Ordering::SeqCst) + 1, Ordering::SeqCst);
        let _ = block_on(manager.prefetch()).unwrap_err();
        let (valid, refills) = manager.stop_measurement(epoch).unwrap();
        assert!(!valid);
        assert_eq!(refills, 1);
    }

    #[test]
    fn measurement_requires_restart_only_enablement() {
        let pd = Arc::new(MockPdClient::new());
        let mut disabled = config(4, 3);
        disabled.measurement_enabled = false;
        let manager = LeaseManager::new(pd, disabled);
        block_on(manager.prefetch()).unwrap();

        assert!(matches!(
            manager.start_measurement(),
            Err(Error::MeasurementDisabled)
        ));
    }

    #[test]
    fn timestamp_and_id_allocation_meets_sixteen_reader_p99() {
        const READERS: usize = 16;
        const WARMUP_GRANTS_PER_READER: usize = 128;
        const MEASURED_GRANTS_PER_READER: usize = 2_000;
        const GRANTS_PER_READER: usize = WARMUP_GRANTS_PER_READER + MEASURED_GRANTS_PER_READER;
        const TOTAL_GRANTS: usize = READERS * GRANTS_PER_READER;

        let pd = Arc::new(MockPdClient::new());
        let mut config = config((TOTAL_GRANTS * 2) as u32, TOTAL_GRANTS as u32);
        config.timestamp_lease_windows = 1;
        config.id_lease_windows = 1;
        let manager = Arc::new(LeaseManager::new(pd, config));
        block_on(manager.prefetch()).unwrap();
        let barrier = Arc::new(Barrier::new(READERS));

        let handles = (0..READERS)
            .map(|_| {
                let manager = manager.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let mut grants = Vec::with_capacity(GRANTS_PER_READER);
                    let mut timestamp_latencies = Vec::with_capacity(MEASURED_GRANTS_PER_READER);
                    let mut id_latencies = Vec::with_capacity(MEASURED_GRANTS_PER_READER);
                    barrier.wait();
                    for index in 0..GRANTS_PER_READER {
                        let started = Instant::now();
                        let timestamp = manager.allocate_timestamp().unwrap();
                        let elapsed = started.elapsed();
                        if index >= WARMUP_GRANTS_PER_READER {
                            timestamp_latencies.push(elapsed);
                        }
                        let started = Instant::now();
                        let id = manager.allocate_id().unwrap();
                        let elapsed = started.elapsed();
                        if index >= WARMUP_GRANTS_PER_READER {
                            id_latencies.push(elapsed);
                        }
                        grants.push((timestamp.start_ts().into_inner(), id));
                    }
                    (grants, timestamp_latencies, id_latencies)
                })
            })
            .collect::<Vec<_>>();
        let mut grants = Vec::with_capacity(TOTAL_GRANTS);
        let mut timestamp_latencies = Vec::with_capacity(READERS * MEASURED_GRANTS_PER_READER);
        let mut id_latencies = Vec::with_capacity(READERS * MEASURED_GRANTS_PER_READER);
        for handle in handles {
            let (thread_grants, thread_timestamp_latencies, thread_id_latencies) =
                handle.join().unwrap();
            grants.extend(thread_grants);
            timestamp_latencies.extend(thread_timestamp_latencies);
            id_latencies.extend(thread_id_latencies);
        }
        let mut timestamps = grants
            .iter()
            .map(|(timestamp, _)| *timestamp)
            .collect::<Vec<_>>();
        let mut ids = grants.iter().map(|(_, id)| *id).collect::<Vec<_>>();
        timestamps.sort_unstable();
        timestamps.dedup();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(timestamps.len(), TOTAL_GRANTS);
        assert_eq!(ids.len(), TOTAL_GRANTS);
        let _ = manager.allocate_timestamp().unwrap_err();
        let _ = manager.allocate_id().unwrap_err();

        timestamp_latencies.sort_unstable();
        id_latencies.sort_unstable();
        let p99_index = (timestamp_latencies.len() * 99).div_ceil(100) - 1;
        eprintln!(
            "timestamp lease allocation P99 with {READERS} readers: {:?}",
            timestamp_latencies[p99_index]
        );
        assert!(
            timestamp_latencies[p99_index] <= Duration::from_micros(1),
            "timestamp lease allocation P99 {:?} exceeds 1us",
            timestamp_latencies[p99_index]
        );
        eprintln!(
            "object ID lease allocation P99 with {READERS} readers: {:?}",
            id_latencies[p99_index]
        );
        assert!(
            id_latencies[p99_index] <= Duration::from_micros(1),
            "object ID lease allocation P99 {:?} exceeds 1us",
            id_latencies[p99_index]
        );
    }

    #[test]
    fn concurrent_timestamp_allocation_preserves_real_time_order() {
        let pd = Arc::new(MockPdClient::new());
        let manager = Arc::new(LeaseManager::new(pd, config(64, 16)));
        block_on(manager.prefetch()).unwrap();

        let first_allocated = Arc::new(Barrier::new(2));
        let later_allocated = Arc::new(Barrier::new(2));
        let first_manager = manager.clone();
        let first_ready = first_allocated.clone();
        let later_ready = later_allocated.clone();
        let first = std::thread::spawn(move || {
            let first = first_manager.allocate_timestamp().unwrap();
            first_ready.wait();
            later_ready.wait();
            (first, first_manager.allocate_timestamp().unwrap())
        });

        first_allocated.wait();
        let later = manager.allocate_timestamp().unwrap();
        later_allocated.wait();
        let (first, after_later) = first.join().unwrap();

        assert!(first.start_ts() < later.start_ts());
        assert!(later.start_ts() < after_later.start_ts());
    }
}
