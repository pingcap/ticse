// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::{
    collections::{HashMap, hash_map::Entry},
    fs::File,
    io,
    io::Write,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use crossbeam_utils::CachePadded;
use parking_lot::{Mutex, RwLock};
use strum::EnumCount;
use tikv_util::time::Instant;

use super::{
    DeviceIoLimiter, IoBudget, IoOp, IoType,
    metrics::{init_device_io_limiter_wait_metrics, tls_collect_rate_limiter_request_wait},
};

const DEFAULT_REFILL_PERIOD: Duration = Duration::from_millis(10);
const DEFAULT_REFILLS_PER_SEC: usize = (1.0 / DEFAULT_REFILL_PERIOD.as_secs_f32()) as usize;
const MAX_WAIT_DURATION_PER_REQUEST: Duration = Duration::from_millis(500);

/// Record accumulated bytes through of different types.
/// Used for testing and metrics.
#[derive(Debug)]
pub struct IoRateLimiterStatistics {
    read_bytes: [CachePadded<AtomicUsize>; IoType::COUNT],
    write_bytes: [CachePadded<AtomicUsize>; IoType::COUNT],
}

impl IoRateLimiterStatistics {
    fn new() -> Self {
        IoRateLimiterStatistics {
            read_bytes: Default::default(),
            write_bytes: Default::default(),
        }
    }

    pub fn fetch(&self, io_type: IoType, io_op: IoOp) -> usize {
        let io_type_idx = io_type as usize;
        match io_op {
            IoOp::Read => self.read_bytes[io_type_idx].load(Ordering::Relaxed),
            IoOp::Write => self.write_bytes[io_type_idx].load(Ordering::Relaxed),
        }
    }

    fn record(&self, io_type: IoType, io_op: IoOp, bytes: usize) {
        let io_type_idx = io_type as usize;
        match io_op {
            IoOp::Read => {
                self.read_bytes[io_type_idx].fetch_add(bytes, Ordering::Relaxed);
            }
            IoOp::Write => {
                self.write_bytes[io_type_idx].fetch_add(bytes, Ordering::Relaxed);
            }
        }
    }
}

/// The fixed-throughput part of the legacy I/O limiter.
///
/// This limiter is intentionally independent from device-aware I/O admission.
/// It preserves the legacy 10 ms partial-grant and bounded-wait behavior. A
/// rate of zero means unlimited throughput.
#[derive(Debug)]
pub struct FixedByteRateLimiter {
    bytes_through: CachePadded<AtomicUsize>,
    bytes_per_epoch: CachePadded<AtomicUsize>,
    consumed_bytes: AtomicUsize,
    protected: Mutex<FixedByteRateLimiterProtected>,
}

#[derive(Debug)]
struct FixedByteRateLimiterProtected {
    next_refill_time: Instant,
    pending_bytes: usize,
}

impl FixedByteRateLimiter {
    pub fn new(bytes_per_sec: usize) -> Self {
        let limiter = Self {
            bytes_through: CachePadded::new(AtomicUsize::new(0)),
            bytes_per_epoch: CachePadded::new(AtomicUsize::new(0)),
            consumed_bytes: AtomicUsize::new(0),
            protected: Mutex::new(FixedByteRateLimiterProtected {
                next_refill_time: Instant::now_coarse() + DEFAULT_REFILL_PERIOD,
                pending_bytes: 0,
            }),
        };
        limiter.set_bytes_per_sec(bytes_per_sec);
        limiter
    }

    pub fn set_bytes_per_sec(&self, bytes_per_sec: usize) {
        let bytes_per_epoch = if bytes_per_sec == 0 {
            0
        } else {
            (bytes_per_sec as f64 * DEFAULT_REFILL_PERIOD.as_secs_f64()).max(1.0) as usize
        };
        let previous = self
            .bytes_per_epoch
            .swap(bytes_per_epoch, Ordering::Relaxed);
        if bytes_per_epoch == 0 || previous == 0 {
            // Keep enable/disable synchronized with an in-flight refill, as the
            // legacy limiter did.
            let _locked = self.protected.lock();
        }
    }

    pub fn bytes_per_sec(&self) -> usize {
        self.bytes_per_epoch
            .load(Ordering::Relaxed)
            .saturating_mul(DEFAULT_REFILLS_PER_SEC)
    }

    pub fn consumed_bytes(&self) -> usize {
        self.consumed_bytes.load(Ordering::Relaxed)
    }

    pub async fn async_consume(&self, bytes: usize) {
        let mut remaining = bytes;
        while remaining > 0 {
            remaining -= self.async_request(remaining).await;
        }
    }

    fn blocking_request(&self, bytes: usize) -> usize {
        let (granted, wait) = self.plan_request_at(bytes, Instant::now_coarse());
        if !wait.is_zero() {
            tls_collect_rate_limiter_request_wait("high", wait);
            std::thread::sleep(wait);
        }
        self.consumed_bytes.fetch_add(granted, Ordering::Relaxed);
        granted
    }

    async fn async_request(&self, bytes: usize) -> usize {
        let (granted, wait) = self.plan_request_at(bytes, Instant::now_coarse());
        if !wait.is_zero() {
            tls_collect_rate_limiter_request_wait("high", wait);
            tokio::time::sleep(wait).await;
        }
        self.consumed_bytes.fetch_add(granted, Ordering::Relaxed);
        granted
    }

    fn plan_request_at(&self, requested: usize, now: Instant) -> (usize, Duration) {
        debug_assert!(requested > 0);
        let bytes_per_epoch = self.bytes_per_epoch.load(Ordering::Relaxed);
        if bytes_per_epoch == 0 {
            return (requested, Duration::ZERO);
        }

        let mut granted = requested.min(bytes_per_epoch);
        let bytes_through = self.bytes_through.fetch_add(granted, Ordering::Relaxed) + granted;
        if bytes_through <= bytes_per_epoch {
            return (granted, Duration::ZERO);
        }

        let wait = {
            let mut protected = self.protected.lock();
            let remains = (bytes_through - bytes_per_epoch).min(granted);
            if now + DEFAULT_REFILL_PERIOD < protected.next_refill_time + Duration::from_millis(1)
                && self.bytes_through.fetch_add(remains, Ordering::Relaxed) + remains
                    <= bytes_per_epoch
            {
                return (granted, Duration::ZERO);
            }

            protected.pending_bytes += remains;
            let wait = if protected.next_refill_time <= now {
                self.refill(&mut protected, now);
                DEFAULT_REFILL_PERIOD * protected.pending_bytes.div_ceil(bytes_per_epoch) as u32
            } else {
                protected.next_refill_time - now
                    + DEFAULT_REFILL_PERIOD
                        * ((protected.pending_bytes - 1) / bytes_per_epoch) as u32
            };
            if wait > MAX_WAIT_DURATION_PER_REQUEST {
                granted = ((MAX_WAIT_DURATION_PER_REQUEST.as_secs_f32() * granted as f32
                    / wait.as_secs_f32()) as usize)
                    .max(1);
                protected.pending_bytes = protected
                    .pending_bytes
                    .saturating_sub(remains.saturating_sub(granted));
                MAX_WAIT_DURATION_PER_REQUEST
            } else {
                wait
            }
        };
        (granted, wait)
    }

    fn refill(&self, protected: &mut FixedByteRateLimiterProtected, now: Instant) {
        let bytes_per_epoch = self.bytes_per_epoch.load(Ordering::Relaxed);
        if bytes_per_epoch == 0 {
            return;
        }
        debug_assert!(now >= protected.next_refill_time);
        let skipped_epochs =
            (now - protected.next_refill_time).as_secs_f32() / DEFAULT_REFILL_PERIOD.as_secs_f32();
        protected.next_refill_time = now + DEFAULT_REFILL_PERIOD;

        let served_by_skipped_epochs =
            ((bytes_per_epoch as f32 * skipped_epochs) as usize).min(protected.pending_bytes);
        protected.pending_bytes -= served_by_skipped_epochs;
        let served_by_current_epoch = protected.pending_bytes.min(bytes_per_epoch);
        protected.pending_bytes -= served_by_current_epoch;
        self.bytes_through
            .swap(served_by_current_epoch, Ordering::Relaxed);
    }
}

/// Coordinates Low admission per physical device and records completed I/O.
///
/// High I/O never waits here. Only explicit replica-movement write paths enter
/// a device's Low scheduler.
pub struct IoRateLimiter {
    manual_low_rate: RwLock<Option<(u64, u64)>>,
    device_limiters: RwLock<HashMap<u64, Arc<DeviceIoLimiter>>>,
    stats: Option<Arc<IoRateLimiterStatistics>>,
}

impl IoRateLimiter {
    pub fn new(enable_statistics: bool) -> Self {
        init_device_io_limiter_wait_metrics();
        Self {
            manual_low_rate: RwLock::new(None),
            device_limiters: RwLock::new(HashMap::new()),
            stats: enable_statistics.then(|| Arc::new(IoRateLimiterStatistics::new())),
        }
    }

    pub fn new_for_test() -> Self {
        Self::new(true)
    }

    pub fn statistics(&self) -> Option<Arc<IoRateLimiterStatistics>> {
        self.stats.clone()
    }

    /// Records bytes completed by one logical I/O operation without waiting.
    #[inline]
    pub fn record_io(&self, io_type: IoType, io_op: IoOp, bytes: usize) {
        if bytes == 0 {
            return;
        }
        if let Some(stats) = &self.stats {
            stats.record(io_type, io_op, bytes);
        }
    }

    /// Configures the fixed per-device Low rate used when provider capacity is
    /// unavailable. This restart-only setting is installed before I/O starts.
    /// Passing zero for both dimensions removes it. A partial
    /// configuration is rejected without changing the current rate.
    pub fn set_manual_low_rate(&self, iops_per_sec: u64, bytes_per_sec: u64) -> bool {
        let rate = match (iops_per_sec, bytes_per_sec) {
            (0, 0) => None,
            (0, _) | (_, 0) => return false,
            rate => Some(rate),
        };
        {
            *self.manual_low_rate.write() = rate;
        }
        let limiters = self
            .device_limiters
            .read()
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for limiter in limiters {
            limiter.set_manual_low_rate(rate);
        }
        true
    }

    /// Installs or updates provider capacity for one physical device.
    ///
    /// Automatic feedback pacing applies only to explicitly classified
    /// `ReplicaMovement` Low I/O. Cached device handles observe updates in
    /// place.
    pub fn set_device_io_budget(&self, st_dev: u64, budget: IoBudget) {
        self.device_limiter(st_dev).activate(budget);
    }

    /// Deactivates automatic Low feedback pacing for one device. Existing Low
    /// sessions immediately use the fixed manual Low rate when configured, or
    /// become unrestricted otherwise.
    pub fn clear_device_io_budget(&self, st_dev: u64) {
        if let Some(limiter) = self.device_limiters.read().get(&st_dev).cloned() {
            limiter.deactivate();
        }
    }

    /// Returns a point-in-time snapshot of `st_dev` values with an installed
    /// automatic I/O budget. Cached and manual-only device limiters are
    /// omitted.
    pub fn devices_with_io_budget(&self) -> Vec<u64> {
        let limiters = self
            .device_limiters
            .read()
            .iter()
            .map(|(&st_dev, limiter)| (st_dev, Arc::clone(limiter)))
            .collect::<Vec<_>>();
        let mut devices = limiters
            .into_iter()
            .filter_map(|(st_dev, limiter)| limiter.has_provider_capacity().then_some(st_dev))
            .collect::<Vec<_>>();
        devices.sort_unstable();
        devices
    }

    /// Submits block-device feedback with the time at which its counters were
    /// sampled. Returns false when the observation is already too old to use.
    pub fn observe_device_io_at(
        &self,
        st_dev: u64,
        iops_per_sec: u64,
        bytes_per_sec: u64,
        backlogged: bool,
        stalled: bool,
        observed_at: std::time::Instant,
    ) -> bool {
        self.device_limiter(st_dev).observe_sampled_at(
            iops_per_sec,
            bytes_per_sec,
            backlogged,
            stalled,
            observed_at,
        )
    }

    /// Temporarily pauses Low reservations after AWS reports that demand
    /// exceeded the EBS volume's provisioned performance. This independent
    /// safety signal expires unless refreshed and does not replace local block
    /// device feedback.
    pub fn set_device_io_exceeded(&self, st_dev: u64, exceeded: bool, valid_for: Duration) {
        if let Some(limiter) = self.device_limiters.read().get(&st_dev).cloned() {
            limiter.set_exceeded(exceeded, valid_for);
        }
    }

    /// Lets this device use the capacity-derived static Low floor after
    /// repeated local sampling failures. The next valid observation
    /// restores dynamic pacing immediately. Returns whether this call enabled
    /// the fallback.
    pub fn fall_back_device_io_to_static_low(&self, st_dev: u64) -> bool {
        if let Some(limiter) = self.device_limiters.read().get(&st_dev).cloned() {
            return limiter.fall_back_to_static_low();
        }
        false
    }

    pub(crate) fn device_limiter(&self, st_dev: u64) -> Arc<DeviceIoLimiter> {
        if let Some(limiter) = self.device_limiters.read().get(&st_dev).cloned() {
            return limiter;
        }

        let manual_low_rate = self.manual_low_rate.read();
        let limiter = Arc::new(DeviceIoLimiter::new());
        limiter.set_manual_low_rate(*manual_low_rate);
        let limiter = match self.device_limiters.write().entry(st_dev) {
            Entry::Vacant(entry) => entry.insert(limiter).clone(),
            Entry::Occupied(entry) => entry.get().clone(),
        };
        drop(manual_low_rate);
        limiter
    }
}

/// Writes and periodically syncs complete batches with rate limiting.
///
/// Replica-movement materialization makes one composite reservation per batch:
/// the full byte cost plus one write operation and one sync. Active automatic
/// capacity with missing or stale feedback pauses
/// fail-closed. Other I/O, or Low I/O without an available device budget,
/// proceeds without waiting.
pub fn write_all_with_rate_limiter(
    file: &mut File,
    data: &[u8],
    rate_limiter: &IoRateLimiter,
    io_type: IoType,
    batch_size: usize,
) -> io::Result<()> {
    if batch_size == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "I/O batch size must be greater than zero",
        ));
    }

    #[cfg(unix)]
    let device_limiter = if io_type == IoType::ReplicaMovement {
        file.metadata()
            .ok()
            .map(|metadata| rate_limiter.device_limiter(metadata.dev()))
    } else {
        None
    };
    #[cfg(not(unix))]
    let device_limiter: Option<Arc<DeviceIoLimiter>> = None;

    let mut low_session = (io_type == IoType::ReplicaMovement)
        .then_some(device_limiter.as_ref())
        .flatten()
        .and_then(|limiter| limiter.begin_low());
    let mut start_off = 0;
    while start_off < data.len() {
        let batch_len = (data.len() - start_off).min(batch_size);
        let end_off = start_off + batch_len;
        if io_type == IoType::ReplicaMovement && low_session.is_none() {
            low_session = device_limiter
                .as_ref()
                .and_then(|limiter| limiter.begin_low());
        }
        if let Some(low_session) = &low_session {
            // One write and its durability barrier are admitted together.
            let _ = low_session.reserve_low(2, batch_len as u64);
        }
        file.write_all(&data[start_off..end_off])?;
        rate_limiter.record_io(io_type, IoOp::Write, batch_len);
        start_off = end_off;
        file.sync_data()?;
    }
    Ok(())
}

/// Writes data with legacy fixed-rate partial grants and periodic sync.
///
/// Returns the number of bytes already covered by a sync.
pub fn write_all_with_fixed_rate_limiter(
    file: &mut File,
    data: &[u8],
    rate_limiter: &FixedByteRateLimiter,
    batch_size: usize,
) -> io::Result<usize> {
    if batch_size == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "I/O batch size must be greater than zero",
        ));
    }

    let mut start_off = 0;
    let mut bytes_since_last_sync = 0;
    while start_off < data.len() {
        let granted = rate_limiter.blocking_request((data.len() - start_off).min(batch_size));
        file.write_all(&data[start_off..start_off + granted])?;
        start_off += granted;
        bytes_since_last_sync += granted;
        if bytes_since_last_sync >= batch_size {
            file.sync_data()?;
            bytes_since_last_sync = 0;
        }
    }
    Ok(data.len() - bytes_since_last_sync)
}

lazy_static! {
    static ref IO_RATE_LIMITER: Mutex<Option<Arc<IoRateLimiter>>> = Mutex::new(None);
}

// Do NOT use this method in test environment.
pub fn set_io_rate_limiter(limiter: Option<Arc<IoRateLimiter>>) {
    *IO_RATE_LIMITER.lock() = limiter;
}

pub fn get_io_rate_limiter() -> Option<Arc<IoRateLimiter>> {
    (*IO_RATE_LIMITER.lock()).clone()
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Seek, SeekFrom},
        sync::{Arc, atomic::Ordering},
    };

    use super::*;

    #[test]
    fn record_io_only_updates_enabled_statistics() {
        let limiter = IoRateLimiter::new(true);
        limiter.record_io(IoType::ForegroundRead, IoOp::Read, 7);
        limiter.record_io(IoType::ForegroundWrite, IoOp::Write, 11);
        let stats = limiter.statistics().unwrap();
        assert_eq!(stats.fetch(IoType::ForegroundRead, IoOp::Read), 7);
        assert_eq!(stats.fetch(IoType::ForegroundWrite, IoOp::Write), 11);

        let limiter = IoRateLimiter::new(false);
        limiter.record_io(IoType::ForegroundRead, IoOp::Read, 7);
        assert!(limiter.statistics().is_none());
    }

    #[test]
    fn write_all_uses_explicit_io_type() {
        let mut file = tempfile::tempfile().unwrap();
        let limiter = IoRateLimiter::new_for_test();
        let data = vec![0; 1024];

        write_all_with_rate_limiter(&mut file, &data, &limiter, IoType::Replication, 128).unwrap();

        let stats = limiter.statistics().unwrap();
        assert_eq!(stats.fetch(IoType::Replication, IoOp::Write), data.len());
        assert_eq!(stats.fetch(IoType::Compaction, IoOp::Write), 0);
    }

    #[cfg(unix)]
    #[test]
    fn replica_movement_without_budget_proceeds_and_is_recorded() {
        let mut file = tempfile::tempfile().unwrap();
        let limiter = IoRateLimiter::new_for_test();
        let data = vec![3; 2 * 128 + 17];

        write_all_with_rate_limiter(&mut file, &data, &limiter, IoType::ReplicaMovement, 128)
            .unwrap();

        file.seek(SeekFrom::Start(0)).unwrap();
        let mut actual = Vec::new();
        file.read_to_end(&mut actual).unwrap();
        assert_eq!(actual, data);
        assert_eq!(
            limiter
                .statistics()
                .unwrap()
                .fetch(IoType::ReplicaMovement, IoOp::Write),
            data.len()
        );
    }

    #[test]
    fn device_scheduler_is_shared_by_st_dev() {
        let limiter = IoRateLimiter::new_for_test();
        let data = limiter.device_limiter(7);
        let raft = limiter.device_limiter(7);
        let other = limiter.device_limiter(8);

        assert!(Arc::ptr_eq(&data, &raft));
        assert!(!Arc::ptr_eq(&data, &other));
        assert!(!data.is_active());
        assert!(!other.is_active());

        limiter.set_device_io_budget(7, IoBudget::new(100, 1_000).unwrap());
        assert!(data.is_active());
        assert!(!other.is_active());

        limiter.set_device_io_budget(8, IoBudget::new(200, 2_000).unwrap());
        limiter.set_device_io_exceeded(7, true, Duration::from_secs(1));
        assert!(data.test_exceeded());
        assert!(!other.test_exceeded());
        limiter.clear_device_io_budget(7);
        assert!(!data.is_active());
        assert!(!data.test_exceeded());
        assert!(other.is_active());
    }

    #[test]
    fn lists_only_devices_with_automatic_io_budgets() {
        let limiter = IoRateLimiter::new_for_test();
        let _cached = limiter.device_limiter(6);
        assert!(limiter.set_manual_low_rate(10, 100));
        limiter.set_device_io_budget(7, IoBudget::new(100, 1_000).unwrap());
        limiter.set_device_io_budget(8, IoBudget::new(200, 2_000).unwrap());
        limiter.clear_device_io_budget(8);

        assert_eq!(limiter.devices_with_io_budget(), vec![7]);
    }

    #[test]
    fn manual_low_rate_updates_existing_and_new_device_limiters() {
        let limiter = IoRateLimiter::new_for_test();
        let existing = limiter.device_limiter(7);
        assert!(!existing.is_active());

        assert!(limiter.set_manual_low_rate(10, 100));
        assert!(existing.is_active());
        assert_eq!(*limiter.manual_low_rate.read(), Some((10, 100)));
        assert_eq!(existing.test_low_rate(), (10, 100));

        let new = limiter.device_limiter(8);
        assert!(new.is_active());
        assert_eq!(new.test_low_rate(), (10, 100));

        assert!(!limiter.set_manual_low_rate(0, 100));
        assert_eq!(*limiter.manual_low_rate.read(), Some((10, 100)));

        assert!(limiter.set_manual_low_rate(0, 0));
        assert!(!existing.is_active());
        assert!(!new.is_active());
    }

    #[cfg(unix)]
    #[test]
    fn write_all_uses_device_admission_for_complete_batches() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let path = tmp_dir.path().join("device-aware-write-all");
        let mut file = File::create(&path).unwrap();
        let st_dev = file.metadata().unwrap().dev();
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        limiter.set_device_io_budget(st_dev, IoBudget::new(10_000, 1_000_000).unwrap());
        let device_limiter = limiter.device_limiter(st_dev);
        assert!(limiter.fall_back_device_io_to_static_low(st_dev));
        let data = vec![7; 2 * 128 + 17];

        write_all_with_rate_limiter(&mut file, &data, &limiter, IoType::ReplicaMovement, 128)
            .unwrap();

        assert_eq!(std::fs::read(path).unwrap(), data);
        assert_eq!(
            limiter
                .statistics()
                .unwrap()
                .fetch(IoType::ReplicaMovement, IoOp::Write),
            data.len()
        );
        assert_eq!(
            device_limiter.test_admitted_reservations(),
            vec![(2, 128), (2, 128), (2, 17)]
        );
    }

    #[test]
    fn fixed_byte_limiter_preserves_legacy_rate_normalization() {
        let limiter = FixedByteRateLimiter::new(0);
        assert_eq!(limiter.bytes_per_sec(), 0);
        assert_eq!(limiter.blocking_request(7), 7);
        assert_eq!(limiter.consumed_bytes(), 7);

        for (configured, effective) in [
            (1, 100),
            (99, 100),
            (100, 100),
            (199, 100),
            (200, 200),
            (1_234, 1_200),
        ] {
            limiter.set_bytes_per_sec(configured);
            assert_eq!(limiter.bytes_per_sec(), effective);
        }
        limiter.set_bytes_per_sec(0);
        assert_eq!(limiter.bytes_per_sec(), 0);
    }

    #[test]
    fn fixed_byte_limiter_preserves_partial_grants_and_bounded_waits() {
        let limiter = FixedByteRateLimiter::new(1);
        let now = Instant::now_coarse();
        {
            let mut protected = limiter.protected.lock();
            protected.next_refill_time = now + DEFAULT_REFILL_PERIOD;
            protected.pending_bytes = 0;
        }
        limiter.bytes_through.store(0, Ordering::Relaxed);

        let (first_grant, first_wait) = limiter.plan_request_at(256 * 1024, now);
        assert_eq!(first_grant, 1);
        assert!(first_wait.is_zero());

        let (second_grant, second_wait) = limiter.plan_request_at(256 * 1024, now);
        assert_eq!(second_grant, 1);
        assert!(!second_wait.is_zero());
        assert!(second_wait <= DEFAULT_REFILL_PERIOD);

        let limiter = FixedByteRateLimiter::new(100_000);
        let bytes_per_epoch = limiter.bytes_per_epoch.load(Ordering::Relaxed);
        assert_eq!(bytes_per_epoch, 1_000);
        let now = Instant::now_coarse();
        let initial_pending = 100_000;
        {
            let mut protected = limiter.protected.lock();
            protected.next_refill_time = now + Duration::from_millis(1);
            protected.pending_bytes = initial_pending;
        }
        limiter
            .bytes_through
            .store(bytes_per_epoch, Ordering::Relaxed);

        let (grant, wait) = limiter.plan_request_at(bytes_per_epoch, now);
        assert_eq!(wait, MAX_WAIT_DURATION_PER_REQUEST);
        assert!(grant > 0 && grant < bytes_per_epoch);
        assert_eq!(
            limiter.protected.lock().pending_bytes,
            initial_pending + grant
        );

        limiter.set_bytes_per_sec(0);
        assert_eq!(
            limiter.plan_request_at(256 * 1024, now),
            (256 * 1024, Duration::ZERO)
        );

        let limiter = FixedByteRateLimiter::new(100);
        limiter.set_bytes_per_sec(200);
        let now = Instant::now_coarse();
        {
            let mut protected = limiter.protected.lock();
            protected.next_refill_time = now + DEFAULT_REFILL_PERIOD;
            protected.pending_bytes = 0;
        }
        limiter.bytes_through.store(0, Ordering::Relaxed);
        let (grant, wait) = limiter.plan_request_at(256 * 1024, now);
        assert_eq!(grant, 2);
        assert!(wait.is_zero());
    }

    #[test]
    fn fixed_byte_limiter_preserves_legacy_refill_accounting() {
        let limiter = FixedByteRateLimiter::new(1_000);
        let now = Instant::now_coarse();
        let mut protected = limiter.protected.lock();
        protected.next_refill_time = now - DEFAULT_REFILL_PERIOD * 2;
        protected.pending_bytes = 35;
        limiter.bytes_through.store(99, Ordering::Relaxed);

        limiter.refill(&mut protected, now);

        assert_eq!(protected.next_refill_time, now + DEFAULT_REFILL_PERIOD);
        assert_eq!(protected.pending_bytes, 5);
        assert_eq!(limiter.bytes_through.load(Ordering::Relaxed), 10);
    }

    #[test]
    fn fixed_rate_write_all_preserves_periodic_sync_boundary() {
        let mut file = tempfile::tempfile().unwrap();
        let limiter = FixedByteRateLimiter::new(0);
        let data = vec![5; 2 * 128 + 17];

        let synced_size =
            write_all_with_fixed_rate_limiter(&mut file, &data, &limiter, 128).unwrap();
        assert_eq!(synced_size, 2 * 128);
        file.sync_data().unwrap();

        file.seek(SeekFrom::Start(0)).unwrap();
        let mut actual = Vec::new();
        file.read_to_end(&mut actual).unwrap();
        assert_eq!(actual, data);
        assert_eq!(limiter.consumed_bytes(), data.len());
    }

    #[test]
    fn write_helpers_reject_zero_batch_size() {
        let mut file = tempfile::tempfile().unwrap();
        let io_limiter = IoRateLimiter::new_for_test();
        assert_eq!(
            write_all_with_rate_limiter(&mut file, b"x", &io_limiter, IoType::ReplicaMovement, 0,)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );

        let fixed_limiter = FixedByteRateLimiter::new(0);
        assert_eq!(
            write_all_with_fixed_rate_limiter(&mut file, b"x", &fixed_limiter, 0,)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
}
