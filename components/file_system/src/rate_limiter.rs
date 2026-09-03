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
    time::{Duration, Instant},
};

use crossbeam_utils::CachePadded;
use parking_lot::{Mutex, RwLock};
use strum::EnumCount;
use tikv_util::time::Limiter;

use super::{
    DeviceIoLimiter, IoBudget, IoOp, IoType,
    metrics::{init_device_io_limiter_wait_metrics, tls_collect_rate_limiter_request_wait},
};

const DEFAULT_REFILL_PERIOD: Duration = Duration::from_millis(10);

/// Record accumulated bytes through of different types.
/// Used for testing and metrics.
#[derive(Debug)]
pub struct IoRateLimiterStatistics {
    read_bytes: [CachePadded<AtomicUsize>; IoType::COUNT],
    write_bytes: [CachePadded<AtomicUsize>; IoType::COUNT],
}

impl IoRateLimiterStatistics {
    pub fn new() -> Self {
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

    pub fn record(&self, io_type: IoType, io_op: IoOp, bytes: usize) {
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

    pub fn reset(&self) {
        for i in 0..IoType::COUNT {
            self.read_bytes[i].store(0, Ordering::Relaxed);
            self.write_bytes[i].store(0, Ordering::Relaxed);
        }
    }
}

impl Default for IoRateLimiterStatistics {
    fn default() -> Self {
        Self::new()
    }
}

/// A standalone fixed byte-throughput limiter.
///
/// This limiter is intentionally independent from device-aware I/O admission.
/// A rate of zero means unlimited throughput.
#[derive(Debug)]
pub struct FixedByteRateLimiter {
    limiter: Limiter,
}

impl FixedByteRateLimiter {
    pub fn new(bytes_per_sec: usize) -> Self {
        let limiter = Limiter::builder(fixed_speed(bytes_per_sec))
            .refill(DEFAULT_REFILL_PERIOD)
            .build();
        Self { limiter }
    }

    pub fn set_bytes_per_sec(&self, bytes_per_sec: usize) {
        self.limiter.set_speed_limit(fixed_speed(bytes_per_sec));
    }

    pub fn bytes_per_sec(&self) -> usize {
        let speed = self.limiter.speed_limit();
        if speed.is_infinite() {
            0
        } else {
            speed.clamp(0.0, usize::MAX as f64) as usize
        }
    }

    pub fn consumed_bytes(&self) -> usize {
        self.limiter.total_bytes_consumed()
    }

    pub fn blocking_consume(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let limited = self.bytes_per_sec() > 0;
        let begin = Instant::now();
        self.limiter.blocking_consume(bytes);
        if limited {
            tls_collect_rate_limiter_request_wait("fixed", begin.elapsed());
        }
    }

    pub async fn async_consume(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let limited = self.bytes_per_sec() > 0;
        let begin = Instant::now();
        self.limiter.consume(bytes).await;
        if limited {
            tls_collect_rate_limiter_request_wait("fixed", begin.elapsed());
        }
    }
}

impl Default for FixedByteRateLimiter {
    fn default() -> Self {
        Self::new(0)
    }
}

fn fixed_speed(bytes_per_sec: usize) -> f64 {
    if bytes_per_sec == 0 {
        f64::INFINITY
    } else {
        bytes_per_sec as f64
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
    pub fn set_device_io_budget(&self, st_dev: u64, budget: IoBudget) -> bool {
        self.device_limiter(st_dev).activate(budget)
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

    /// Updates total completed I/O and queue pressure observed for one device.
    pub fn observe_device_io(
        &self,
        st_dev: u64,
        iops_per_sec: u64,
        bytes_per_sec: u64,
        backlogged: bool,
        stalled: bool,
    ) {
        self.device_limiter(st_dev)
            .observe(iops_per_sec, bytes_per_sec, backlogged, stalled);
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

#[derive(Clone, Copy)]
enum BatchSync {
    None,
    EachBatch,
    Once,
}

/// Writes and periodically syncs complete batches with rate limiting.
///
/// Replica-movement materialization makes one composite reservation per batch:
/// the full byte cost plus one write operation and any sync attached to that
/// batch. Active automatic capacity with missing or stale feedback pauses
/// fail-closed. Other I/O, or Low I/O without an available device budget,
/// proceeds without waiting.
pub fn write_all_with_rate_limiter(
    file: &mut File,
    data: &[u8],
    rate_limiter: &IoRateLimiter,
    io_type: IoType,
    batch_size: usize,
) -> io::Result<()> {
    write_all_with_rate_limiter_inner(
        file,
        data,
        rate_limiter,
        io_type,
        batch_size,
        BatchSync::EachBatch,
    )
}

/// Writes complete admitted batches without adding a durability barrier.
pub fn write_all_with_rate_limiter_without_sync(
    file: &mut File,
    data: &[u8],
    rate_limiter: &IoRateLimiter,
    io_type: IoType,
    batch_size: usize,
) -> io::Result<()> {
    write_all_with_rate_limiter_inner(
        file,
        data,
        rate_limiter,
        io_type,
        batch_size,
        BatchSync::None,
    )
}

/// Writes complete admitted batches and performs one admitted sync at the end.
pub fn write_all_with_rate_limiter_and_sync_once(
    file: &mut File,
    data: &[u8],
    rate_limiter: &IoRateLimiter,
    io_type: IoType,
    batch_size: usize,
) -> io::Result<()> {
    write_all_with_rate_limiter_inner(
        file,
        data,
        rate_limiter,
        io_type,
        batch_size,
        BatchSync::Once,
    )
}

fn write_all_with_rate_limiter_inner(
    file: &mut File,
    data: &[u8],
    rate_limiter: &IoRateLimiter,
    io_type: IoType,
    batch_size: usize,
    batch_sync: BatchSync,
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
        let sync_with_batch = matches!(batch_sync, BatchSync::EachBatch)
            || matches!(batch_sync, BatchSync::Once) && end_off == data.len();
        let batch_iops = 1 + u64::from(sync_with_batch);
        if io_type == IoType::ReplicaMovement && low_session.is_none() {
            low_session = device_limiter
                .as_ref()
                .and_then(|limiter| limiter.begin_low());
        }
        if let Some(low_session) = &low_session {
            let _ = low_session.reserve_low(batch_iops, batch_len as u64);
        }
        file.write_all(&data[start_off..end_off])?;
        rate_limiter.record_io(io_type, IoOp::Write, batch_len);
        start_off = end_off;
        if matches!(batch_sync, BatchSync::EachBatch) {
            file.sync_data()?;
        }
    }
    if matches!(batch_sync, BatchSync::Once) {
        if data.is_empty() {
            if let Some(low_session) = &low_session {
                let _ = low_session.reserve_low(1, 0);
            }
        }
        file.sync_data()?;
    }
    Ok(())
}

/// Writes complete fixed-rate batches and performs one sync at the end.
pub fn write_all_with_fixed_rate_limiter_and_sync_once(
    file: &mut File,
    data: &[u8],
    rate_limiter: &FixedByteRateLimiter,
    batch_size: usize,
) -> io::Result<()> {
    if batch_size == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "I/O batch size must be greater than zero",
        ));
    }

    for batch in data.chunks(batch_size) {
        rate_limiter.blocking_consume(batch.len());
        file.write_all(batch)?;
    }
    file.sync_data()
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
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };

    use super::*;

    struct DeviceObservationHeartbeat {
        stop: Arc<AtomicBool>,
        thread: Option<std::thread::JoinHandle<()>>,
    }

    impl DeviceObservationHeartbeat {
        fn start(limiter: Arc<IoRateLimiter>, st_dev: u64) -> Self {
            limiter.observe_device_io(st_dev, 0, 0, false, false);
            let stop = Arc::new(AtomicBool::new(false));
            let thread_stop = Arc::clone(&stop);
            let thread = std::thread::spawn(move || {
                while !thread_stop.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(50));
                    if !thread_stop.load(Ordering::Relaxed) {
                        limiter.observe_device_io(st_dev, 0, 0, false, false);
                    }
                }
            });
            Self {
                stop,
                thread: Some(thread),
            }
        }
    }

    impl Drop for DeviceObservationHeartbeat {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Relaxed);
            self.thread.take().unwrap().join().unwrap();
        }
    }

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

        assert!(limiter.set_device_io_budget(7, IoBudget::new(100, 1_000).unwrap()));
        assert!(data.is_active());
        assert!(!other.is_active());

        assert!(limiter.set_device_io_budget(8, IoBudget::new(200, 2_000).unwrap()));
        limiter.clear_device_io_budget(7);
        assert!(!data.is_active());
        assert!(other.is_active());
    }

    #[test]
    fn lists_only_devices_with_automatic_io_budgets() {
        let limiter = IoRateLimiter::new_for_test();
        let _cached = limiter.device_limiter(6);
        assert!(limiter.set_manual_low_rate(10, 100));
        assert!(limiter.set_device_io_budget(7, IoBudget::new(100, 1_000).unwrap()));
        assert!(limiter.set_device_io_budget(8, IoBudget::new(200, 2_000).unwrap()));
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
        assert!(limiter.set_device_io_budget(st_dev, IoBudget::new(10_000, 1_000_000).unwrap()));
        let _heartbeat = DeviceObservationHeartbeat::start(Arc::clone(&limiter), st_dev);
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
    }

    #[test]
    fn fixed_byte_limiter_zero_is_unlimited_and_tracks_consumption() {
        let limiter = FixedByteRateLimiter::new(0);
        assert_eq!(limiter.bytes_per_sec(), 0);
        limiter.blocking_consume(7);
        assert_eq!(limiter.consumed_bytes(), 7);

        limiter.set_bytes_per_sec(1234);
        assert_eq!(limiter.bytes_per_sec(), 1234);
        limiter.set_bytes_per_sec(0);
        assert_eq!(limiter.bytes_per_sec(), 0);
    }

    #[test]
    fn fixed_rate_write_all_writes_complete_batches() {
        let mut file = tempfile::tempfile().unwrap();
        let limiter = FixedByteRateLimiter::new(0);
        let data = vec![5; 2 * 128 + 17];

        write_all_with_fixed_rate_limiter_and_sync_once(&mut file, &data, &limiter, 128).unwrap();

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
            write_all_with_fixed_rate_limiter_and_sync_once(&mut file, b"x", &fixed_limiter, 0,)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
}
