// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::{
    fs::{File, OpenOptions},
    io, mem,
    os::unix::fs::{FileExt, OpenOptionsExt},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{IoOp, IoRateLimiter, IoType};

pub const DEFAULT_DIRECT_WRITE_BATCH_SIZE: usize = 256 * 1024;
pub const DIRECT_WRITE_ALIGNMENT: usize = 4096;
const ALIGN_MASK: u64 = 0xffff_f000;

/// Fixed stages within one direct file write.
#[derive(Clone, Copy, Debug)]
#[repr(usize)]
pub enum DirectWriteStage {
    Alloc = 0,
    Open = 1,
    LimiterWait = 2,
    CopyAlign = 3,
    Pwrite = 4,
    SetLen = 5,
    SyncAll = 6,
}

impl DirectWriteStage {
    pub const ALL: [Self; Self::COUNT] = [
        Self::Alloc,
        Self::Open,
        Self::LimiterWait,
        Self::CopyAlign,
        Self::Pwrite,
        Self::SetLen,
        Self::SyncAll,
    ];
    pub const COUNT: usize = 7;
}

/// Locally accumulated durations for one direct file write.
///
/// No metrics are observed here. Callers can aggregate these fixed-size values
/// at a coarser boundary after the write finishes or fails.
#[derive(Debug, Default)]
pub struct DirectWriteStats {
    durations: [Duration; DirectWriteStage::COUNT],
    pwrite_calls: u64,
    logical_bytes: u64,
    aligned_bytes: u64,
    max_pwrite_duration: Duration,
    #[cfg(test)]
    recorded: [bool; DirectWriteStage::COUNT],
}

impl DirectWriteStats {
    fn record(&mut self, stage: DirectWriteStage, duration: Duration) {
        let index = stage as usize;
        self.durations[index] += duration;
        #[cfg(test)]
        {
            self.recorded[index] = true;
        }
    }

    /// Returns the cumulative duration of a stage for this file write.
    pub fn duration(&self, stage: DirectWriteStage) -> Duration {
        self.durations[stage as usize]
    }

    fn record_pwrite_batch(
        &mut self,
        logical_bytes: usize,
        aligned_bytes: usize,
        duration: Duration,
    ) {
        self.pwrite_calls += 1;
        self.logical_bytes += logical_bytes as u64;
        self.aligned_bytes += aligned_bytes as u64;
        self.max_pwrite_duration = self.max_pwrite_duration.max(duration);
    }

    /// Returns the number of `write_all_at` batch calls attempted by this
    /// writer. One call can issue more than one kernel pwrite internally.
    pub fn pwrite_calls(&self) -> u64 {
        self.pwrite_calls
    }

    /// Returns the unpadded bytes scheduled across pwrite batches.
    pub fn logical_bytes(&self) -> u64 {
        self.logical_bytes
    }

    /// Returns the 4-KiB-aligned bytes scheduled across pwrite batches.
    pub fn aligned_bytes(&self) -> u64 {
        self.aligned_bytes
    }

    /// Returns the maximum observed `write_all_at` batch duration.
    pub fn max_pwrite_duration(&self) -> Duration {
        self.max_pwrite_duration
    }
}

pub struct DirectWriter {
    aligned_buf: Vec<u8>,
    rate_limiter: Arc<IoRateLimiter>,
    io_type: IoType,
    batch_size: usize,
}

impl DirectWriter {
    pub fn new(rate_limiter: Arc<IoRateLimiter>, io_type: IoType) -> Self {
        Self::new_with_batch_size(rate_limiter, io_type, DEFAULT_DIRECT_WRITE_BATCH_SIZE)
    }

    /// Creates a writer with a fixed direct-write batch size.
    ///
    /// The batch size must be positive and aligned for direct IO.
    pub fn new_with_batch_size(
        rate_limiter: Arc<IoRateLimiter>,
        io_type: IoType,
        batch_size: usize,
    ) -> Self {
        assert!(batch_size > 0);
        assert_eq!(batch_size % DIRECT_WRITE_ALIGNMENT, 0);
        Self {
            aligned_buf: alloc_aligned(batch_size),
            rate_limiter,
            io_type,
            batch_size,
        }
    }

    /// Creates a writer and records aligned-buffer allocation and construction.
    pub fn new_with_stats(
        rate_limiter: Arc<IoRateLimiter>,
        io_type: IoType,
        stats: &mut DirectWriteStats,
    ) -> Self {
        Self::new_with_batch_size_and_stats(
            rate_limiter,
            io_type,
            DEFAULT_DIRECT_WRITE_BATCH_SIZE,
            stats,
        )
    }

    /// Creates a writer with a fixed batch size and records aligned-buffer
    /// allocation and construction.
    pub fn new_with_batch_size_and_stats(
        rate_limiter: Arc<IoRateLimiter>,
        io_type: IoType,
        batch_size: usize,
        stats: &mut DirectWriteStats,
    ) -> Self {
        let started_at = Instant::now();
        let writer = Self::new_with_batch_size(rate_limiter, io_type, batch_size);
        stats.record(DirectWriteStage::Alloc, started_at.elapsed());
        writer
    }

    pub fn write_to_file(&mut self, buf: &[u8], filename: &PathBuf) -> io::Result<()> {
        self.write_to_file_inner(buf, filename, None)
    }

    /// Writes a file and accumulates fixed-stage durations without observing
    /// per-batch metrics.
    pub fn write_to_file_with_stats(
        &mut self,
        buf: &[u8],
        filename: &PathBuf,
        stats: &mut DirectWriteStats,
    ) -> io::Result<()> {
        self.write_to_file_inner(buf, filename, Some(stats))
    }

    fn write_to_file_inner(
        &mut self,
        buf: &[u8],
        filename: &PathBuf,
        mut stats: Option<&mut DirectWriteStats>,
    ) -> io::Result<()> {
        let started_at = stats.as_ref().map(|_| Instant::now());
        let open_result = open_direct_file(filename, false);
        if let (Some(stats), Some(started_at)) = (&mut stats, started_at) {
            stats.record(DirectWriteStage::Open, started_at.elapsed());
        }
        let file = open_result?;
        let origin_buf_len = buf.len();
        let mut cursor = 0usize;
        while cursor < buf.len() {
            let mut end = cursor + self.batch_size;
            if end > buf.len() {
                end = buf.len();
            }
            let limiter_started_at = stats.as_ref().map(|_| Instant::now());
            self.rate_limiter
                .request(self.io_type, IoOp::Write, self.batch_size);
            let copy_started_at = stats.as_ref().map(|_| Instant::now());
            self.aligned_buf.truncate(0);
            self.aligned_buf.extend_from_slice(&buf[cursor..end]);
            let aligned_batch_len = aligned_len(self.aligned_buf.len());
            self.aligned_buf.resize(aligned_batch_len, 0);
            let pwrite_started_at = stats.as_ref().map(|_| Instant::now());
            let write_result = file.write_all_at(&self.aligned_buf, cursor as u64);
            let write_finished_at = stats.as_ref().map(|_| Instant::now());
            if let (
                Some(stats),
                Some(limiter_started_at),
                Some(copy_started_at),
                Some(pwrite_started_at),
                Some(write_finished_at),
            ) = (
                &mut stats,
                limiter_started_at,
                copy_started_at,
                pwrite_started_at,
                write_finished_at,
            ) {
                stats.record(
                    DirectWriteStage::LimiterWait,
                    copy_started_at.duration_since(limiter_started_at),
                );
                stats.record(
                    DirectWriteStage::CopyAlign,
                    pwrite_started_at.duration_since(copy_started_at),
                );
                let pwrite_duration = write_finished_at.duration_since(pwrite_started_at);
                stats.record(DirectWriteStage::Pwrite, pwrite_duration);
                stats.record_pwrite_batch(end - cursor, aligned_batch_len, pwrite_duration);
            }
            write_result?;
            cursor = end;
        }

        let started_at = stats.as_ref().map(|_| Instant::now());
        let set_len_result = file.set_len(origin_buf_len as u64);
        if let (Some(stats), Some(started_at)) = (&mut stats, started_at) {
            stats.record(DirectWriteStage::SetLen, started_at.elapsed());
        }
        set_len_result?;

        let started_at = stats.as_ref().map(|_| Instant::now());
        let sync_result = file.sync_all();
        if let (Some(stats), Some(started_at)) = (&mut stats, started_at) {
            stats.record(DirectWriteStage::SyncAll, started_at.elapsed());
        }
        sync_result?;
        Ok(())
    }
}

pub fn open_direct_file(filename: &PathBuf, sync: bool) -> io::Result<File> {
    let mut flag = o_direct_flag();
    if sync {
        flag |= libc::O_DSYNC;
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .custom_flags(flag)
        .open(filename)?;
    Ok(file)
}

fn o_direct_flag() -> i32 {
    if std::env::consts::OS != "linux" {
        return 0;
    }
    if std::env::consts::ARCH == "aarch64" {
        0x10000
    } else {
        0x4000
    }
}

pub fn aligned_len(origin_len: usize) -> usize {
    ((origin_len + DIRECT_WRITE_ALIGNMENT - 1) as u64 & ALIGN_MASK) as usize
}

#[repr(C, align(4096))]
struct AlignTo4K([u8; DIRECT_WRITE_ALIGNMENT]);

fn alloc_aligned(n_bytes: usize) -> Vec<u8> {
    let n_units = n_bytes.div_ceil(DIRECT_WRITE_ALIGNMENT);

    let mut aligned: Vec<AlignTo4K> = Vec::with_capacity(n_units);

    let ptr = aligned.as_mut_ptr();
    let cap_units = aligned.capacity();

    mem::forget(aligned);

    unsafe { Vec::from_raw_parts(ptr as *mut u8, 0, cap_units * mem::size_of::<AlignTo4K>()) }
}

#[cfg(test)]
mod tests {
    use std::{fs, sync::Arc};

    use tempfile::TempDir;
    use test::{Bencher, black_box};

    use super::*;

    #[test]
    fn test_write_to_file_with_stats_records_all_stages() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("direct-write");
        let data = vec![42; DEFAULT_DIRECT_WRITE_BATCH_SIZE + 1];
        let mut stats = DirectWriteStats::default();
        let mut writer = DirectWriter::new_with_stats(
            Arc::new(IoRateLimiter::new_for_test()),
            IoType::Compaction,
            &mut stats,
        );

        writer
            .write_to_file_with_stats(&data, &path, &mut stats)
            .unwrap();

        assert_eq!(fs::read(path).unwrap(), data);
        for stage in DirectWriteStage::ALL {
            assert!(stats.recorded[stage as usize]);
        }
        assert_eq!(stats.pwrite_calls(), 2);
        assert_eq!(stats.logical_bytes(), data.len() as u64);
        assert_eq!(
            stats.aligned_bytes(),
            (DEFAULT_DIRECT_WRITE_BATCH_SIZE + DIRECT_WRITE_ALIGNMENT) as u64
        );
        assert!(stats.max_pwrite_duration() > Duration::ZERO);
    }

    #[test]
    fn test_write_to_file_with_stats_records_open_error() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("missing").join("direct-write");
        let mut stats = DirectWriteStats::default();
        let mut writer = DirectWriter::new_with_stats(
            Arc::new(IoRateLimiter::new_for_test()),
            IoType::Compaction,
            &mut stats,
        );

        writer
            .write_to_file_with_stats(&[42], &path, &mut stats)
            .unwrap_err();

        assert!(stats.recorded[DirectWriteStage::Alloc as usize]);
        assert!(stats.recorded[DirectWriteStage::Open as usize]);
        for stage in [
            DirectWriteStage::LimiterWait,
            DirectWriteStage::CopyAlign,
            DirectWriteStage::Pwrite,
            DirectWriteStage::SetLen,
            DirectWriteStage::SyncAll,
        ] {
            assert!(!stats.recorded[stage as usize]);
        }
        assert_eq!(stats.pwrite_calls(), 0);
        assert_eq!(stats.logical_bytes(), 0);
        assert_eq!(stats.aligned_bytes(), 0);
        assert_eq!(stats.max_pwrite_duration(), Duration::ZERO);
    }

    #[test]
    fn test_write_to_file_uses_configured_batch_size() {
        const BATCH_SIZE: usize = 1024 * 1024;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("direct-write");
        let data = vec![42; BATCH_SIZE * 2 + 1];
        let mut stats = DirectWriteStats::default();
        let mut writer = DirectWriter::new_with_batch_size_and_stats(
            Arc::new(IoRateLimiter::new_for_test()),
            IoType::Compaction,
            BATCH_SIZE,
            &mut stats,
        );

        writer
            .write_to_file_with_stats(&data, &path, &mut stats)
            .unwrap();

        assert_eq!(fs::read(path).unwrap(), data);
        assert_eq!(stats.pwrite_calls(), 3);
        assert_eq!(stats.logical_bytes(), data.len() as u64);
        assert_eq!(
            stats.aligned_bytes(),
            (BATCH_SIZE * 2 + DIRECT_WRITE_ALIGNMENT) as u64
        );
    }

    #[bench]
    fn bench_record_pwrite_batch(b: &mut Bencher) {
        let mut stats = DirectWriteStats::default();
        b.iter(|| {
            stats.record_pwrite_batch(
                black_box(DEFAULT_DIRECT_WRITE_BATCH_SIZE),
                black_box(DEFAULT_DIRECT_WRITE_BATCH_SIZE),
                black_box(Duration::from_millis(3)),
            );
            black_box(&stats);
        });
    }
}
