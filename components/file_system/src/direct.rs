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

const WRITE_BATCH_SIZE: usize = 256 * 1024;
const ALIGN_SIZE: usize = 4096;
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
}

pub struct DirectWriter {
    aligned_buf: Vec<u8>,
    rate_limiter: Arc<IoRateLimiter>,
    io_type: IoType,
}

impl DirectWriter {
    pub fn new(rate_limiter: Arc<IoRateLimiter>, io_type: IoType) -> Self {
        Self {
            aligned_buf: alloc_aligned(WRITE_BATCH_SIZE),
            rate_limiter,
            io_type,
        }
    }

    /// Creates a writer and records aligned-buffer allocation and construction.
    pub fn new_with_stats(
        rate_limiter: Arc<IoRateLimiter>,
        io_type: IoType,
        stats: &mut DirectWriteStats,
    ) -> Self {
        let started_at = Instant::now();
        let writer = Self::new(rate_limiter, io_type);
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
            let mut end = cursor + WRITE_BATCH_SIZE;
            if end > buf.len() {
                end = buf.len();
            }
            let limiter_started_at = stats.as_ref().map(|_| Instant::now());
            self.rate_limiter
                .request(self.io_type, IoOp::Write, WRITE_BATCH_SIZE);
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
                stats.record(
                    DirectWriteStage::Pwrite,
                    write_finished_at.duration_since(pwrite_started_at),
                );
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
    ((origin_len + ALIGN_SIZE - 1) as u64 & ALIGN_MASK) as usize
}

#[repr(C, align(4096))]
struct AlignTo4K([u8; ALIGN_SIZE]);

fn alloc_aligned(n_bytes: usize) -> Vec<u8> {
    let n_units = n_bytes.div_ceil(ALIGN_SIZE);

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

    use super::*;

    #[test]
    fn test_write_to_file_with_stats_records_all_stages() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("direct-write");
        let data = vec![42; WRITE_BATCH_SIZE + 1];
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
    }
}
