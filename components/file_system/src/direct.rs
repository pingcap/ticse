// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::{
    fs::{File, OpenOptions},
    io, mem,
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    path::PathBuf,
    sync::Arc,
};

use crate::{IoOp, IoRateLimiter, IoType};

const WRITE_BATCH_SIZE: usize = 256 * 1024;
const ALIGN_SIZE: usize = 4096;
const ALIGN_MASK: u64 = 0xffff_f000;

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

    pub fn write_to_file(&mut self, buf: &[u8], filename: &PathBuf) -> io::Result<()> {
        let file = open_direct_file(filename, false)?;
        let device_limiter = self.rate_limiter.device_limiter(file.metadata()?.dev());
        let mut low_session = (self.io_type == IoType::NewPeerSnapshot)
            .then(|| device_limiter.begin_low())
            .flatten();
        let origin_buf_len = buf.len();
        let mut cursor = 0usize;
        while cursor < buf.len() {
            let mut end = cursor + WRITE_BATCH_SIZE;
            if end > buf.len() {
                end = buf.len();
            }
            self.aligned_buf.truncate(0);
            self.aligned_buf.extend_from_slice(&buf[cursor..end]);
            let aligned_batch_len = aligned_len(self.aligned_buf.len());
            self.aligned_buf.resize(aligned_batch_len, 0);
            if self.io_type == IoType::NewPeerSnapshot && low_session.is_none() {
                low_session = device_limiter.begin_low();
            }
            let automatically_admitted = if let Some(low_session) = &low_session {
                low_session.reserve(1, aligned_batch_len as u64);
                true
            } else if self.io_type == IoType::NewPeerSnapshot {
                false
            } else {
                device_limiter.reserve_high(1, aligned_batch_len as u64)
            };
            if automatically_admitted {
                self.rate_limiter
                    .record_device_io(self.io_type, IoOp::Write, aligned_batch_len);
            } else {
                let mut granted = 0;
                while granted < aligned_batch_len {
                    granted += self.rate_limiter.request(
                        self.io_type,
                        IoOp::Write,
                        aligned_batch_len - granted,
                    );
                }
            }
            file.write_all_at(&self.aligned_buf, cursor as u64)?;
            cursor = end;
        }
        file.set_len(origin_buf_len as u64)?;
        file.sync_all()?;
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
    use super::*;

    #[test]
    fn charges_the_aligned_length_of_each_physical_write() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("direct-write");
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        let stats = limiter.statistics().unwrap();
        let mut writer = DirectWriter::new(limiter, IoType::NewPeerSnapshot);
        let data = vec![7; WRITE_BATCH_SIZE + 1];

        writer.write_to_file(&data, &path).unwrap();

        assert_eq!(std::fs::read(&path).unwrap(), data);
        assert_eq!(
            stats.fetch(IoType::NewPeerSnapshot, IoOp::Write),
            WRITE_BATCH_SIZE + ALIGN_SIZE
        );
    }

    #[test]
    fn accumulates_partial_grants_before_one_physical_write() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("partial-grant");
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        // Two 2KiB grants are needed for the one aligned 4KiB write.
        limiter.set_io_rate_limit(200 * 1024);
        let stats = limiter.statistics().unwrap();
        let mut writer = DirectWriter::new(limiter, IoType::NewPeerSnapshot);

        writer.write_to_file(&[9], &path).unwrap();

        assert_eq!(std::fs::read(&path).unwrap(), [9]);
        assert_eq!(
            stats.fetch(IoType::NewPeerSnapshot, IoOp::Write),
            ALIGN_SIZE
        );
    }

    #[test]
    fn device_aware_direct_write_uses_exact_composite_reservation() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("device-aware-direct-write");
        let st_dev = std::fs::metadata(temp.path()).unwrap().dev();
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        assert!(
            limiter.set_device_io_budget(st_dev, crate::IoBudget::new(10_000, 1_000_000).unwrap())
        );
        let stats = limiter.statistics().unwrap();
        let mut writer = DirectWriter::new(limiter, IoType::NewPeerSnapshot);

        writer.write_to_file(&[3; ALIGN_SIZE], &path).unwrap();

        assert_eq!(std::fs::read(&path).unwrap(), [3; ALIGN_SIZE]);
        assert_eq!(
            stats.fetch(IoType::NewPeerSnapshot, IoOp::Write),
            ALIGN_SIZE
        );
    }
}
