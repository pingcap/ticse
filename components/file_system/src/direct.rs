// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

use std::{
    fs::{File, OpenOptions},
    io, mem,
    os::unix::fs::{FileExt, OpenOptionsExt},
    path::PathBuf,
    sync::Arc,
};

use crate::{IoOp, IoRateLimiter, IoType};

/// Default batch size for direct writes.
pub const DEFAULT_DIRECT_WRITE_BATCH_SIZE: usize = 256 * 1024;
/// Required alignment for direct-write buffers, offsets, and lengths.
pub const DIRECT_WRITE_ALIGNMENT: usize = 4096;
const ALIGN_MASK: u64 = 0xffff_f000;

pub struct DirectWriter {
    aligned_buf: Vec<u8>,
    rate_limiter: Arc<IoRateLimiter>,
    io_type: IoType,
    batch_size: usize,
    #[cfg(test)]
    write_attempts: usize,
}

impl DirectWriter {
    pub fn new(rate_limiter: Arc<IoRateLimiter>, io_type: IoType) -> Self {
        Self::new_with_batch_size(rate_limiter, io_type, DEFAULT_DIRECT_WRITE_BATCH_SIZE)
    }

    /// Creates a direct writer with the specified batch size.
    ///
    /// The batch size must be positive and aligned for direct I/O.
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
            #[cfg(test)]
            write_attempts: 0,
        }
    }

    fn request_write_quota(&self, bytes: usize) {
        let mut remaining = bytes;
        while remaining > 0 {
            let allowed = self
                .rate_limiter
                .request(self.io_type, IoOp::Write, remaining);
            debug_assert!(allowed > 0 && allowed <= remaining);
            remaining -= allowed;
        }
    }

    pub fn write_to_file(&mut self, buf: &[u8], filename: &PathBuf) -> io::Result<()> {
        let file = open_direct_file(filename, false)?;
        let origin_buf_len = buf.len();
        let mut cursor = 0usize;
        while cursor < buf.len() {
            let mut end = cursor + self.batch_size;
            if end > buf.len() {
                end = buf.len();
            }
            let aligned_batch_len = aligned_len(end - cursor);
            self.request_write_quota(aligned_batch_len);
            self.aligned_buf.truncate(0);
            self.aligned_buf.extend_from_slice(&buf[cursor..end]);
            self.aligned_buf.resize(aligned_batch_len, 0);
            #[cfg(test)]
            {
                self.write_attempts += 1;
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
    use std::fs;

    use tempfile::TempDir;

    use super::*;

    #[test]
    fn test_direct_writer_uses_default_batch_size() {
        let writer = DirectWriter::new(Arc::new(IoRateLimiter::new_for_test()), IoType::Compaction);

        assert_eq!(writer.batch_size, DEFAULT_DIRECT_WRITE_BATCH_SIZE);
    }

    #[test]
    fn test_direct_writer_uses_configured_batch_size() {
        const BATCH_SIZE: usize = 8 * 1024;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("direct-write");
        let data = vec![42; BATCH_SIZE * 2 + 1];
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        let stats = limiter.statistics().unwrap();
        let mut writer = DirectWriter::new_with_batch_size(limiter, IoType::Compaction, BATCH_SIZE);

        writer.write_to_file(&data, &path).unwrap();

        assert_eq!(writer.batch_size, BATCH_SIZE);
        assert_eq!(writer.write_attempts, 3);
        assert_eq!(
            stats.fetch(IoType::Compaction, IoOp::Write),
            BATCH_SIZE * 2 + DIRECT_WRITE_ALIGNMENT
        );
        assert_eq!(fs::read(path).unwrap(), data);
    }

    #[test]
    fn test_direct_writer_accumulates_partial_quota() {
        const BATCH_SIZE: usize = 8 * 1024;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("direct-write-partial-quota");
        let data = vec![42; BATCH_SIZE];
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        limiter.set_io_rate_limit(DIRECT_WRITE_ALIGNMENT * 100);
        let stats = limiter.statistics().unwrap();
        let mut writer = DirectWriter::new_with_batch_size(limiter, IoType::Compaction, BATCH_SIZE);

        writer.write_to_file(&data, &path).unwrap();

        assert_eq!(writer.write_attempts, 1);
        assert_eq!(stats.fetch(IoType::Compaction, IoOp::Write), BATCH_SIZE);
        assert_eq!(fs::read(path).unwrap(), data);
    }
}
