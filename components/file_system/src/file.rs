// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(target_os = "linux")]
use std::os::unix::fs::OpenOptionsExt;
use std::{
    fmt::{self, Debug, Formatter},
    fs,
    io::{self, Read, Seek, Write},
    path::Path,
    sync::Arc,
};

// Extention Traits
use fs2::FileExt;

use super::{
    DeviceIoLimiter, IoOp, IoRateLimiter, IoType, LowIoSession, get_io_rate_limiter, get_io_type,
};

/// A wrapper around `std::fs::File` with capability to track and regulate IO
/// flow.
pub struct File {
    inner: fs::File,
    limiter: Option<Arc<IoRateLimiter>>,
    device_limiter: Option<Arc<DeviceIoLimiter>>,
}

impl Debug for File {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.inner)
    }
}

impl File {
    fn new(inner: fs::File, limiter: Option<Arc<IoRateLimiter>>) -> Self {
        #[cfg(unix)]
        let device_limiter = limiter.as_ref().and_then(|limiter| {
            inner
                .metadata()
                .ok()
                .map(|metadata| limiter.device_limiter(metadata.dev()))
        });
        #[cfg(not(unix))]
        let device_limiter = None;
        Self {
            inner,
            limiter,
            device_limiter,
        }
    }

    pub fn open<P: AsRef<Path>>(path: P) -> io::Result<File> {
        let inner = fs::File::open(path)?;
        Ok(File::new(inner, get_io_rate_limiter()))
    }

    pub fn open_with_limiter<P: AsRef<Path>>(
        path: P,
        limiter: Option<Arc<IoRateLimiter>>,
    ) -> io::Result<File> {
        let inner = fs::File::open(path)?;
        Ok(File::new(inner, limiter))
    }

    pub fn create<P: AsRef<Path>>(path: P) -> io::Result<File> {
        let inner = fs::File::create(path)?;
        Ok(File::new(inner, get_io_rate_limiter()))
    }

    #[cfg(test)]
    pub fn create_with_limiter<P: AsRef<Path>>(
        path: P,
        limiter: Option<Arc<IoRateLimiter>>,
    ) -> io::Result<File> {
        let inner = fs::File::create(path)?;
        Ok(File::new(inner, limiter))
    }

    pub fn from_raw_file(file: fs::File) -> io::Result<File> {
        Ok(File::new(file, get_io_rate_limiter()))
    }

    pub fn sync_all(&self) -> io::Result<()> {
        self.inner.sync_all()
    }

    pub fn sync_data(&self) -> io::Result<()> {
        self.inner.sync_data()
    }

    pub fn set_len(&self, size: u64) -> io::Result<()> {
        self.inner.set_len(size)
    }

    pub fn metadata(&self) -> io::Result<fs::Metadata> {
        self.inner.metadata()
    }

    pub fn try_clone(&self) -> io::Result<File> {
        let inner = self.inner.try_clone()?;
        Ok(File {
            inner,
            limiter: self.limiter.clone(),
            device_limiter: self.device_limiter.clone(),
        })
    }

    pub fn set_permissions(&self, perm: fs::Permissions) -> io::Result<()> {
        self.inner.set_permissions(perm)
    }

    fn request(
        &self,
        io_type: IoType,
        io_op: IoOp,
        bytes: usize,
        low_session: Option<&LowIoSession>,
    ) -> usize {
        let Some(limiter) = &self.limiter else {
            return bytes;
        };
        let Some(device_limiter) = &self.device_limiter else {
            return limiter.request(io_type, io_op, bytes);
        };

        let automatically_admitted = if let Some(low_session) = low_session {
            low_session.reserve(1, bytes as u64);
            true
        } else if io_type == IoType::NewPeerSnapshot {
            false
        } else {
            device_limiter.reserve_high(1, bytes as u64)
        };
        if !automatically_admitted {
            return limiter.request(io_type, io_op, bytes);
        }
        limiter.record_device_io(io_type, io_op, bytes);
        bytes
    }
}

impl Read for File {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.limiter.is_some() {
            let io_type = get_io_type();
            let low_session = (io_type == IoType::NewPeerSnapshot)
                .then_some(self.device_limiter.as_ref())
                .flatten()
                .and_then(|limiter| limiter.begin_low());
            let mut remains = buf.len();
            let mut pos = 0;
            while remains > 0 {
                let allowed = self.request(io_type, IoOp::Read, remains, low_session.as_ref());
                let read = self.inner.read(&mut buf[pos..pos + allowed])?;
                pos += read;
                remains -= read;
                if read == 0 {
                    break;
                }
            }
            Ok(pos)
        } else {
            self.inner.read(buf)
        }
    }
}

impl Seek for File {
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        self.inner.seek(pos)
    }
}

impl Write for File {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.limiter.is_some() {
            let io_type = get_io_type();
            let low_session = (io_type == IoType::NewPeerSnapshot)
                .then_some(self.device_limiter.as_ref())
                .flatten()
                .and_then(|limiter| limiter.begin_low());
            let mut remains = buf.len();
            let mut pos = 0;
            while remains > 0 {
                let allowed = self.request(io_type, IoOp::Write, remains, low_session.as_ref());
                let written = self.inner.write(&buf[pos..pos + allowed])?;
                pos += written;
                remains -= written;
                if written == 0 {
                    break;
                }
            }
            Ok(pos)
        } else {
            self.inner.write(buf)
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// fs2::FileExt
impl File {
    pub fn duplicate(&self) -> io::Result<File> {
        Ok(File {
            inner: self.inner.duplicate()?,
            limiter: self.limiter.clone(),
            device_limiter: self.device_limiter.clone(),
        })
    }

    pub fn allocated_size(&self) -> io::Result<u64> {
        self.inner.allocated_size()
    }

    pub fn allocate(&self, len: u64) -> io::Result<()> {
        self.inner.allocate(len)
    }

    pub fn lock_shared(&self) -> io::Result<()> {
        fs2::FileExt::lock_shared(&self.inner)
    }

    pub fn lock_exclusive(&self) -> io::Result<()> {
        self.inner.lock_exclusive()
    }

    pub fn try_lock_shared(&self) -> io::Result<()> {
        fs2::FileExt::try_lock_shared(&self.inner)
    }

    pub fn try_lock_exclusive(&self) -> io::Result<()> {
        self.inner.try_lock_exclusive()
    }

    pub fn unlock(&self) -> io::Result<()> {
        fs2::FileExt::unlock(&self.inner)
    }
}

pub struct OpenOptions(fs::OpenOptions);

impl OpenOptions {
    pub fn new() -> Self {
        OpenOptions(fs::OpenOptions::new())
    }

    pub fn read(&mut self, read: bool) -> &mut Self {
        self.0.read(read);
        self
    }

    pub fn write(&mut self, write: bool) -> &mut Self {
        self.0.write(write);
        self
    }

    pub fn append(&mut self, append: bool) -> &mut Self {
        self.0.append(append);
        self
    }

    pub fn truncate(&mut self, truncate: bool) -> &mut Self {
        self.0.truncate(truncate);
        self
    }

    pub fn create(&mut self, create: bool) -> &mut Self {
        self.0.create(create);
        self
    }

    pub fn create_new(&mut self, create_new: bool) -> &mut Self {
        self.0.create_new(create_new);
        self
    }

    pub fn open<P: AsRef<Path>>(&self, path: P) -> io::Result<File> {
        File::from_raw_file(self.0.open(path)?)
    }
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(target_os = "linux")]
impl OpenOptionsExt for OpenOptions {
    fn mode(&mut self, mode: u32) -> &mut Self {
        self.0.mode(mode);
        self
    }

    fn custom_flags(&mut self, flags: i32) -> &mut Self {
        self.0.custom_flags(flags);
        self
    }
}

#[cfg(test)]
mod tests {
    use tempfile::Builder;

    use super::{super::*, *};

    #[test]
    fn test_instrumented_file() {
        let tmp_dir = Builder::new()
            .prefix("test_instrumented_file")
            .tempdir()
            .unwrap();
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        // make sure read at most one bytes at a time
        limiter.set_io_rate_limit(20 /* 1s / refill_period */);
        let stats = limiter.statistics().unwrap();

        let tmp_file = tmp_dir.path().join("instrumented.txt");
        let content = String::from("drink full and descend");
        {
            let _guard = WithIoType::new(IoType::ForegroundWrite);
            let mut f = File::create_with_limiter(&tmp_file, Some(limiter.clone())).unwrap();
            f.write_all(content.as_bytes()).unwrap();
            f.sync_all().unwrap();
            assert_eq!(
                stats.fetch(IoType::ForegroundWrite, IoOp::Write),
                content.len()
            );
        }
        {
            let _guard = WithIoType::new(IoType::Export);
            let mut buffer = String::new();
            let mut f = File::open_with_limiter(&tmp_file, Some(limiter)).unwrap();
            assert_eq!(f.read_to_string(&mut buffer).unwrap(), content.len());
            assert_eq!(buffer, content);
            // read_to_string only exit when file.read() returns zero, which means
            // it requires two EOF reads to finish the call.
            assert_eq!(stats.fetch(IoType::Export, IoOp::Read), content.len() + 2);
        }
    }

    #[cfg(unix)]
    #[test]
    fn test_device_aware_file_accounts_reads_and_writes() {
        let tmp_dir = Builder::new()
            .prefix("test_device_aware_file")
            .tempdir()
            .unwrap();
        let st_dev = std::fs::metadata(tmp_dir.path()).unwrap().dev();
        let limiter = Arc::new(IoRateLimiter::new(IoRateLimitMode::WriteOnly, true, true));
        assert!(limiter.set_device_io_budget(st_dev, IoBudget::new(10_000, 1_000_000).unwrap()));
        let stats = limiter.statistics().unwrap();
        let path = tmp_dir.path().join("device-aware");
        let content = b"read and write share one device budget";

        {
            let _guard = WithIoType::new(IoType::ForegroundWrite);
            let mut file = File::create_with_limiter(&path, Some(limiter.clone())).unwrap();
            assert!(file.device_limiter.is_some());
            file.write_all(content).unwrap();
        }
        {
            let _guard = WithIoType::new(IoType::ForegroundRead);
            let mut file = File::open_with_limiter(&path, Some(limiter)).unwrap();
            assert!(file.device_limiter.is_some());
            let mut actual = vec![0; content.len()];
            file.read_exact(&mut actual).unwrap();
            assert_eq!(actual, content);
        }

        assert_eq!(
            stats.fetch(IoType::ForegroundWrite, IoOp::Write),
            content.len()
        );
        assert_eq!(
            stats.fetch(IoType::ForegroundRead, IoOp::Read),
            content.len()
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_open_file_observes_later_activation_and_fallback() {
        let tmp_dir = Builder::new()
            .prefix("test_device_slot_transition")
            .tempdir()
            .unwrap();
        let st_dev = std::fs::metadata(tmp_dir.path()).unwrap().dev();
        let limiter = Arc::new(IoRateLimiter::new_for_test());
        let path = tmp_dir.path().join("device-slot-transition");
        let mut file = File::create_with_limiter(&path, Some(limiter.clone())).unwrap();
        let device = file.device_limiter.as_ref().unwrap().clone();
        assert!(!device.is_active());

        assert!(limiter.set_device_io_budget(st_dev, IoBudget::new(10_000, 1_000_000).unwrap()));
        assert!(device.is_active());
        file.write_all(b"automatic").unwrap();

        limiter.clear_device_io_budget(st_dev);
        assert!(!device.is_active());
        file.write_all(b"manual fallback").unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn test_unix_file_allocate_failure() {
        let tmp_dir = Builder::new()
            .prefix("test_unix_file_allocate_failure")
            .tempdir()
            .unwrap();
        let data_path = tmp_dir.path();
        let file_path = data_path.join(SPACE_PLACEHOLDER_FILE);
        let f = File::create(file_path).unwrap();
        // EINVAL when len == 0.
        assert_eq!(
            f.allocate(0).unwrap_err().raw_os_error().unwrap(),
            libc::EINVAL
        );
    }
}
