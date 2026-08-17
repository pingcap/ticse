// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cell::Cell,
    fs::File,
    io::{BufRead, BufReader, Seek},
    path::PathBuf,
    str::FromStr,
    sync::{
        Arc, Once, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

use crossbeam_utils::CachePadded;
use parking_lot::Mutex;
use strum::EnumCount;
use tikv_util::sys::thread::{self, Pid};

use crate::{IoBytes, IoType};

const PROC_IO_READER_CAPACITY: usize = 256;

static REGISTER_THREAD_START_HOOK: Once = Once::new();

lazy_static! {
    /// Total I/O bytes read/written by each I/O type.
    static ref GLOBAL_IO_STATS: [AtomicIoBytes; IoType::COUNT] = Default::default();
    /// Active threads whose incremental I/O stats are collected periodically.
    static ref LOCAL_IO_STATS: Mutex<Vec<Weak<CachePadded<Mutex<LocalIoStats>>>>> =
        Mutex::new(Vec::new());
}

thread_local! {
    /// A private copy of I/O type. Optimized for hot-path local access.
    static IO_TYPE: Cell<IoType> = const { Cell::new(IoType::Other) };
    /// The proc accounting lifetime owned by the current thread.
    static IO_STATS: ThreadIoStats = ThreadIoStats::current();
}

#[derive(Debug)]
struct ThreadId {
    pid: Pid,
    tid: Pid,
    proc_reader: Option<BufReader<File>>,
}

impl ThreadId {
    fn current() -> ThreadId {
        let pid = thread::process_id();
        let tid = thread::thread_id();
        ThreadId {
            pid,
            tid,
            proc_reader: None,
        }
    }

    fn fetch_io_bytes(&mut self) -> Result<IoBytes, String> {
        if self.proc_reader.is_none() {
            let path = PathBuf::from("/proc")
                .join(format!("{}", self.pid))
                .join("task")
                .join(format!("{}", self.tid))
                .join("io");
            self.proc_reader = Some(BufReader::with_capacity(
                PROC_IO_READER_CAPACITY,
                File::open(path).map_err(|e| format!("open: {}", e))?,
            ));
        }
        let reader = self.proc_reader.as_mut().unwrap();
        reader
            .seek(std::io::SeekFrom::Start(0))
            .map_err(|e| format!("seek: {}", e))?;
        let mut io_bytes = IoBytes::default();
        for line in reader.lines() {
            match line {
                Ok(line) => {
                    if line.len() > 11 {
                        let mut s = line.split_whitespace();
                        if let (Some(field), Some(value)) = (s.next(), s.next()) {
                            if field.starts_with("read_bytes") {
                                io_bytes.read = u64::from_str(value)
                                    .map_err(|e| format!("parse read_bytes: {}", e))?;
                            } else if field.starts_with("write_bytes") {
                                io_bytes.write = u64::from_str(value)
                                    .map_err(|e| format!("parse write_bytes: {}", e))?;
                            }
                        }
                    }
                }
                // ESRCH 3 No such process
                Err(e) if e.raw_os_error() == Some(3) => break,
                Err(e) => return Err(format!("read: {}", e)),
            }
        }
        Ok(io_bytes)
    }
}

struct LocalIoStats {
    id: ThreadId,
    io_type: IoType,
    last_flushed: IoBytes,
}

impl LocalIoStats {
    fn current() -> Self {
        LocalIoStats {
            id: ThreadId::current(),
            io_type: IO_TYPE.with(|io_type| io_type.get()),
            last_flushed: IoBytes::default(),
        }
    }
}

struct ThreadIoStats {
    stats: Arc<CachePadded<Mutex<LocalIoStats>>>,
}

impl ThreadIoStats {
    fn current() -> Self {
        let stats = Arc::new(CachePadded::new(Mutex::new(LocalIoStats::current())));
        LOCAL_IO_STATS.lock().push(Arc::downgrade(&stats));
        ThreadIoStats { stats }
    }
}

impl Drop for ThreadIoStats {
    fn drop(&mut self) {
        // TLS destructors run before Linux removes the thread from procfs, so
        // account bytes produced since the last periodic flush before the
        // thread-owned sentinel disappears.
        flush_thread_io(&mut self.stats.lock());

        // Periodic proc collection may be disabled after initialization falls
        // back to rate-limiter counters. Remove this registration eagerly so
        // exited threads cannot accumulate as dead weak entries in that mode.
        let stats = Arc::downgrade(&self.stats);
        LOCAL_IO_STATS
            .lock()
            .retain(|registered| !registered.ptr_eq(&stats));
    }
}

#[derive(Default)]
struct AtomicIoBytes {
    read: AtomicU64,
    write: AtomicU64,
}

impl AtomicIoBytes {
    fn load(&self, order: Ordering) -> IoBytes {
        IoBytes {
            read: self.read.load(order),
            write: self.write.load(order),
        }
    }

    fn fetch_add(&self, other: IoBytes, order: Ordering) {
        self.read.fetch_add(other.read, order);
        self.write.fetch_add(other.write, order);
    }
}

/// Flushes the local I/O stats to global I/O stats.
#[inline]
fn flush_thread_io(sentinel: &mut LocalIoStats) {
    if let Ok(io_bytes) = sentinel.id.fetch_io_bytes() {
        GLOBAL_IO_STATS[sentinel.io_type as usize]
            .fetch_add(io_bytes - sentinel.last_flushed, Ordering::Relaxed);
        sentinel.last_flushed = io_bytes;
    }
}

pub fn init() -> Result<(), String> {
    ThreadId::current()
        .fetch_io_bytes()
        .map_err(|e| format!("failed to fetch I/O bytes from proc: {}", e))?;

    register_io_stats_for_current_thread();
    REGISTER_THREAD_START_HOOK.call_once(|| {
        thread::hook_thread_start(Box::new(register_io_stats_for_current_thread));
    });
    Ok(())
}

/// Registers the current thread with the procfs I/O collector.
///
/// [`init`] registers its caller and repository-managed thread builders. Call
/// this explicitly from external executors that bypass those builders and may
/// perform I/O without first changing their [`IoType`].
pub fn register_io_stats_for_current_thread() {
    let _ = IO_STATS.try_with(|_| {});
}

pub fn set_io_type(new_io_type: IoType) {
    IO_TYPE.with(|io_type| {
        if io_type.get() != new_io_type {
            // A later TLS destructor may restore its I/O type after the stats
            // context has already completed its final flush.
            let _ = IO_STATS.try_with(|stats| {
                let mut sentinel = stats.stats.lock();
                flush_thread_io(&mut sentinel);
                sentinel.io_type = new_io_type;
            });
            io_type.set(new_io_type);
        }
    });
}

pub fn get_io_type() -> IoType {
    IO_TYPE.with(|io_type| io_type.get())
}

pub fn fetch_io_bytes() -> [IoBytes; IoType::COUNT] {
    let mut bytes: [IoBytes; IoType::COUNT] = Default::default();
    let sentinels = {
        let mut registered = LOCAL_IO_STATS.lock();
        let mut active = Vec::with_capacity(registered.len());
        registered.retain(|sentinel| {
            if let Some(sentinel) = sentinel.upgrade() {
                active.push(sentinel);
                true
            } else {
                false
            }
        });
        active
    };
    for sentinel in sentinels {
        flush_thread_io(&mut sentinel.lock());
    }
    for i in 0..IoType::COUNT {
        bytes[i] = GLOBAL_IO_STATS[i].load(Ordering::Relaxed);
    }
    bytes
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        os::unix::fs::OpenOptionsExt,
    };

    use libc::O_DIRECT;
    use maligned::{A512, AsBytes, AsBytesMut};
    use tempfile::{tempdir, tempdir_in};
    use tikv_util::{
        sys::thread::StdThreadBuildWrapper,
        yatp_pool::{DefaultTicker, YatpPoolBuilder},
    };

    use super::*;
    use crate::{OpenOptions, WithIoType};

    static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn prepare_direct_read_file() -> (tempfile::TempDir, PathBuf) {
        let tmp = tempdir_in("/var/tmp").unwrap_or_else(|_| tempdir().unwrap());
        let file_path = tmp.path().join("direct-read");
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .custom_flags(O_DIRECT)
            .open(&file_path)
            .unwrap();
        file.write_all(vec![A512::default(); 10].as_bytes())
            .unwrap();
        file.sync_all().unwrap();
        (tmp, file_path)
    }

    fn read_direct(file_path: &std::path::Path, blocks: usize) {
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(O_DIRECT)
            .open(file_path)
            .unwrap();
        let mut block = A512::default();
        for _ in 0..blocks {
            file.read_exact(block.as_bytes_mut()).unwrap();
        }
    }

    fn global_read_bytes(io_type: IoType) -> u64 {
        fetch_io_bytes()[io_type as usize].read
    }

    fn accumulated_read_bytes(io_type: IoType) -> u64 {
        GLOBAL_IO_STATS[io_type as usize]
            .load(Ordering::Relaxed)
            .read
    }

    #[test]
    fn test_default_io_type_is_registered_and_accounted() {
        let _guard = TEST_LOCK.lock().unwrap();
        let (_tmp, file_path) = prepare_direct_read_file();
        init().unwrap();
        let before = global_read_bytes(IoType::Other);
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(0);
        let (finish_tx, finish_rx) = std::sync::mpsc::sync_channel(0);

        let handle = std::thread::Builder::new()
            .spawn_wrapper(move || {
                assert_eq!(get_io_type(), IoType::Other);
                read_direct(&file_path, 10);
                ready_tx.send(()).unwrap();
                finish_rx.recv().unwrap();
            })
            .unwrap();

        ready_rx.recv().unwrap();
        assert_eq!(global_read_bytes(IoType::Other) - before, 10 * 512);
        assert_eq!(global_read_bytes(IoType::Other) - before, 10 * 512);
        finish_tx.send(()).unwrap();
        handle.join().unwrap();
        assert_eq!(global_read_bytes(IoType::Other) - before, 10 * 512);
    }

    #[test]
    fn test_tagged_io_type_is_accounted() {
        let _guard = TEST_LOCK.lock().unwrap();
        let (_tmp, file_path) = prepare_direct_read_file();
        let before = global_read_bytes(IoType::ForegroundRead);
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(0);
        let (finish_tx, finish_rx) = std::sync::mpsc::sync_channel(0);

        let handle = std::thread::spawn(move || {
            set_io_type(IoType::ForegroundRead);
            read_direct(&file_path, 10);
            ready_tx.send(()).unwrap();
            finish_rx.recv().unwrap();
        });

        ready_rx.recv().unwrap();
        assert_eq!(global_read_bytes(IoType::ForegroundRead) - before, 10 * 512);
        finish_tx.send(()).unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn test_yatp_thread_start_hook_registers_default_io_type() {
        let _guard = TEST_LOCK.lock().unwrap();
        let (_tmp, file_path) = prepare_direct_read_file();
        init().unwrap();
        let before = global_read_bytes(IoType::Other);
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(0);
        let (finish_tx, finish_rx) = std::sync::mpsc::sync_channel(0);
        let mut builder = YatpPoolBuilder::new(DefaultTicker);
        builder
            .name_prefix("io-stats-default-test")
            .thread_count(1, 1, 1);
        let pool = builder.build_future_pool();

        pool.spawn(async move {
            assert_eq!(get_io_type(), IoType::Other);
            read_direct(&file_path, 10);
            ready_tx.send(()).unwrap();
            finish_rx.recv().unwrap();
        })
        .unwrap();

        ready_rx.recv().unwrap();
        assert_eq!(global_read_bytes(IoType::Other) - before, 10 * 512);
        finish_tx.send(()).unwrap();
        pool.shutdown();
        assert_eq!(global_read_bytes(IoType::Other) - before, 10 * 512);
    }

    #[test]
    fn test_pre_registration_io_is_accounted_as_other() {
        let _guard = TEST_LOCK.lock().unwrap();
        let (_tmp, file_path) = prepare_direct_read_file();
        let other_before = global_read_bytes(IoType::Other);
        let foreground_before = global_read_bytes(IoType::ForegroundRead);

        std::thread::spawn(move || {
            read_direct(&file_path, 1);
            set_io_type(IoType::ForegroundRead);
            read_direct(&file_path, 1);
        })
        .join()
        .unwrap();

        assert_eq!(global_read_bytes(IoType::Other) - other_before, 512);
        assert_eq!(
            global_read_bytes(IoType::ForegroundRead) - foreground_before,
            512
        );
    }

    #[test]
    fn test_thread_exit_flushes_before_proc_task_disappears() {
        let _guard = TEST_LOCK.lock().unwrap();
        let (_tmp, file_path) = prepare_direct_read_file();
        let before = global_read_bytes(IoType::Export);

        let tid = std::thread::spawn(move || {
            set_io_type(IoType::Export);
            read_direct(&file_path, 10);
            thread::thread_id()
        })
        .join()
        .unwrap();

        let task_path = PathBuf::from("/proc")
            .join(thread::process_id().to_string())
            .join("task")
            .join(tid.to_string());
        assert!(!task_path.exists());
        assert_eq!(accumulated_read_bytes(IoType::Export) - before, 10 * 512);
    }

    #[test]
    fn test_thread_exit_removes_registration_without_fetch() {
        let _guard = TEST_LOCK.lock().unwrap();
        fetch_io_bytes();
        let registered_before = LOCAL_IO_STATS.lock().len();

        for _ in 0..32 {
            std::thread::spawn(register_io_stats_for_current_thread)
                .join()
                .unwrap();
        }

        assert_eq!(LOCAL_IO_STATS.lock().len(), registered_before);
    }

    #[test]
    fn test_get_io_type_does_not_register_thread() {
        let _guard = TEST_LOCK.lock().unwrap();
        fetch_io_bytes();
        let registered_before = LOCAL_IO_STATS.lock().len();
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(0);
        let (finish_tx, finish_rx) = std::sync::mpsc::sync_channel(0);

        let handle = std::thread::spawn(move || {
            assert_eq!(get_io_type(), IoType::Other);
            ready_tx.send(()).unwrap();
            finish_rx.recv().unwrap();
        });
        ready_rx.recv().unwrap();
        assert_eq!(LOCAL_IO_STATS.lock().len(), registered_before);
        finish_tx.send(()).unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn test_fetch_racing_with_thread_exit_counts_once() {
        let _guard = TEST_LOCK.lock().unwrap();
        let (_tmp, file_path) = prepare_direct_read_file();
        let before = global_read_bytes(IoType::Gc);

        for _ in 0..32 {
            let file_path = file_path.clone();
            let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(0);
            let (finish_tx, finish_rx) = std::sync::mpsc::sync_channel(0);
            let handle = std::thread::spawn(move || {
                set_io_type(IoType::Gc);
                read_direct(&file_path, 1);
                ready_tx.send(()).unwrap();
                finish_rx.recv().unwrap();
            });

            ready_rx.recv().unwrap();
            finish_tx.send(()).unwrap();
            fetch_io_bytes();
            handle.join().unwrap();
        }

        assert_eq!(global_read_bytes(IoType::Gc) - before, 32 * 512);
    }

    #[test]
    fn test_nested_and_repeated_io_type_transitions() {
        let _guard = TEST_LOCK.lock().unwrap();
        let (_tmp, file_path) = prepare_direct_read_file();
        let replication_before = global_read_bytes(IoType::Replication);
        let load_balance_before = global_read_bytes(IoType::LoadBalance);
        let other_before = global_read_bytes(IoType::Other);

        std::thread::spawn(move || {
            register_io_stats_for_current_thread();
            {
                let _replication = WithIoType::new(IoType::Replication);
                read_direct(&file_path, 1);
                set_io_type(IoType::Replication);
                {
                    let _load_balance = WithIoType::new(IoType::LoadBalance);
                    read_direct(&file_path, 1);
                }
                read_direct(&file_path, 1);
            }
            set_io_type(IoType::Other);
            read_direct(&file_path, 1);
        })
        .join()
        .unwrap();

        assert_eq!(
            global_read_bytes(IoType::Replication) - replication_before,
            2 * 512
        );
        assert_eq!(
            global_read_bytes(IoType::LoadBalance) - load_balance_before,
            512
        );
        assert_eq!(global_read_bytes(IoType::Other) - other_before, 512);
    }

    #[test]
    fn test_read_bytes() {
        let _guard = TEST_LOCK.lock().unwrap();
        let tmp = tempdir_in("/var/tmp").unwrap_or_else(|_| tempdir().unwrap());
        let file_path = tmp.path().join("test_read_bytes.txt");
        let mut id = ThreadId::current();
        let _type = WithIoType::new(IoType::Compaction);
        {
            let mut f = OpenOptions::new()
                .write(true)
                .create(true)
                .custom_flags(O_DIRECT)
                .open(&file_path)
                .unwrap();
            let w = vec![A512::default(); 10];
            f.write_all(w.as_bytes()).unwrap();
            f.sync_all().unwrap();
        }
        let mut f = OpenOptions::new()
            .read(true)
            .custom_flags(O_DIRECT)
            .open(&file_path)
            .unwrap();
        let mut w = vec![A512::default(); 1];
        let base_local_bytes = id.fetch_io_bytes().unwrap();
        for i in 1..=10 {
            f.read_exact(w.as_bytes_mut()).unwrap();

            let local_bytes = id.fetch_io_bytes().unwrap();
            assert_eq!(i * 512 + base_local_bytes.read, local_bytes.read);
        }
    }

    #[test]
    fn test_write_bytes() {
        let _guard = TEST_LOCK.lock().unwrap();
        let tmp = tempdir_in("/var/tmp").unwrap_or_else(|_| tempdir().unwrap());
        let file_path = tmp.path().join("test_write_bytes.txt");
        let mut id = ThreadId::current();
        let _type = WithIoType::new(IoType::Compaction);
        let mut f = OpenOptions::new()
            .write(true)
            .create(true)
            .custom_flags(O_DIRECT)
            .open(file_path)
            .unwrap();
        let w = vec![A512::default(); 8];
        let base_local_bytes = id.fetch_io_bytes().unwrap();
        for i in 1..=10 {
            f.write_all(w.as_bytes()).unwrap();
            f.sync_all().unwrap();

            let local_bytes = id.fetch_io_bytes().unwrap();
            assert_eq!(i * 4096 + base_local_bytes.write, local_bytes.write);
        }
    }

    #[bench]
    fn bench_fetch_thread_io_bytes(b: &mut test::Bencher) {
        let mut id = ThreadId::current();
        b.iter(|| id.fetch_io_bytes().unwrap());
    }
}
