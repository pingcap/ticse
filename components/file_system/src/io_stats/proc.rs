// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cell::Cell,
    fs::File,
    io::{BufRead, BufReader, Seek},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use crossbeam_utils::CachePadded;
use parking_lot::Mutex;
use strum::EnumCount;
use tikv_util::sys::thread;

use crate::{IoBytes, IoType, metrics::IO_STATS_READ_ERRORS};

// The current seven-field proc I/O format is at most 223 bytes (u64::MAX).
const PROC_IO_READER_CAPACITY: usize = 256;

lazy_static! {
    /// Classified I/O totals, including final flushes from exited threads.
    static ref GLOBAL_IO_STATS: [AtomicIoBytes; IoType::COUNT] = Default::default();
    /// Threads that have changed I/O type at least once, retained until TLS exit.
    static ref LOCAL_IO_STATS: Mutex<Vec<Arc<CachePadded<Mutex<LocalIoStats>>>>> =
        Mutex::new(Vec::new());
    /// Serialize complete process/thread samples and retain the Other counter.
    static ref PROCESS_IO_STATS: Mutex<ProcessIoStats> = Mutex::new(ProcessIoStats::new());
}

thread_local! {
    /// A private copy of I/O type. Optimized for hot-path local access.
    static IO_TYPE: Cell<IoType> = const { Cell::new(IoType::Other) };
    /// Only type changes initialize this thread's accounting lifetime.
    static IO_STATS: ThreadIoStats = ThreadIoStats::current();
}

#[derive(Debug)]
struct ProcIoReader {
    path: PathBuf,
    reader: Option<BufReader<File>>,
    line: String,
}

impl ProcIoReader {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            reader: None,
            line: String::new(),
        }
    }

    fn current_thread() -> Self {
        Self::new(
            format!(
                "/proc/{}/task/{}/io",
                thread::process_id(),
                thread::thread_id()
            )
            .into(),
        )
    }

    fn fetch_io_bytes(&mut self) -> Result<IoBytes, String> {
        if self.reader.is_none() {
            self.reader = Some(BufReader::with_capacity(
                PROC_IO_READER_CAPACITY,
                File::open(&self.path).map_err(|e| format!("open {}: {e}", self.path.display()))?,
            ));
        }
        let reader = self.reader.as_mut().unwrap();
        reader
            .seek(std::io::SeekFrom::Start(0))
            .map_err(|e| format!("seek: {e}"))?;
        let mut read = None;
        let mut write = None;
        loop {
            self.line.clear();
            if reader
                .read_line(&mut self.line)
                .map_err(|e| format!("read: {e}"))?
                == 0
            {
                break;
            }
            if !self.line.ends_with('\n') {
                return Err("truncated proc I/O line".to_owned());
            }
            let mut fields = self.line.split_whitespace();
            if let (Some(field), Some(value)) = (fields.next(), fields.next()) {
                match field {
                    "read_bytes:" => {
                        read = Some(
                            value
                                .parse()
                                .map_err(|e| format!("parse read_bytes: {e}"))?,
                        )
                    }
                    "write_bytes:" => {
                        write = Some(
                            value
                                .parse()
                                .map_err(|e| format!("parse write_bytes: {e}"))?,
                        )
                    }
                    _ => {}
                }
            }
        }
        // An exited task may return ESRCH or EOF. Never publish a partial or
        // zero sample: it could move the baseline backwards and double count.
        match (read, write) {
            (Some(read), Some(write)) => Ok(IoBytes { read, write }),
            _ => Err("incomplete proc I/O sample".to_owned()),
        }
    }
}

struct LocalIoStats {
    reader: ProcIoReader,
    io_type: IoType,
    // None means a failed type boundary must establish a fresh baseline.
    last_flushed: Option<IoBytes>,
    finished: bool,
}

impl LocalIoStats {
    fn current() -> Self {
        Self {
            reader: ProcIoReader::current_thread(),
            io_type: IO_TYPE.with(|io_type| io_type.get()),
            last_flushed: Some(IoBytes::default()),
            finished: false,
        }
    }
}

struct ThreadIoStats {
    stats: Arc<CachePadded<Mutex<LocalIoStats>>>,
}

impl ThreadIoStats {
    fn current() -> Self {
        let stats = Arc::new(CachePadded::new(Mutex::new(LocalIoStats::current())));
        LOCAL_IO_STATS.lock().push(Arc::clone(&stats));
        ThreadIoStats { stats }
    }
}

impl Drop for ThreadIoStats {
    fn drop(&mut self) {
        // A collector may retain this sentinel after TLS exit. A successful
        // final flush must not be retried against the exited task's proc file.
        let mut stats = self.stats.lock();
        stats.finished = flush_thread_io(&mut stats);
        drop(stats);
        LOCAL_IO_STATS
            .lock()
            .retain(|registered| !Arc::ptr_eq(registered, &self.stats));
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

/// Flushes classified bytes and advances the baseline even while in Other.
#[inline]
fn flush_thread_io(sentinel: &mut LocalIoStats) -> bool {
    if sentinel.finished {
        return true;
    }
    if let Ok(io_bytes) = sentinel.reader.fetch_io_bytes() {
        if let Some(previous) = sentinel.last_flushed {
            if sentinel.io_type != IoType::Other {
                GLOBAL_IO_STATS[sentinel.io_type as usize]
                    .fetch_add(io_bytes - previous, Ordering::Relaxed);
            }
        }
        sentinel.last_flushed = Some(io_bytes);
        true
    } else {
        IO_STATS_READ_ERRORS.with_label_values(&["thread"]).inc();
        false
    }
}

/// Checks that process I/O accounting is available without registering threads.
pub fn init() -> Result<(), String> {
    PROCESS_IO_STATS
        .lock()
        .reader
        .fetch_io_bytes()
        .map(|_| ())
        .map_err(|e| format!("failed to fetch process I/O bytes from proc: {e}"))
}

/// Flushes the previous type before changing this thread's I/O classification.
pub fn set_io_type(new_io_type: IoType) {
    IO_TYPE.with(|io_type| {
        if io_type.get() != new_io_type {
            // A later TLS destructor may restore its I/O type after the stats
            // context has already completed its final flush.
            let _ = IO_STATS.try_with(|stats| {
                let mut sentinel = stats.stats.lock();
                if !flush_thread_io(&mut sentinel) {
                    // The interval spans an unknown type boundary. Leave it in
                    // Other rather than later charging it to the new type too.
                    sentinel.last_flushed = None;
                }
                sentinel.io_type = new_io_type;
            });
            io_type.set(new_io_type);
        }
    });
}

/// Returns this thread's I/O classification without registering it.
pub fn get_io_type() -> IoType {
    IO_TYPE.with(|io_type| io_type.get())
}

struct ProcessIoStats {
    reader: ProcIoReader,
    other: IoBytes,
}

impl ProcessIoStats {
    fn new() -> Self {
        Self {
            // Kernel process totals retain exited threads and waited-for children.
            reader: ProcIoReader::new("/proc/self/io".into()),
            other: IoBytes::default(),
        }
    }

    fn fetch(&mut self) -> [IoBytes; IoType::COUNT] {
        // Process first, then the registry snapshot: a thread registered before
        // the process read must be flushed before computing the residual.
        let process = self.reader.fetch_io_bytes();
        let sentinels = LOCAL_IO_STATS.lock().clone();
        let mut complete = process.is_ok();
        for sentinel in sentinels {
            complete &= flush_thread_io(&mut sentinel.lock());
        }
        let mut bytes: [IoBytes; IoType::COUNT] = Default::default();
        let mut classified = IoBytes::default();
        for (i, stats) in GLOBAL_IO_STATS.iter().enumerate().skip(1) {
            bytes[i] = stats.load(Ordering::Relaxed);
            classified.read += bytes[i].read;
            classified.write += bytes[i].write;
        }
        if let Ok(process) = process {
            if complete {
                // Classified samples are later than the process sample. This
                // may delay Other; its exported cumulative counter never falls.
                let other = process - classified;
                self.other.read = self.other.read.max(other.read);
                self.other.write = self.other.write.max(other.write);
            }
        } else {
            IO_STATS_READ_ERRORS.with_label_values(&["process"]).inc();
        }
        bytes[IoType::Other as usize] = self.other;
        bytes
    }
}

/// Returns cumulative classified counters and the monotonic process residual.
pub fn fetch_io_bytes() -> [IoBytes; IoType::COUNT] {
    PROCESS_IO_STATS.lock().fetch()
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        os::unix::fs::OpenOptionsExt,
        process::Command,
    };

    use libc::O_DIRECT;
    use maligned::{A512, AsBytes, AsBytesMut};
    use tempfile::{tempdir, tempdir_in};

    use super::*;
    use crate::{BytesFetcher, MetricsManager, WithIoType, metrics::IO_BYTES_VEC};

    static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn prepare_direct_read_file() -> (tempfile::TempDir, PathBuf) {
        let tmp = tempdir_in("/var/tmp").unwrap_or_else(|_| tempdir().unwrap());
        let path = tmp.path().join("direct-read");
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .custom_flags(O_DIRECT)
            .open(&path)
            .unwrap();
        file.write_all(vec![A512::default(); 10].as_bytes())
            .unwrap();
        file.sync_all().unwrap();
        (tmp, path)
    }

    fn read_direct(path: &std::path::Path, blocks: usize) {
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(O_DIRECT)
            .open(path)
            .unwrap();
        let mut block = A512::default();
        for _ in 0..blocks {
            file.read_exact(block.as_bytes_mut()).unwrap();
        }
    }

    fn accumulated_read_bytes(io_type: IoType) -> u64 {
        GLOBAL_IO_STATS[io_type as usize]
            .load(Ordering::Relaxed)
            .read
    }

    #[test]
    fn test_unregistered_io_is_collected_before_init_and_after_exit() {
        // This test compares process-wide bytes with exported counters.
        // Isolate it from unrelated libtest threads and their disk I/O.
        const CHILD: &str = "CSE_PROC_IO_ISOLATED_TEST";
        if std::env::var_os(CHILD).is_none() {
            let status = Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg("io_stats::proc::tests::test_unregistered_io_is_collected_before_init_and_after_exit")
                .arg("--nocapture")
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        let (_tmp, path) = prepare_direct_read_file();
        let mut process = ProcIoReader::new("/proc/self/io".into());
        let before = process.fetch_io_bytes().unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(0);
        let (finish_tx, finish_rx) = std::sync::mpsc::sync_channel(0);
        let worker = std::thread::spawn(move || {
            assert_eq!(get_io_type(), IoType::Other);
            read_direct(&path, 10);
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(O_DIRECT)
                .open(path)
                .unwrap();
            file.write_all(vec![A512::default(); 8].as_bytes()).unwrap();
            file.sync_all().unwrap();
            ready_tx.send(()).unwrap();
            finish_rx.recv().unwrap();
            file.write_all(vec![A512::default(); 8].as_bytes()).unwrap();
            file.sync_all().unwrap();
        });
        ready_rx.recv().unwrap();
        // The worker already performed I/O before collector initialization.
        init().unwrap();
        assert!(LOCAL_IO_STATS.lock().is_empty());
        let mut metrics = MetricsManager::new(BytesFetcher::FromIoStatsCollector());
        metrics.flush(tikv_util::time::Instant::now());
        let read = IO_BYTES_VEC.with_label_values(&["other", "read"]);
        let write = IO_BYTES_VEC.with_label_values(&["other", "write"]);
        assert!(read.get() >= before.read + 5120);
        assert!(write.get() >= before.write + 4096);
        let live_write = write.get();

        finish_tx.send(()).unwrap();
        worker.join().unwrap();
        let before_flush = process.fetch_io_bytes().unwrap();
        metrics.flush(tikv_util::time::Instant::now());
        assert!(write.get() >= live_write + 4096);
        let after_flush = process.fetch_io_bytes().unwrap();
        // Even an isolated process can incur page-fault I/O between samples.
        assert!((before_flush.read..=after_flush.read).contains(&read.get()));
        assert!((before_flush.write..=after_flush.write).contains(&write.get()));
    }

    #[test]
    fn test_thread_exit_flushes_and_unregisters_with_concurrent_fetch() {
        let _guard = TEST_LOCK.lock().unwrap();
        let (_tmp, path) = prepare_direct_read_file();
        let before = accumulated_read_bytes(IoType::Gc);
        for i in 0..32 {
            let path = path.clone();
            let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(0);
            let (finish_tx, finish_rx) = std::sync::mpsc::sync_channel(0);
            let worker = std::thread::spawn(move || {
                set_io_type(IoType::Gc);
                read_direct(&path, 1);
                ready_tx
                    .send(IO_STATS.with(|stats| Arc::clone(&stats.stats)))
                    .unwrap();
                finish_rx.recv().unwrap();
            });
            let stats = ready_rx.recv().unwrap();
            finish_tx.send(()).unwrap();
            if i % 2 == 0 {
                fetch_io_bytes();
            }
            worker.join().unwrap();
            assert_eq!(accumulated_read_bytes(IoType::Gc) - before, (i + 1) * 512);
            assert!(
                !LOCAL_IO_STATS
                    .lock()
                    .iter()
                    .any(|entry| Arc::ptr_eq(entry, &stats))
            );
            // A snapshot retained across exit uses the final flush, not ESRCH.
            let mut stats = stats.lock();
            assert!(stats.finished);
            assert!(flush_thread_io(&mut stats));
        }
    }

    #[test]
    fn test_nested_and_repeated_io_type_transitions() {
        let _guard = TEST_LOCK.lock().unwrap();
        let (_tmp, path) = prepare_direct_read_file();
        let replication_before = accumulated_read_bytes(IoType::Replication);
        let load_balance_before = accumulated_read_bytes(IoType::LoadBalance);
        std::thread::spawn(move || {
            read_direct(&path, 1);
            {
                let _replication = WithIoType::new(IoType::Replication);
                read_direct(&path, 1);
                set_io_type(IoType::Replication);
                {
                    let _load_balance = WithIoType::new(IoType::LoadBalance);
                    read_direct(&path, 1);
                }
                read_direct(&path, 1);
            }
            set_io_type(IoType::Other);
            read_direct(&path, 1);
        })
        .join()
        .unwrap();
        assert_eq!(
            accumulated_read_bytes(IoType::Replication) - replication_before,
            2 * 512
        );
        assert_eq!(
            accumulated_read_bytes(IoType::LoadBalance) - load_balance_before,
            512
        );
    }

    #[test]
    fn test_incomplete_samples_freeze_other_until_recovery() {
        let _guard = TEST_LOCK.lock().unwrap();
        let tmp = tempdir().unwrap();
        let path = tmp.path().join("process-io");
        std::fs::write(&path, "read_bytes: 100\n").unwrap();
        let mut collector = ProcessIoStats::new();
        collector.reader = ProcIoReader::new(path.clone());
        collector.other = IoBytes {
            read: 42,
            write: 42,
        };
        assert_eq!(collector.fetch()[IoType::Other as usize].read, 42);
        std::fs::write(
            &path,
            format!(
                "read_bytes: {}\nwrite_bytes: {}\n",
                u64::MAX / 2,
                u64::MAX / 2
            ),
        )
        .unwrap();
        let thread = ThreadIoStats::current();
        thread.stats.lock().reader = ProcIoReader::new(tmp.path().join("missing-task"));
        assert_eq!(collector.fetch()[IoType::Other as usize].write, 42);
        thread.stats.lock().reader = ProcIoReader::current_thread();
        let recovered = collector.fetch()[IoType::Other as usize];
        assert!(recovered.read > 42 && recovered.write > 42);
        // Later classification can lower the residual, but not the counter.
        std::fs::write(&path, "read_bytes: 0\nwrite_bytes: 0\n").unwrap();
        let later = collector.fetch()[IoType::Other as usize];
        assert_eq!(later.read, recovered.read);
        assert_eq!(later.write, recovered.write);
    }

    #[test]
    fn test_failed_type_boundary_does_not_reclassify_unknown_bytes() {
        let _guard = TEST_LOCK.lock().unwrap();
        let tmp = tempdir().unwrap();
        let path = tmp.path().join("thread-io");
        std::fs::write(&path, "read_bytes: 0\nwrite_bytes: 100\n").unwrap();
        std::thread::spawn(move || {
            IO_STATS.with(|stats| {
                let mut stats = stats.stats.lock();
                stats.reader = ProcIoReader::new(path.clone());
                assert!(flush_thread_io(&mut stats));
            });
            let before = GLOBAL_IO_STATS[IoType::Import as usize]
                .load(Ordering::Relaxed)
                .write;
            std::fs::write(&path, "read_bytes: 0\n").unwrap();
            set_io_type(IoType::Import);
            IO_STATS.with(|stats| assert!(stats.stats.lock().last_flushed.is_none()));
            std::fs::write(&path, "read_bytes: 0\nwrite_bytes: 400\n").unwrap();
            IO_STATS.with(|stats| assert!(flush_thread_io(&mut stats.stats.lock())));
            assert_eq!(
                GLOBAL_IO_STATS[IoType::Import as usize]
                    .load(Ordering::Relaxed)
                    .write,
                before
            );
            std::fs::write(&path, "read_bytes: 0\nwrite_bytes: 512\n").unwrap();
            IO_STATS.with(|stats| assert!(flush_thread_io(&mut stats.stats.lock())));
            assert_eq!(
                GLOBAL_IO_STATS[IoType::Import as usize]
                    .load(Ordering::Relaxed)
                    .write
                    - before,
                112
            );
        })
        .join()
        .unwrap();
    }

    #[test]
    fn test_proc_reader_rejects_partial_samples_and_rewinds() {
        let tmp = tempdir().unwrap();
        let path = tmp.path().join("io");
        let mut reader = ProcIoReader::new(path.clone());
        for content in [
            "",
            "read_bytes: 12\n",
            "write_bytes: 34\n",
            "read_bytes: bad\nwrite_bytes: 34\n",
            "read_bytes: 12\nwrite_bytes: 3",
        ] {
            std::fs::write(&path, content).unwrap();
            assert!(reader.fetch_io_bytes().is_err(), "{:?}", content);
        }
        for (read, write) in [(12, 34), (u64::MAX, u64::MAX)] {
            std::fs::write(&path, format!("rchar: 100\nread_bytes: {read}\nwrite_bytes: {write}\ncancelled_write_bytes: 99\n")).unwrap();
            let actual = reader.fetch_io_bytes().unwrap();
            assert_eq!(actual.read, read);
            assert_eq!(actual.write, write);
        }
    }

    #[bench]
    fn bench_fetch_thread_io_bytes(b: &mut test::Bencher) {
        let mut reader = ProcIoReader::current_thread();
        b.iter(|| reader.fetch_io_bytes().unwrap());
    }
}
