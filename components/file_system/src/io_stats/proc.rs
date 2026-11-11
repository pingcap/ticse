// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cell::Cell,
    fs::File,
    io::{BufRead, BufReader, Seek},
    path::PathBuf,
    str::FromStr,
    sync::{
        Arc, Once,
        atomic::{AtomicU64, Ordering},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use crossbeam_utils::CachePadded;
use parking_lot::Mutex;
use prometheus::{
    GaugeVec, IntCounter, IntGaugeVec, register_gauge_vec, register_int_counter,
    register_int_gauge_vec,
};
use strum::EnumCount;
use tikv_util::sys::thread::{self, Pid};

use crate::{IoBytes, IoType};

const PROC_IO_READER_CAPACITY: usize = 256;

static REGISTER_THREAD_START_HOOK: Once = Once::new();

lazy_static! {
    // Experimental paired collector: the original metric remains the reference.
    static ref RESIDUAL_EXPERIMENT: Mutex<ResidualExperiment> = Mutex::new(ResidualExperiment::default());
    static ref EXPERIMENT_BYTES: IntGaugeVec = register_int_gauge_vec!(
        "tikv_io_experiment_bytes", "Paired collector cumulative byte snapshots", &["source", "op"]
    ).unwrap();
    static ref EXPERIMENT_SAMPLE: GaugeVec = register_gauge_vec!(
        "tikv_io_experiment_sample", "Paired collector timing and completeness", &["field"]
    ).unwrap();
    static ref EXPERIMENT_FAILURES: IntCounter = register_int_counter!(
        "tikv_io_experiment_failures_total", "Incomplete process or classified thread samples"
    ).unwrap();
    /// Total I/O bytes read/written by each I/O type.
    static ref GLOBAL_IO_STATS: [AtomicIoBytes; IoType::COUNT] = Default::default();
    /// Active threads whose incremental I/O stats are collected periodically.
    static ref LOCAL_IO_STATS: Mutex<Vec<Arc<CachePadded<Mutex<LocalIoStats>>>>> =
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
        read_io_bytes(reader)
    }
}

// A partial proc read must not become a zero-valued successful sample.
fn read_io_bytes(reader: &mut BufReader<File>) -> Result<IoBytes, String> {
    reader
        .seek(std::io::SeekFrom::Start(0))
        .map_err(|e| format!("seek: {e}"))?;
    let mut read = None;
    let mut write = None;
    for line in reader.lines() {
        let line = line.map_err(|e| format!("read: {e}"))?;
        let mut fields = line.split_whitespace();
        if let (Some(field), Some(value)) = (fields.next(), fields.next()) {
            match field {
                "read_bytes:" => {
                    read = Some(u64::from_str(value).map_err(|e| format!("parse read_bytes: {e}"))?)
                }
                "write_bytes:" => {
                    write =
                        Some(u64::from_str(value).map_err(|e| format!("parse write_bytes: {e}"))?)
                }
                _ => {}
            }
        }
    }
    match (read, write) {
        (Some(read), Some(write)) => Ok(IoBytes { read, write }),
        _ => Err("incomplete proc I/O sample".to_owned()),
    }
}

struct LocalIoStats {
    id: ThreadId,
    io_type: IoType,
    last_flushed: IoBytes,
    was_typed: bool,
}

impl LocalIoStats {
    fn current() -> Self {
        LocalIoStats {
            id: ThreadId::current(),
            io_type: IO_TYPE.with(|io_type| io_type.get()),
            last_flushed: IoBytes::default(),
            was_typed: IO_TYPE.with(|io_type| io_type.get() != IoType::Other),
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
        // TLS destructors run before Linux removes the thread from procfs, so
        // account bytes produced since the last periodic flush before the
        // thread-owned sentinel disappears.
        flush_thread_io(&mut self.stats.lock());

        // The TLS owner removes its registration even without periodic fetches.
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

/// Flushes the local I/O stats to global I/O stats.
#[inline]
fn flush_thread_io(sentinel: &mut LocalIoStats) -> bool {
    if let Ok(io_bytes) = sentinel.id.fetch_io_bytes() {
        GLOBAL_IO_STATS[sentinel.io_type as usize]
            .fetch_add(io_bytes - sentinel.last_flushed, Ordering::Relaxed);
        sentinel.last_flushed = io_bytes;
        true
    } else {
        false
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
                sentinel.was_typed |= new_io_type != IoType::Other;
            });
            io_type.set(new_io_type);
        }
    });
}

pub fn get_io_type() -> IoType {
    IO_TYPE.with(|io_type| io_type.get())
}

#[derive(Default)]
struct ResidualExperiment {
    process: Option<BufReader<File>>,
    other: IoBytes,
    samples: u64,
}

impl ResidualExperiment {
    fn process_bytes(&mut self) -> Result<IoBytes, String> {
        if self.process.is_none() {
            self.process = Some(BufReader::with_capacity(
                PROC_IO_READER_CAPACITY,
                File::open("/proc/self/io").map_err(|e| format!("open process: {e}"))?,
            ));
        }
        read_io_bytes(self.process.as_mut().unwrap())
    }
}

fn publish_bytes(source: &str, bytes: IoBytes) {
    EXPERIMENT_BYTES
        .with_label_values(&[source, "read"])
        .set(bytes.read as i64);
    EXPERIMENT_BYTES
        .with_label_values(&[source, "write"])
        .set(bytes.write as i64);
}

pub fn fetch_io_bytes() -> [IoBytes; IoType::COUNT] {
    // Serialize complete sample cycles without adding a lock to I/O operations.
    let mut experiment = RESIDUAL_EXPERIMENT.lock();
    let start = Instant::now();
    // Read the process BEFORE taking the registry snapshot, then flush every
    // thread that has ever been classified. Never-typed threads are only read
    // afterwards for the reference collector, outside the residual window.
    let process_before = experiment.process_bytes();
    let process_read = Instant::now();
    let sentinels = LOCAL_IO_STATS.lock().clone();
    let mut complete = process_before.is_ok();
    let mut typed_count = 0;
    for sentinel in &sentinels {
        let mut local = sentinel.lock();
        if local.was_typed {
            complete &= flush_thread_io(&mut local);
            typed_count += 1;
        }
    }
    let mut bytes: [IoBytes; IoType::COUNT] = Default::default();
    let mut typed = IoBytes::default();
    for (i, counter) in GLOBAL_IO_STATS.iter().enumerate().skip(1) {
        bytes[i] = counter.load(Ordering::Relaxed);
        typed.read += bytes[i].read;
        typed.write += bytes[i].write;
    }
    let typed_read = Instant::now();
    let process_after = experiment.process_bytes();
    if let Ok(process) = process_before {
        publish_bytes("process_before", process);
        if complete {
            let residual = process - typed;
            experiment.other.read = experiment.other.read.max(residual.read);
            experiment.other.write = experiment.other.write.max(residual.write);
        }
    }
    let bracket_complete = process_after.is_ok();
    if let Ok(process) = process_after {
        publish_bytes("process_after", process);
    }
    publish_bytes("typed", typed);
    publish_bytes("residual_other", experiment.other);
    if !complete {
        EXPERIMENT_FAILURES.inc();
    }
    // Complete the original collector after the residual snapshot. Re-read
    // all counters because type transitions may have flushed in the meantime.
    for sentinel in &sentinels {
        let mut local = sentinel.lock();
        if !local.was_typed {
            flush_thread_io(&mut local);
        }
    }
    for (i, counter) in GLOBAL_IO_STATS.iter().enumerate() {
        bytes[i] = counter.load(Ordering::Relaxed);
    }
    let reference_read = Instant::now();
    publish_bytes("registered_other", bytes[IoType::Other as usize]);
    experiment.samples += 1;
    for (field, value) in [
        (
            "process_read_seconds",
            process_read.duration_since(start).as_secs_f64(),
        ),
        (
            "typed_window_seconds",
            typed_read.duration_since(process_read).as_secs_f64(),
        ),
        (
            "residual_total_seconds",
            typed_read.duration_since(start).as_secs_f64(),
        ),
        (
            "reference_extra_seconds",
            reference_read.duration_since(typed_read).as_secs_f64(),
        ),
        ("registered_threads", sentinels.len() as f64),
        ("typed_threads", typed_count as f64),
        ("complete", f64::from(complete)),
        ("bracket_complete", f64::from(bracket_complete)),
        ("sequence", experiment.samples as f64),
        (
            "unix_time_seconds",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs_f64(),
        ),
    ] {
        EXPERIMENT_SAMPLE.with_label_values(&[field]).set(value);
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
    use crate::{BytesFetcher, MetricsManager, OpenOptions, WithIoType, metrics::IO_BYTES_VEC};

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
    fn test_default_io_type_reads_and_writes_are_accounted_and_exported() {
        let _guard = TEST_LOCK.lock().unwrap();
        let (_tmp, file_path) = prepare_direct_read_file();
        init().unwrap();
        let read_before = global_read_bytes(IoType::Other);

        let mut metrics = MetricsManager::new(BytesFetcher::FromIoStatsCollector());
        let counter = IO_BYTES_VEC.with_label_values(&["other", "write"]);
        metrics.flush(tikv_util::time::Instant::now());
        let before = counter.get();
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(0);
        let (finish_tx, finish_rx) = std::sync::mpsc::sync_channel(0);

        // Match the untagged raft-io worker's thread-start path and perform a
        // physical write without changing the default I/O classification.
        let handle = std::thread::Builder::new()
            .spawn_wrapper(move || {
                assert_eq!(get_io_type(), IoType::Other);
                read_direct(&file_path, 10);
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .custom_flags(O_DIRECT)
                    .open(file_path)
                    .unwrap();
                file.write_all(vec![A512::default(); 8].as_bytes()).unwrap();
                file.sync_all().unwrap();
                ready_tx.send(()).unwrap();
                finish_rx.recv().unwrap();
            })
            .unwrap();

        // Collection while the worker is alive must export its write bytes.
        ready_rx.recv().unwrap();
        metrics.flush(tikv_util::time::Instant::now());
        assert_eq!(counter.get() - before, 4096);
        assert_eq!(global_read_bytes(IoType::Other) - read_before, 5120);

        // Thread-exit accounting and repeated collection must not count them
        // again.
        finish_tx.send(()).unwrap();
        handle.join().unwrap();
        metrics.flush(tikv_util::time::Instant::now());
        assert_eq!(counter.get() - before, 4096);
        assert_eq!(global_read_bytes(IoType::Other) - read_before, 5120);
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
    fn test_get_io_type_does_not_register_thread() {
        let _guard = TEST_LOCK.lock().unwrap();
        std::thread::spawn(|| {
            let before = LOCAL_IO_STATS.lock().len();
            assert_eq!(get_io_type(), IoType::Other);
            assert_eq!(LOCAL_IO_STATS.lock().len(), before);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn test_thread_exit_flushes_and_unregisters_with_concurrent_fetch() {
        let _guard = TEST_LOCK.lock().unwrap();
        let (_tmp, file_path) = prepare_direct_read_file();
        let before = global_read_bytes(IoType::Gc);
        let registered_before = LOCAL_IO_STATS.lock().len();

        for i in 0..32 {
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
            if i % 2 == 0 {
                fetch_io_bytes();
            }
            handle.join().unwrap();
            // Check before another fetch: exit must flush and unregister by itself.
            assert_eq!(accumulated_read_bytes(IoType::Gc) - before, (i + 1) * 512);
            assert_eq!(LOCAL_IO_STATS.lock().len(), registered_before);
        }
    }

    #[test]
    fn test_nested_and_repeated_io_type_transitions() {
        let _guard = TEST_LOCK.lock().unwrap();
        let (_tmp, file_path) = prepare_direct_read_file();
        let replication_before = global_read_bytes(IoType::Replication);
        let load_balance_before = global_read_bytes(IoType::LoadBalance);
        let other_before = global_read_bytes(IoType::Other);

        std::thread::spawn(move || {
            // I/O before the first type transition must remain in Other.
            read_direct(&file_path, 1);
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
        assert_eq!(global_read_bytes(IoType::Other) - other_before, 2 * 512);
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
