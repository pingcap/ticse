// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt,
    io::{self, Write},
    time::{Duration, Instant},
};

use native_br::packed_reader::PackedScanStats;

pub(super) const CSE_PACKED_PERF_PREFIX: &str = "CSE packed perf";

#[derive(Clone, Copy)]
pub(super) enum DumperPerfStep {
    Manifest,
    LegacyKey,
    Reader,
    Scan,
}

pub(super) struct DumperPerfContext {
    started: Instant,
    manifest_duration: Duration,
    legacy_key_duration: Duration,
    reader_duration: Duration,
    scan_duration: Duration,
    manifest_bytes: usize,
    scan: PackedScanStats,
    output: DumperOutputStats,
}

impl DumperPerfContext {
    pub(super) fn new() -> Self {
        Self {
            started: Instant::now(),
            manifest_duration: Duration::ZERO,
            legacy_key_duration: Duration::ZERO,
            reader_duration: Duration::ZERO,
            scan_duration: Duration::ZERO,
            manifest_bytes: 0,
            scan: PackedScanStats::default(),
            output: DumperOutputStats::default(),
        }
    }

    pub(super) fn measure<T>(&mut self, step: DumperPerfStep, run: impl FnOnce() -> T) -> T {
        let started = Instant::now();
        let result = run();
        let duration = started.elapsed();
        match step {
            DumperPerfStep::Manifest => self.manifest_duration = duration,
            DumperPerfStep::LegacyKey => self.legacy_key_duration = duration,
            DumperPerfStep::Reader => self.reader_duration = duration,
            DumperPerfStep::Scan => self.scan_duration = duration,
        }
        result
    }

    pub(super) fn started(&self) -> Instant {
        self.started
    }

    pub(super) fn record_manifest(&mut self, bytes: usize) {
        self.manifest_bytes = bytes;
    }

    pub(super) fn record_scan(&mut self, stats: PackedScanStats) {
        self.scan = stats;
    }

    pub(super) fn record_output<W>(&mut self, writer: &DumperObservedWriter<W>) {
        self.output = writer.stats();
    }

    pub(super) fn emit(&self, success: bool) {
        eprintln!(
            "{CSE_PACKED_PERF_PREFIX} part=setup manifest={:?} manifest_bytes={} key={:?} reader={:?} filter={:?} sst={}/{} sst_bytes={}/{} missing={}",
            self.manifest_duration,
            self.manifest_bytes,
            self.legacy_key_duration,
            self.reader_duration,
            self.scan.filter_duration,
            self.scan.sst_retained,
            self.scan.sst_candidates,
            self.scan.sst_retained_bytes,
            self.scan.sst_candidate_bytes,
            self.scan.missing_sst_bounds,
        );
        eprintln!(
            "{CSE_PACKED_PERF_PREFIX} part=scan total={:?} snapshot={:?} iter_init={:?} read_sum={:?} objects={} read_bytes={} iterate={:?} shards={} kv={} kv_bytes={}",
            self.scan_duration,
            self.scan.snapshot_duration,
            self.scan.iterator_init_duration,
            self.scan.object_read_duration,
            self.scan.object_reads,
            self.scan.object_bytes,
            self.scan.iterate_duration,
            self.scan.shards,
            self.scan.kv,
            self.scan.kv_bytes(),
        );
        eprintln!(
            "{CSE_PACKED_PERF_PREFIX} part=output stdout={:?} flush={:?} first={} out_bytes={} total={:?} ok={}",
            self.output.write_duration,
            self.output.flush_duration,
            OptionalDuration(self.output.first_write),
            self.output.bytes,
            self.started.elapsed(),
            u8::from(success),
        );
    }
}

#[derive(Clone, Copy, Default)]
struct DumperOutputStats {
    bytes: u64,
    write_duration: Duration,
    flush_duration: Duration,
    first_write: Option<Duration>,
}

pub(super) struct DumperObservedWriter<W> {
    inner: W,
    started: Instant,
    stats: DumperOutputStats,
}

impl<W> DumperObservedWriter<W> {
    pub(super) fn new(inner: W, started: Instant) -> Self {
        Self {
            inner,
            started,
            stats: DumperOutputStats::default(),
        }
    }

    fn stats(&self) -> DumperOutputStats {
        self.stats
    }
}

impl<W: Write> Write for DumperObservedWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let started = Instant::now();
        let result = self.inner.write(data);
        self.stats.write_duration += started.elapsed();
        if let Ok(bytes) = result {
            self.stats.bytes += bytes as u64;
            self.stats.first_write.get_or_insert(self.started.elapsed());
        }
        result
    }

    fn flush(&mut self) -> io::Result<()> {
        let started = Instant::now();
        let result = self.inner.flush();
        self.stats.flush_duration += started.elapsed();
        result
    }
}

struct OptionalDuration(Option<Duration>);

impl fmt::Display for OptionalDuration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(duration) => write!(formatter, "{duration:?}"),
            None => formatter.write_str("none"),
        }
    }
}
