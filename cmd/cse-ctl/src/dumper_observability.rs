// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    env,
    io::{self, Write},
    time::{Duration, Instant},
};

use kvengine::{ENCRYPTION_KEY, ENCRYPTION_META_KEY};
use kvenginepb::PackedBackup;
use native_br::packed_reader::{PackedScanStage, PackedScanStats};
use tikv_util::{debug, info, warn};

use super::DumperArgs;

const DUMPER_OBSERVABILITY_ENV: &str = "CSE_DUMPER_OBSERVABILITY_V1";
const DUMPER_STAGE_PREFIX: &str = "CSE_DUMPER_STAGE_V1 ";
const DUMPER_STATS_PREFIX: &str = "CSE_DUMPER_STATS_V1 ";
const DUMPER_STATS_VERSION: u8 = 1;
const MAX_LOG_TEXT_BYTES: usize = 2 << 10;

#[derive(Default)]
struct PackedManifestStats {
    loaded: bool,
    keyspace_id: u32,
    backup_ts: u64,
    bytes: usize,
    shards: usize,
    content_files: usize,
    plaintext_shards: usize,
    legacy_shards: usize,
    cmek_shards: usize,
    mixed_encryption_shards: usize,
}

pub(super) struct DumperRunObservation {
    run_started: Instant,
    pub(super) stage: &'static str,
    pub(super) scan_stage: &'static str,
    pub(super) scan_shard_id: u64,
    pub(super) scan_shard_ver: u64,
    pub(super) metadata_key: String,
    pub(super) range_start: String,
    pub(super) range_end: String,
    manifest: PackedManifestStats,
    pub(super) scan: PackedScanStats,
    pub(super) scan_completed: bool,
    pub(super) stdout_bytes: u64,
    pub(super) stdout_write_calls: u64,
    pub(super) stdout_write_failures: u64,
    pub(super) first_row_produced_latency: Option<Duration>,
    pub(super) first_stdout_write_latency: Option<Duration>,
    pub(super) manifest_load_duration: Duration,
    pub(super) legacy_key_load_duration: Duration,
    pub(super) reader_init_duration: Duration,
    pub(super) scan_duration: Duration,
    pub(super) stdout_write_duration: Duration,
    pub(super) max_stdout_write_duration: Duration,
    pub(super) flush_duration: Duration,
    peak_rss_bytes: Option<u64>,
}

#[derive(serde::Serialize)]
struct DumperMachineStats<'a> {
    version: u8,
    build_version: &'a str,
    build_git_hash: &'a str,
    build_profile: &'a str,
    success: bool,
    stage: &'a str,
    scan_stage: &'a str,
    scan_shard_id: u64,
    scan_shard_ver: u64,
    scan_completed: bool,
    keyspace_id: u32,
    backup_ts: u64,
    manifest_bytes: usize,
    manifest_shards: usize,
    content_files: usize,
    plaintext_shards: usize,
    legacy_shards: usize,
    cmek_shards: usize,
    mixed_encryption_shards: usize,
    shards_scanned: usize,
    slow_shards: usize,
    l0_candidates: usize,
    l0_retained: usize,
    ln_candidates: usize,
    ln_retained: usize,
    missing_sst_bounds: usize,
    sst_candidate_bytes_hint: u64,
    sst_retained_bytes_hint: u64,
    content_read_attempts: u64,
    content_reads: u64,
    content_read_failures: u64,
    slow_content_reads: u64,
    content_bytes: u64,
    scanned_plaintext_shards: usize,
    scanned_legacy_shards: usize,
    scanned_cmek_shards: usize,
    scanned_mixed_encryption_shards: usize,
    rows: u64,
    key_bytes: u64,
    value_bytes: u64,
    stdout_bytes: u64,
    stdout_write_calls: u64,
    stdout_write_failures: u64,
    legacy_encryption: bool,
    first_row_produced_ns: Option<u64>,
    first_stdout_write_ns: Option<u64>,
    scan_first_row_ns: Option<u64>,
    manifest_load_ns: u64,
    legacy_key_load_ns: u64,
    reader_init_ns: u64,
    range_filter_ns: u64,
    snapshot_load_ns: u64,
    iterator_init_ns: u64,
    plaintext_snapshot_load_ns: u64,
    legacy_snapshot_load_ns: u64,
    cmek_snapshot_load_ns: u64,
    mixed_encryption_snapshot_load_ns: u64,
    content_read_ns: u64,
    max_content_read_ns: u64,
    iterate_emit_ns: u64,
    max_iterate_emit_ns: u64,
    max_range_filter_ns: u64,
    max_snapshot_load_ns: u64,
    max_iterator_init_ns: u64,
    stdout_write_ns: u64,
    max_stdout_write_ns: u64,
    scan_ns: u64,
    flush_ns: u64,
    total_ns: u64,
    peak_rss_bytes: Option<u64>,
}

impl DumperRunObservation {
    pub(super) fn new(run_started: Instant) -> Self {
        let observation = Self {
            run_started,
            stage: "decode_range",
            scan_stage: "",
            scan_shard_id: 0,
            scan_shard_ver: 0,
            metadata_key: String::new(),
            range_start: String::new(),
            range_end: String::new(),
            manifest: PackedManifestStats::default(),
            scan: PackedScanStats::default(),
            scan_completed: false,
            stdout_bytes: 0,
            stdout_write_calls: 0,
            stdout_write_failures: 0,
            first_row_produced_latency: None,
            first_stdout_write_latency: None,
            manifest_load_duration: Duration::ZERO,
            legacy_key_load_duration: Duration::ZERO,
            reader_init_duration: Duration::ZERO,
            scan_duration: Duration::ZERO,
            stdout_write_duration: Duration::ZERO,
            max_stdout_write_duration: Duration::ZERO,
            flush_duration: Duration::ZERO,
            peak_rss_bytes: None,
        };
        emit_dumper_stage(observation.stage);
        observation
    }

    pub(super) fn set_stage(&mut self, stage: &'static str) {
        self.stage = stage;
        emit_dumper_stage(stage);
    }

    pub(super) fn record_manifest(&mut self, packed: &PackedBackup, bytes: usize) {
        self.manifest = PackedManifestStats::from_manifest(packed, bytes);
    }

    pub(super) fn record_writer<W>(&mut self, writer: &DumperObservedWriter<W>) {
        self.stdout_bytes = writer.bytes_written;
        self.stdout_write_calls = writer.write_calls;
        self.stdout_write_failures = writer.write_failures;
        self.stdout_write_duration = writer.write_duration;
        self.first_stdout_write_latency = writer.first_write_latency;
        self.max_stdout_write_duration = writer.max_write_duration;
    }

    pub(super) fn finish(&mut self, args: &DumperArgs, error: Option<String>) {
        self.peak_rss_bytes = peak_rss_bytes();
        if let Some(error) = error.as_deref() {
            warn!(
                "packed dumper scan failed";
                "stage" => self.stage,
                "scan_stage" => self.scan_stage,
                "scan_shard_id" => self.scan_shard_id,
                "scan_shard_ver" => self.scan_shard_ver,
                "metadata_key" => bounded_log_text(&self.metadata_key),
                "range_start" => self.range_start.clone(),
                "range_end" => self.range_end.clone(),
                "manifest_loaded" => self.manifest.loaded,
                "scan_completed" => self.scan_completed,
                "rows" => self.scan.rows,
                "raw_kv_bytes" => self.scan.raw_kv_bytes(),
                "total_duration" => ?self.run_started.elapsed(),
                "error" => bounded_log_text(error),
            );
        } else {
            if self.scan.missing_sst_bounds > 0 {
                warn!(
                    "packed dumper retained SSTs without complete bounds";
                    "missing_sst_bounds" => self.scan.missing_sst_bounds,
                    "sst_candidates" => self.scan.sst_candidates(),
                    "sst_retained" => self.scan.sst_retained(),
                );
            }
            info!(
                "packed dumper scan finished";
                "metadata_key" => bounded_log_text(&self.metadata_key),
                "range_start" => self.range_start.clone(),
                "range_end" => self.range_end.clone(),
                "keyspace_id" => self.manifest.keyspace_id,
                "backup_ts" => self.manifest.backup_ts,
                "shards_scanned" => self.scan.shards_scanned,
                "rows" => self.scan.rows,
                "raw_kv_bytes" => self.scan.raw_kv_bytes(),
                "stdout_bytes" => self.stdout_bytes,
                "legacy_encryption" => args.legacy_encryption,
                "total_duration" => ?self.run_started.elapsed(),
            );
        }
        self.log_details();
        self.emit_machine_stats(args, error.is_none());
    }

    fn log_details(&self) {
        debug!(
            "packed dumper manifest and SST selection summary";
            "manifest_bytes" => self.manifest.bytes,
            "manifest_shards" => self.manifest.shards,
            "content_files" => self.manifest.content_files,
            "plaintext_shards" => self.manifest.plaintext_shards,
            "legacy_shards" => self.manifest.legacy_shards,
            "cmek_shards" => self.manifest.cmek_shards,
            "mixed_encryption_shards" => self.manifest.mixed_encryption_shards,
            "l0_candidates" => self.scan.l0_candidates,
            "l0_retained" => self.scan.l0_retained,
            "ln_candidates" => self.scan.ln_candidates,
            "ln_retained" => self.scan.ln_retained,
            "sst_pruned" => self.scan.sst_pruned(),
            "missing_sst_bounds" => self.scan.missing_sst_bounds,
            "sst_candidate_bytes_hint" => self.scan.sst_candidate_bytes_hint,
            "sst_retained_bytes_hint" => self.scan.sst_retained_bytes_hint,
        );
        debug!(
            "packed dumper scan I/O summary";
            "slow_shards" => self.scan.slow_shards,
            "content_read_attempts" => self.scan.content_read_attempts,
            "content_reads" => self.scan.content_reads,
            "content_read_failures" => self.scan.content_read_failures,
            "slow_content_reads" => self.scan.slow_content_reads,
            "content_bytes" => self.scan.content_bytes,
            "scanned_plaintext_shards" => self.scan.plaintext_shards,
            "scanned_legacy_shards" => self.scan.legacy_shards,
            "scanned_cmek_shards" => self.scan.cmek_shards,
            "scanned_mixed_encryption_shards" => self.scan.mixed_encryption_shards,
            "stdout_write_calls" => self.stdout_write_calls,
            "stdout_write_failures" => self.stdout_write_failures,
            "peak_rss_bytes" => self.peak_rss_bytes.unwrap_or_default(),
        );
        debug!(
            "packed dumper setup timing summary";
            "first_row_produced_latency" => ?self.first_row_produced_latency,
            "first_stdout_write_latency" => ?self.first_stdout_write_latency,
            "scan_first_row_latency" => ?self.scan.first_row_latency,
            "manifest_load_duration" => ?self.manifest_load_duration,
            "legacy_key_load_duration" => ?self.legacy_key_load_duration,
            "reader_init_duration" => ?self.reader_init_duration,
            "range_filter_duration" => ?self.scan.range_filter_duration,
            "snapshot_load_duration" => ?self.scan.snapshot_load_duration,
            "iterator_init_duration" => ?self.scan.iterator_init_duration,
            "max_range_filter_duration" => ?self.scan.max_range_filter_duration,
            "max_snapshot_load_duration" => ?self.scan.max_snapshot_load_duration,
            "max_iterator_init_duration" => ?self.scan.max_iterator_init_duration,
        );
        debug!(
            "packed dumper data timing summary";
            "plaintext_snapshot_load_duration" => ?self.scan.plaintext_snapshot_load_duration,
            "legacy_snapshot_load_duration" => ?self.scan.legacy_snapshot_load_duration,
            "cmek_snapshot_load_duration" => ?self.scan.cmek_snapshot_load_duration,
            "mixed_encryption_snapshot_load_duration" => ?self.scan.mixed_encryption_snapshot_load_duration,
            "content_read_duration" => ?self.scan.content_read_duration,
            "max_content_read_duration" => ?self.scan.max_content_read_duration,
            "iterate_emit_duration" => ?self.scan.iterate_emit_duration,
            "max_iterate_emit_duration" => ?self.scan.max_iterate_emit_duration,
            "stdout_write_duration" => ?self.stdout_write_duration,
            "max_stdout_write_duration" => ?self.max_stdout_write_duration,
            "scan_duration" => ?self.scan_duration,
            "flush_duration" => ?self.flush_duration,
        );
    }

    fn emit_machine_stats(&self, args: &DumperArgs, success: bool) {
        if !observability_enabled() {
            return;
        }
        let stats = DumperMachineStats {
            version: DUMPER_STATS_VERSION,
            build_version: tikv::tikv_build_version(),
            build_git_hash: build_git_hash(),
            build_profile: build_profile(),
            success,
            stage: self.stage,
            scan_stage: self.scan_stage,
            scan_shard_id: self.scan_shard_id,
            scan_shard_ver: self.scan_shard_ver,
            scan_completed: self.scan_completed,
            keyspace_id: self.manifest.keyspace_id,
            backup_ts: self.manifest.backup_ts,
            manifest_bytes: self.manifest.bytes,
            manifest_shards: self.manifest.shards,
            content_files: self.manifest.content_files,
            plaintext_shards: self.manifest.plaintext_shards,
            legacy_shards: self.manifest.legacy_shards,
            cmek_shards: self.manifest.cmek_shards,
            mixed_encryption_shards: self.manifest.mixed_encryption_shards,
            shards_scanned: self.scan.shards_scanned,
            slow_shards: self.scan.slow_shards,
            l0_candidates: self.scan.l0_candidates,
            l0_retained: self.scan.l0_retained,
            ln_candidates: self.scan.ln_candidates,
            ln_retained: self.scan.ln_retained,
            missing_sst_bounds: self.scan.missing_sst_bounds,
            sst_candidate_bytes_hint: self.scan.sst_candidate_bytes_hint,
            sst_retained_bytes_hint: self.scan.sst_retained_bytes_hint,
            content_read_attempts: self.scan.content_read_attempts,
            content_reads: self.scan.content_reads,
            content_read_failures: self.scan.content_read_failures,
            slow_content_reads: self.scan.slow_content_reads,
            content_bytes: self.scan.content_bytes,
            scanned_plaintext_shards: self.scan.plaintext_shards,
            scanned_legacy_shards: self.scan.legacy_shards,
            scanned_cmek_shards: self.scan.cmek_shards,
            scanned_mixed_encryption_shards: self.scan.mixed_encryption_shards,
            rows: self.scan.rows,
            key_bytes: self.scan.key_bytes,
            value_bytes: self.scan.value_bytes,
            stdout_bytes: self.stdout_bytes,
            stdout_write_calls: self.stdout_write_calls,
            stdout_write_failures: self.stdout_write_failures,
            legacy_encryption: args.legacy_encryption,
            first_row_produced_ns: self.first_row_produced_latency.map(duration_nanos),
            first_stdout_write_ns: self.first_stdout_write_latency.map(duration_nanos),
            scan_first_row_ns: self.scan.first_row_latency.map(duration_nanos),
            manifest_load_ns: duration_nanos(self.manifest_load_duration),
            legacy_key_load_ns: duration_nanos(self.legacy_key_load_duration),
            reader_init_ns: duration_nanos(self.reader_init_duration),
            range_filter_ns: duration_nanos(self.scan.range_filter_duration),
            snapshot_load_ns: duration_nanos(self.scan.snapshot_load_duration),
            iterator_init_ns: duration_nanos(self.scan.iterator_init_duration),
            plaintext_snapshot_load_ns: duration_nanos(self.scan.plaintext_snapshot_load_duration),
            legacy_snapshot_load_ns: duration_nanos(self.scan.legacy_snapshot_load_duration),
            cmek_snapshot_load_ns: duration_nanos(self.scan.cmek_snapshot_load_duration),
            mixed_encryption_snapshot_load_ns: duration_nanos(
                self.scan.mixed_encryption_snapshot_load_duration,
            ),
            content_read_ns: duration_nanos(self.scan.content_read_duration),
            max_content_read_ns: duration_nanos(self.scan.max_content_read_duration),
            iterate_emit_ns: duration_nanos(self.scan.iterate_emit_duration),
            max_iterate_emit_ns: duration_nanos(self.scan.max_iterate_emit_duration),
            max_range_filter_ns: duration_nanos(self.scan.max_range_filter_duration),
            max_snapshot_load_ns: duration_nanos(self.scan.max_snapshot_load_duration),
            max_iterator_init_ns: duration_nanos(self.scan.max_iterator_init_duration),
            stdout_write_ns: duration_nanos(self.stdout_write_duration),
            max_stdout_write_ns: duration_nanos(self.max_stdout_write_duration),
            scan_ns: duration_nanos(self.scan_duration),
            flush_ns: duration_nanos(self.flush_duration),
            total_ns: duration_nanos(self.run_started.elapsed()),
            peak_rss_bytes: self.peak_rss_bytes,
        };
        let encoded = serde_json::to_string(&stats).expect("serialize packed dumper statistics");
        eprintln!("{DUMPER_STATS_PREFIX}{encoded}");
    }
}

impl PackedManifestStats {
    fn from_manifest(packed: &PackedBackup, bytes: usize) -> Self {
        let mut stats = Self {
            loaded: true,
            keyspace_id: packed.keyspace_id,
            backup_ts: packed.backup_ts,
            bytes,
            shards: packed.shards.len(),
            content_files: packed.content_file_refs.len(),
            ..Default::default()
        };
        for shard in &packed.shards {
            if !shard.has_snapshot() {
                continue;
            }
            let property_keys = shard.get_snapshot().get_properties().get_keys();
            let legacy = property_keys.iter().any(|key| key == ENCRYPTION_KEY);
            let cmek = property_keys.iter().any(|key| key == ENCRYPTION_META_KEY);
            match (legacy, cmek) {
                (false, false) => stats.plaintext_shards += 1,
                (true, false) => stats.legacy_shards += 1,
                (false, true) => stats.cmek_shards += 1,
                (true, true) => stats.mixed_encryption_shards += 1,
            }
        }
        stats
    }
}

pub(super) struct DumperObservedWriter<W> {
    inner: W,
    run_started: Instant,
    bytes_written: u64,
    write_calls: u64,
    write_failures: u64,
    write_duration: Duration,
    max_write_duration: Duration,
    first_write_latency: Option<Duration>,
}

impl<W> DumperObservedWriter<W> {
    pub(super) fn new(inner: W, run_started: Instant) -> Self {
        Self {
            inner,
            run_started,
            bytes_written: 0,
            write_calls: 0,
            write_failures: 0,
            write_duration: Duration::ZERO,
            max_write_duration: Duration::ZERO,
            first_write_latency: None,
        }
    }
}

impl<W: Write> Write for DumperObservedWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let started = Instant::now();
        let result = self.inner.write(data);
        let duration = started.elapsed();
        self.write_duration += duration;
        self.max_write_duration = self.max_write_duration.max(duration);
        match &result {
            Ok(written) => {
                self.bytes_written += *written as u64;
                self.write_calls += 1;
                if self.first_write_latency.is_none() {
                    self.first_write_latency = Some(self.run_started.elapsed());
                }
            }
            Err(_) => self.write_failures += 1,
        }
        result
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

pub(super) fn emit_dumper_scan_stage(stage: PackedScanStage, shard_id: u64, shard_ver: u64) {
    if observability_enabled() {
        eprintln!(
            "{DUMPER_STAGE_PREFIX}scan/{} shard_id={shard_id} shard_ver={shard_ver}",
            stage.as_str()
        );
    }
}

fn emit_dumper_stage(stage: &'static str) {
    if observability_enabled() {
        eprintln!("{DUMPER_STAGE_PREFIX}{stage}");
    }
}

fn observability_enabled() -> bool {
    env::var_os(DUMPER_OBSERVABILITY_ENV).is_some_and(|value| value == "1")
}

fn duration_nanos(duration: Duration) -> u64 {
    duration.as_nanos().min(u64::MAX as u128) as u64
}

fn build_git_hash() -> &'static str {
    option_env!("TIKV_BUILD_GIT_HASH").unwrap_or("unknown")
}

fn build_profile() -> &'static str {
    option_env!("TIKV_PROFILE").unwrap_or("unknown")
}

fn bounded_log_text(text: &str) -> String {
    if text.len() <= MAX_LOG_TEXT_BYTES {
        return text.to_owned();
    }
    let mut end = MAX_LOG_TEXT_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...(truncated)", &text[..end])
}

fn peak_rss_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let kib = status
            .lines()
            .find_map(|line| line.strip_prefix("VmHWM:"))?
            .split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()?;
        kib.checked_mul(1024)
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}
