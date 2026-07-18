// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    env,
    error::Error,
    io::{self, BufWriter, Write},
    time::{Duration, Instant},
};

use clap::Args;
use cloud_encryption::{MasterKey, MasterKeyConfig};
use engine_traits::GetObjectOptions;
use kvengine::{
    ENCRYPTION_KEY, ENCRYPTION_META_KEY,
    dfs::{DFSConfig, Dfs, new_dfs_from_config},
};
use kvenginepb::PackedBackup;
use native_br::packed_reader::{PackedBackupReader, PackedScanStage, PackedScanStats};
use protobuf::Message;
use tikv_util::{info, warn};
use url::Url;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

const DUMPER_OBSERVABILITY_ENV: &str = "CSE_DUMPER_OBSERVABILITY_V1";
const DUMPER_STAGE_PREFIX: &str = "CSE_DUMPER_STAGE_V1 ";
const DUMPER_STATS_PREFIX: &str = "CSE_DUMPER_STATS_V1 ";
const DUMPER_STATS_VERSION: u8 = 1;

#[derive(Args)]
/// Stream one raw KV range from a packed backup, then exit.
pub struct DumperArgs {
    /// Exact packed backup metadata URL. S3 URLs accept endpoint, access-key,
    /// secret-access-key, and region query parameters.
    #[clap(long)]
    pub metadata_url: String,

    /// Inclusive TiDB inner key, encoded as hexadecimal without an API V2
    /// keyspace prefix.
    #[clap(long)]
    pub start_key_hex: String,

    /// Exclusive TiDB inner key, encoded as hexadecimal without an API V2
    /// keyspace prefix.
    #[clap(long)]
    pub end_key_hex: String,

    /// Decrypt legacy-encrypted content using the CSE_MASTER_KEY_* environment
    /// configuration.
    #[clap(long)]
    pub legacy_encryption: bool,
}

struct PackedSource {
    config: DFSConfig,
    metadata_key: String,
}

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

struct DumperRunObservation {
    stage: &'static str,
    scan_stage: &'static str,
    scan_shard_id: u64,
    scan_shard_ver: u64,
    metadata_key: String,
    range_start: String,
    range_end: String,
    manifest: PackedManifestStats,
    scan: PackedScanStats,
    scan_completed: bool,
    stdout_bytes: u64,
    stdout_write_calls: u64,
    stdout_write_failures: u64,
    first_row_produced_latency: Option<Duration>,
    first_stdout_write_latency: Option<Duration>,
    manifest_load_duration: Duration,
    legacy_key_load_duration: Duration,
    reader_init_duration: Duration,
    scan_duration: Duration,
    stdout_write_duration: Duration,
    max_stdout_write_duration: Duration,
    flush_duration: Duration,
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

impl Default for DumperRunObservation {
    fn default() -> Self {
        Self {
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
        }
    }
}

struct ObservedWriter<W> {
    inner: W,
    run_started: Instant,
    bytes_written: u64,
    write_calls: u64,
    write_failures: u64,
    write_duration: Duration,
    max_write_duration: Duration,
    first_write_latency: Option<Duration>,
}

impl<W> ObservedWriter<W> {
    fn new(inner: W, run_started: Instant) -> Self {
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

impl<W: Write> Write for ObservedWriter<W> {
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

/// Stream one packed-backup range as repeated
/// `(u32_le key_len, u32_le value_len, key, value)` frames. Clean process EOF
/// terminates the stream.
pub fn execute_dumper(args: DumperArgs) -> Result<()> {
    let total_started = Instant::now();
    let mut observation = DumperRunObservation::default();
    emit_dumper_stage(observation.stage);
    let result = execute_dumper_inner(&args, total_started, &mut observation);
    observation.peak_rss_bytes = peak_rss_bytes();

    if let Err(err) = &result {
        warn!(
            "packed dumper scan failed";
            "stage" => observation.stage,
            "scan_stage" => observation.scan_stage,
            "scan_shard_id" => observation.scan_shard_id,
            "scan_shard_ver" => observation.scan_shard_ver,
            "metadata_key" => observation.metadata_key.clone(),
            "range_start" => observation.range_start.clone(),
            "range_end" => observation.range_end.clone(),
            "manifest_loaded" => observation.manifest.loaded,
            "keyspace_id" => observation.manifest.keyspace_id,
            "backup_ts" => observation.manifest.backup_ts,
            "manifest_bytes" => observation.manifest.bytes,
            "manifest_shards" => observation.manifest.shards,
            "content_files" => observation.manifest.content_files,
            "plaintext_shards" => observation.manifest.plaintext_shards,
            "legacy_shards" => observation.manifest.legacy_shards,
            "cmek_shards" => observation.manifest.cmek_shards,
            "mixed_encryption_shards" => observation.manifest.mixed_encryption_shards,
            "scan_completed" => observation.scan_completed,
            "shards_scanned" => observation.scan.shards_scanned,
            "slow_shards" => observation.scan.slow_shards,
            "rows" => observation.scan.rows,
            "raw_kv_bytes" => observation.scan.raw_kv_bytes(),
            "stdout_bytes" => observation.stdout_bytes,
            "stdout_write_calls" => observation.stdout_write_calls,
            "stdout_write_failures" => observation.stdout_write_failures,
            "content_read_attempts" => observation.scan.content_read_attempts,
            "content_reads" => observation.scan.content_reads,
            "content_read_failures" => observation.scan.content_read_failures,
            "content_bytes" => observation.scan.content_bytes,
            "scanned_plaintext_shards" => observation.scan.plaintext_shards,
            "scanned_legacy_shards" => observation.scan.legacy_shards,
            "scanned_cmek_shards" => observation.scan.cmek_shards,
            "scanned_mixed_encryption_shards" => observation.scan.mixed_encryption_shards,
            "manifest_load_duration" => ?observation.manifest_load_duration,
            "legacy_key_load_duration" => ?observation.legacy_key_load_duration,
            "reader_init_duration" => ?observation.reader_init_duration,
            "range_filter_duration" => ?observation.scan.range_filter_duration,
            "snapshot_load_duration" => ?observation.scan.snapshot_load_duration,
            "iterator_init_duration" => ?observation.scan.iterator_init_duration,
            "plaintext_snapshot_load_duration" => ?observation.scan.plaintext_snapshot_load_duration,
            "legacy_snapshot_load_duration" => ?observation.scan.legacy_snapshot_load_duration,
            "cmek_snapshot_load_duration" => ?observation.scan.cmek_snapshot_load_duration,
            "mixed_encryption_snapshot_load_duration" => ?observation.scan.mixed_encryption_snapshot_load_duration,
            "cumulative_content_read_duration" => ?observation.scan.content_read_duration,
            "max_content_read_duration" => ?observation.scan.max_content_read_duration,
            "iterate_emit_duration" => ?observation.scan.iterate_emit_duration,
            "max_range_filter_duration" => ?observation.scan.max_range_filter_duration,
            "max_snapshot_load_duration" => ?observation.scan.max_snapshot_load_duration,
            "max_iterator_init_duration" => ?observation.scan.max_iterator_init_duration,
            "max_iterate_emit_duration" => ?observation.scan.max_iterate_emit_duration,
            "stdout_write_duration" => ?observation.stdout_write_duration,
            "max_stdout_write_duration" => ?observation.max_stdout_write_duration,
            "scan_duration" => ?observation.scan_duration,
            "flush_duration" => ?observation.flush_duration,
            "total_duration" => ?total_started.elapsed(),
            "peak_rss_bytes" => observation.peak_rss_bytes.unwrap_or_default(),
            "error" => ?err,
        );
    } else {
        if observation.scan.missing_sst_bounds > 0 {
            warn!(
                "packed dumper retained SSTs without complete bounds";
                "missing_sst_bounds" => observation.scan.missing_sst_bounds,
                "sst_candidates" => observation.scan.sst_candidates(),
                "sst_retained" => observation.scan.sst_retained(),
            );
        }
        info!(
            "packed dumper scan finished";
            "metadata_key" => observation.metadata_key.clone(),
            "range_start" => observation.range_start.clone(),
            "range_end" => observation.range_end.clone(),
            "last_scan_stage" => observation.scan_stage,
            "last_scan_shard_id" => observation.scan_shard_id,
            "last_scan_shard_ver" => observation.scan_shard_ver,
            "keyspace_id" => observation.manifest.keyspace_id,
            "backup_ts" => observation.manifest.backup_ts,
            "manifest_bytes" => observation.manifest.bytes,
            "manifest_shards" => observation.manifest.shards,
            "content_files" => observation.manifest.content_files,
            "plaintext_shards" => observation.manifest.plaintext_shards,
            "legacy_shards" => observation.manifest.legacy_shards,
            "cmek_shards" => observation.manifest.cmek_shards,
            "mixed_encryption_shards" => observation.manifest.mixed_encryption_shards,
            "shards_scanned" => observation.scan.shards_scanned,
            "slow_shards" => observation.scan.slow_shards,
            "l0_candidates" => observation.scan.l0_candidates,
            "l0_retained" => observation.scan.l0_retained,
            "ln_candidates" => observation.scan.ln_candidates,
            "ln_retained" => observation.scan.ln_retained,
            "sst_pruned" => observation.scan.sst_pruned(),
            "sst_candidate_bytes_hint" => observation.scan.sst_candidate_bytes_hint,
            "sst_retained_bytes_hint" => observation.scan.sst_retained_bytes_hint,
            "missing_sst_bounds" => observation.scan.missing_sst_bounds,
            "content_read_attempts" => observation.scan.content_read_attempts,
            "content_reads" => observation.scan.content_reads,
            "content_read_failures" => observation.scan.content_read_failures,
            "slow_content_reads" => observation.scan.slow_content_reads,
            "content_bytes" => observation.scan.content_bytes,
            "scanned_plaintext_shards" => observation.scan.plaintext_shards,
            "scanned_legacy_shards" => observation.scan.legacy_shards,
            "scanned_cmek_shards" => observation.scan.cmek_shards,
            "scanned_mixed_encryption_shards" => observation.scan.mixed_encryption_shards,
            "rows" => observation.scan.rows,
            "raw_kv_bytes" => observation.scan.raw_kv_bytes(),
            "stdout_bytes" => observation.stdout_bytes,
            "stdout_write_calls" => observation.stdout_write_calls,
            "stdout_write_failures" => observation.stdout_write_failures,
            "legacy_encryption" => args.legacy_encryption,
            "first_row_produced_latency" => ?observation.first_row_produced_latency,
            "first_stdout_write_latency" => ?observation.first_stdout_write_latency,
            "scan_first_row_latency" => ?observation.scan.first_row_latency,
            "manifest_load_duration" => ?observation.manifest_load_duration,
            "legacy_key_load_duration" => ?observation.legacy_key_load_duration,
            "reader_init_duration" => ?observation.reader_init_duration,
            "range_filter_duration" => ?observation.scan.range_filter_duration,
            "snapshot_load_duration" => ?observation.scan.snapshot_load_duration,
            "iterator_init_duration" => ?observation.scan.iterator_init_duration,
            "plaintext_snapshot_load_duration" => ?observation.scan.plaintext_snapshot_load_duration,
            "legacy_snapshot_load_duration" => ?observation.scan.legacy_snapshot_load_duration,
            "cmek_snapshot_load_duration" => ?observation.scan.cmek_snapshot_load_duration,
            "mixed_encryption_snapshot_load_duration" => ?observation.scan.mixed_encryption_snapshot_load_duration,
            "cumulative_content_read_duration" => ?observation.scan.content_read_duration,
            "max_content_read_duration" => ?observation.scan.max_content_read_duration,
            "iterate_emit_duration" => ?observation.scan.iterate_emit_duration,
            "max_range_filter_duration" => ?observation.scan.max_range_filter_duration,
            "max_snapshot_load_duration" => ?observation.scan.max_snapshot_load_duration,
            "max_iterator_init_duration" => ?observation.scan.max_iterator_init_duration,
            "max_iterate_emit_duration" => ?observation.scan.max_iterate_emit_duration,
            "stdout_write_duration" => ?observation.stdout_write_duration,
            "max_stdout_write_duration" => ?observation.max_stdout_write_duration,
            "scan_duration" => ?observation.scan_duration,
            "flush_duration" => ?observation.flush_duration,
            "total_duration" => ?total_started.elapsed(),
            "peak_rss_bytes" => observation.peak_rss_bytes.unwrap_or_default(),
        );
    }
    emit_dumper_stats(&args, total_started, &observation, result.is_ok());
    result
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

fn emit_dumper_stage(stage: &'static str) {
    if observability_enabled() {
        eprintln!("{DUMPER_STAGE_PREFIX}{stage}");
    }
}

fn emit_dumper_scan_stage(stage: PackedScanStage, shard_id: u64, shard_ver: u64) {
    if observability_enabled() {
        eprintln!(
            "{DUMPER_STAGE_PREFIX}scan/{} shard_id={shard_id} shard_ver={shard_ver}",
            stage.as_str()
        );
    }
}

fn emit_dumper_stats(
    args: &DumperArgs,
    total_started: Instant,
    observation: &DumperRunObservation,
    success: bool,
) {
    if !observability_enabled() {
        return;
    }
    let stats = DumperMachineStats {
        version: DUMPER_STATS_VERSION,
        build_version: tikv::tikv_build_version(),
        build_git_hash: build_git_hash(),
        build_profile: build_profile(),
        success,
        stage: observation.stage,
        scan_stage: observation.scan_stage,
        scan_shard_id: observation.scan_shard_id,
        scan_shard_ver: observation.scan_shard_ver,
        scan_completed: observation.scan_completed,
        keyspace_id: observation.manifest.keyspace_id,
        backup_ts: observation.manifest.backup_ts,
        manifest_bytes: observation.manifest.bytes,
        manifest_shards: observation.manifest.shards,
        content_files: observation.manifest.content_files,
        plaintext_shards: observation.manifest.plaintext_shards,
        legacy_shards: observation.manifest.legacy_shards,
        cmek_shards: observation.manifest.cmek_shards,
        mixed_encryption_shards: observation.manifest.mixed_encryption_shards,
        shards_scanned: observation.scan.shards_scanned,
        slow_shards: observation.scan.slow_shards,
        l0_candidates: observation.scan.l0_candidates,
        l0_retained: observation.scan.l0_retained,
        ln_candidates: observation.scan.ln_candidates,
        ln_retained: observation.scan.ln_retained,
        missing_sst_bounds: observation.scan.missing_sst_bounds,
        sst_candidate_bytes_hint: observation.scan.sst_candidate_bytes_hint,
        sst_retained_bytes_hint: observation.scan.sst_retained_bytes_hint,
        content_read_attempts: observation.scan.content_read_attempts,
        content_reads: observation.scan.content_reads,
        content_read_failures: observation.scan.content_read_failures,
        slow_content_reads: observation.scan.slow_content_reads,
        content_bytes: observation.scan.content_bytes,
        scanned_plaintext_shards: observation.scan.plaintext_shards,
        scanned_legacy_shards: observation.scan.legacy_shards,
        scanned_cmek_shards: observation.scan.cmek_shards,
        scanned_mixed_encryption_shards: observation.scan.mixed_encryption_shards,
        rows: observation.scan.rows,
        key_bytes: observation.scan.key_bytes,
        value_bytes: observation.scan.value_bytes,
        stdout_bytes: observation.stdout_bytes,
        stdout_write_calls: observation.stdout_write_calls,
        stdout_write_failures: observation.stdout_write_failures,
        legacy_encryption: args.legacy_encryption,
        first_row_produced_ns: observation.first_row_produced_latency.map(duration_nanos),
        first_stdout_write_ns: observation.first_stdout_write_latency.map(duration_nanos),
        scan_first_row_ns: observation.scan.first_row_latency.map(duration_nanos),
        manifest_load_ns: duration_nanos(observation.manifest_load_duration),
        legacy_key_load_ns: duration_nanos(observation.legacy_key_load_duration),
        reader_init_ns: duration_nanos(observation.reader_init_duration),
        range_filter_ns: duration_nanos(observation.scan.range_filter_duration),
        snapshot_load_ns: duration_nanos(observation.scan.snapshot_load_duration),
        iterator_init_ns: duration_nanos(observation.scan.iterator_init_duration),
        plaintext_snapshot_load_ns: duration_nanos(
            observation.scan.plaintext_snapshot_load_duration,
        ),
        legacy_snapshot_load_ns: duration_nanos(observation.scan.legacy_snapshot_load_duration),
        cmek_snapshot_load_ns: duration_nanos(observation.scan.cmek_snapshot_load_duration),
        mixed_encryption_snapshot_load_ns: duration_nanos(
            observation.scan.mixed_encryption_snapshot_load_duration,
        ),
        content_read_ns: duration_nanos(observation.scan.content_read_duration),
        max_content_read_ns: duration_nanos(observation.scan.max_content_read_duration),
        iterate_emit_ns: duration_nanos(observation.scan.iterate_emit_duration),
        max_iterate_emit_ns: duration_nanos(observation.scan.max_iterate_emit_duration),
        max_range_filter_ns: duration_nanos(observation.scan.max_range_filter_duration),
        max_snapshot_load_ns: duration_nanos(observation.scan.max_snapshot_load_duration),
        max_iterator_init_ns: duration_nanos(observation.scan.max_iterator_init_duration),
        stdout_write_ns: duration_nanos(observation.stdout_write_duration),
        max_stdout_write_ns: duration_nanos(observation.max_stdout_write_duration),
        scan_ns: duration_nanos(observation.scan_duration),
        flush_ns: duration_nanos(observation.flush_duration),
        total_ns: duration_nanos(total_started.elapsed()),
        peak_rss_bytes: observation.peak_rss_bytes,
    };
    let encoded = serde_json::to_string(&stats).expect("serialize packed dumper statistics");
    eprintln!("{DUMPER_STATS_PREFIX}{encoded}");
}

fn execute_dumper_inner(
    args: &DumperArgs,
    total_started: Instant,
    observation: &mut DumperRunObservation,
) -> Result<()> {
    let (start_key, end_key) = decode_range(&args.start_key_hex, &args.end_key_hex)?;
    observation.range_start = format_log_key(&start_key);
    observation.range_end = format_log_key(&end_key);
    observation.stage = "parse_source";
    emit_dumper_stage(observation.stage);
    let source = parse_source(&args.metadata_url)?;
    observation.metadata_key.clone_from(&source.metadata_key);
    info!(
        "starting packed dumper scan";
        "metadata_key" => source.metadata_key.clone(),
        "range_start" => observation.range_start.clone(),
        "range_end" => observation.range_end.clone(),
        "legacy_encryption" => args.legacy_encryption,
    );

    let metadata_dfs = new_dfs_from_config(source.config.clone());
    observation.stage = "load_manifest";
    emit_dumper_stage(observation.stage);
    let manifest_load_started = Instant::now();
    let manifest_result = load_manifest(metadata_dfs.as_ref(), &source.metadata_key);
    observation.manifest_load_duration = manifest_load_started.elapsed();
    let (packed, manifest_bytes) = manifest_result?;
    observation.manifest = packed_manifest_stats(&packed, manifest_bytes);

    observation.stage = "load_legacy_key";
    emit_dumper_stage(observation.stage);
    let legacy_key_load_started = Instant::now();
    let legacy_key_result = load_legacy_master_key(metadata_dfs.as_ref(), args.legacy_encryption);
    observation.legacy_key_load_duration = legacy_key_load_started.elapsed();
    let legacy_master_key = legacy_key_result?;

    let mut content_config = source.config;
    if !packed.content_bucket.is_empty() {
        content_config.s3_bucket.clone_from(&packed.content_bucket);
    }
    let content_dfs = new_dfs_from_config(content_config);
    observation.stage = "init_reader";
    emit_dumper_stage(observation.stage);
    let reader_init_started = Instant::now();
    let reader_result = PackedBackupReader::new(&packed, content_dfs, legacy_master_key);
    observation.reader_init_duration = reader_init_started.elapsed();
    let reader = reader_result?;

    let stdout = io::stdout();
    let mut output = BufWriter::with_capacity(
        256 * 1024,
        ObservedWriter::new(stdout.lock(), total_started),
    );
    observation.stage = "scan";
    emit_dumper_stage(observation.stage);
    let scan_started = Instant::now();
    let mut first_row_produced_latency = None;
    let mut scan_first_row_latency = None;
    let mut emitted_rows = 0u64;
    let mut emitted_key_bytes = 0u64;
    let mut emitted_value_bytes = 0u64;
    let mut scan_stage = "";
    let mut scan_shard_id = 0u64;
    let mut scan_shard_ver = 0u64;
    let mut scan_stats = PackedScanStats::default();
    let scan_result = metadata_dfs
        .get_runtime()
        .block_on(reader.scan_range_observed(
            &start_key,
            &end_key,
            &mut scan_stats,
            |key, value| {
                write_row(&mut output, key, value)?;
                if first_row_produced_latency.is_none() {
                    first_row_produced_latency = Some(total_started.elapsed());
                    scan_first_row_latency = Some(scan_started.elapsed());
                }
                emitted_rows += 1;
                emitted_key_bytes += key.len() as u64;
                emitted_value_bytes += value.len() as u64;
                Ok(())
            },
            |stage, shard_id, shard_ver| {
                scan_stage = stage.as_str();
                scan_shard_id = shard_id;
                scan_shard_ver = shard_ver;
                emit_dumper_scan_stage(stage, shard_id, shard_ver);
            },
        ));
    observation.scan_duration = scan_started.elapsed();
    observation.first_row_produced_latency = first_row_produced_latency;
    observation.scan_stage = scan_stage;
    observation.scan_shard_id = scan_shard_id;
    observation.scan_shard_ver = scan_shard_ver;
    observation.stdout_bytes = output.get_ref().bytes_written;
    observation.stdout_write_calls = output.get_ref().write_calls;
    observation.stdout_write_failures = output.get_ref().write_failures;
    observation.stdout_write_duration = output.get_ref().write_duration;
    observation.first_stdout_write_latency = output.get_ref().first_write_latency;
    observation.max_stdout_write_duration = output.get_ref().max_write_duration;
    observation.scan = scan_stats;
    if let Err(err) = scan_result {
        observation.scan.rows = observation.scan.rows.max(emitted_rows);
        observation.scan.key_bytes = observation.scan.key_bytes.max(emitted_key_bytes);
        observation.scan.value_bytes = observation.scan.value_bytes.max(emitted_value_bytes);
        observation.scan.first_row_latency = observation
            .scan
            .first_row_latency
            .or(scan_first_row_latency);
        return Err(err.into());
    }
    observation.scan_completed = true;
    observation.stage = "flush_stdout";
    emit_dumper_stage(observation.stage);
    let flush_started = Instant::now();
    let flush_result = output.flush();
    observation.flush_duration = flush_started.elapsed();
    observation.stdout_bytes = output.get_ref().bytes_written;
    observation.stdout_write_calls = output.get_ref().write_calls;
    observation.stdout_write_failures = output.get_ref().write_failures;
    observation.stdout_write_duration = output.get_ref().write_duration;
    observation.first_stdout_write_latency = output.get_ref().first_write_latency;
    observation.max_stdout_write_duration = output.get_ref().max_write_duration;
    flush_result?;
    observation.stage = "complete";
    emit_dumper_stage(observation.stage);
    Ok(())
}

fn packed_manifest_stats(packed: &PackedBackup, bytes: usize) -> PackedManifestStats {
    let mut stats = PackedManifestStats {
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

fn format_log_key(key: &[u8]) -> String {
    const MAX_LOG_KEY_BYTES: usize = 32;
    let prefix_len = key.len().min(MAX_LOG_KEY_BYTES);
    let prefix = hex::encode(&key[..prefix_len]);
    if key.len() > MAX_LOG_KEY_BYTES {
        format!("{prefix}...({} bytes)", key.len())
    } else {
        prefix
    }
}

fn load_legacy_master_key(dfs: &dyn Dfs, enabled: bool) -> Result<MasterKey> {
    if !enabled {
        return Ok(MasterKey::new(&[]));
    }
    let mut config = MasterKeyConfig::default();
    config.override_from_env();
    let master_key = dfs
        .get_runtime()
        .block_on(config.decrypt())
        .map_err(|err| io::Error::other(format!("decrypt legacy master key: {err}")))?;
    if !master_key.is_valid() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--legacy-encryption requires CSE_MASTER_KEY_* environment configuration",
        )
        .into());
    }
    Ok(master_key)
}

fn load_manifest(dfs: &dyn Dfs, metadata_key: &str) -> Result<(PackedBackup, usize)> {
    let data = dfs.get_runtime().block_on(dfs.get_object(
        metadata_key.to_owned(),
        metadata_key.to_owned(),
        GetObjectOptions::default(),
    ))?;
    let mut packed = PackedBackup::default();
    packed.merge_from_bytes(&data).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("decode packed backup metadata {metadata_key}: {err}"),
        )
    })?;
    Ok((packed, data.len()))
}

fn decode_range(start_key_hex: &str, end_key_hex: &str) -> Result<(Vec<u8>, Vec<u8>)> {
    let start_key = hex::decode(start_key_hex).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid --start-key-hex: {err}"),
        )
    })?;
    let end_key = hex::decode(end_key_hex).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid --end-key-hex: {err}"),
        )
    })?;
    if start_key.is_empty() || end_key.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CSE dumper range keys must not be empty",
        )
        .into());
    }
    if start_key >= end_key {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "CSE dumper start key must be less than end key",
        )
        .into());
    }
    Ok((start_key, end_key))
}

fn write_row(output: &mut impl Write, key: &[u8], value: &[u8]) -> io::Result<()> {
    let key_len = u32::try_from(key.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "packed row key exceeds 4 GiB"))?;
    let value_len = u32::try_from(value.len()).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidData, "packed row value exceeds 4 GiB")
    })?;
    write_u32(output, key_len)?;
    write_u32(output, value_len)?;
    output.write_all(key)?;
    output.write_all(value)
}

fn write_u32(output: &mut impl Write, value: u32) -> io::Result<()> {
    output.write_all(&value.to_le_bytes())
}

fn parse_source(raw: &str) -> Result<PackedSource> {
    let url = Url::parse(raw).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid packed backup metadata URL: {err}"),
        )
    })?;
    let mut config = DFSConfig::default();
    config.override_from_env();
    config.read_only = true;

    let metadata_key = match url.scheme() {
        "s3" => {
            config.s3_bucket = required_host(&url, "S3 bucket")?.to_owned();
            trimmed_path(&url)?
        }
        "http" | "https" => {
            config.s3_endpoint = format!(
                "{}://{}",
                url.scheme(),
                required_host_with_port(&url, "object-store endpoint")?
            );
            let path = trimmed_path(&url)?;
            let (bucket, key) = path.split_once('/').ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "HTTP packed backup URL must include /<bucket>/<metadata-key>",
                )
            })?;
            config.s3_bucket = bucket.to_owned();
            key.to_owned()
        }
        scheme => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unsupported packed backup URL scheme {scheme:?}"),
            )
            .into());
        }
    };

    if !url.username().is_empty() {
        config.s3_key_id = url.username().to_owned();
    }
    if let Some(password) = url.password() {
        config.s3_secret_key = password.to_owned();
    }
    for (name, value) in url.query_pairs() {
        match name.as_ref() {
            "endpoint" => config.s3_endpoint = value.into_owned(),
            "access-key" => config.s3_key_id = value.into_owned(),
            "secret-access-key" => config.s3_secret_key = value.into_owned(),
            "region" => config.s3_region = value.into_owned(),
            // Accepted for compatibility with TiDB object-store URLs. CSE
            // infers path style from endpoints with an explicit port.
            "force-path-style" => {}
            _ => {}
        }
    }
    if config.s3_region.is_empty() {
        config.s3_region = "us-east-1".to_owned();
    }
    Ok(PackedSource {
        config,
        metadata_key,
    })
}

fn required_host<'a>(url: &'a Url, description: &str) -> Result<&'a str> {
    url.host_str().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("packed backup URL has no {description}"),
        )
        .into()
    })
}

fn required_host_with_port(url: &Url, description: &str) -> Result<String> {
    let host = required_host(url, description)?;
    Ok(match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    })
}

fn trimmed_path(url: &Url) -> Result<String> {
    let path = url.path().trim_matches('/');
    if path.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "packed backup URL does not name a metadata object",
        )
        .into());
    }
    Ok(path.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_urls_map_to_read_only_dfs_sources() {
        let cases = [
            (
                "s3://bucket/path/to/meta?endpoint=http%3A%2F%2Flocalhost%3A9000&access-key=user&secret-access-key=pass&region=test",
                "bucket",
                "path/to/meta",
                "http://localhost:9000",
                "user",
                "pass",
            ),
            (
                "http://user:pass@localhost:9000/bucket/path/to/meta",
                "bucket",
                "path/to/meta",
                "http://localhost:9000",
                "user",
                "pass",
            ),
        ];
        for (raw, bucket, key, endpoint, access_key, secret_key) in cases {
            let source = parse_source(raw).unwrap();
            assert!(source.config.read_only);
            assert_eq!(source.config.s3_bucket, bucket);
            assert_eq!(source.metadata_key, key);
            assert_eq!(source.config.s3_endpoint, endpoint);
            assert_eq!(source.config.s3_key_id, access_key);
            assert_eq!(source.config.s3_secret_key, secret_key);
        }
        assert!(parse_source("file:///tmp/packed.meta").is_err());
        assert!(parse_source("http://localhost:9000/bucket").is_err());
    }

    #[test]
    fn dumper_ranges_are_hex_encoded_non_empty_and_ordered() {
        assert_eq!(decode_range("6d", "6e").unwrap(), (vec![b'm'], vec![b'n']));
        for (start, end) in [
            ("", "01"),
            ("01", ""),
            ("zz", "02"),
            ("02", "01"),
            ("01", "01"),
        ] {
            assert!(
                decode_range(start, end).is_err(),
                "accepted [{start},{end})"
            );
        }
    }
}
