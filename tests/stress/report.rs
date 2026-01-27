// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Test report generation for stress test.
//!
//! Generates a summary report after stress test completion, including:
//! - Test configuration summary
//! - Region statistics
//! - Disk usage
//! - GC metrics
//! - Log validation results
//! - Performance report

use std::{collections::BTreeMap, ffi::OsStr, fs, path::Path};

use anyhow::{Context, Result};

use crate::{
    config::StressConfig,
    log_validator::{self, LogValidationResult},
};

/// Failpoint hit statistics parsed from logs and reports.
#[derive(Debug, Default)]
pub struct FailpointHitStats {
    /// Total hits from worker.log "failpoint triggered" lines.
    pub log_total: u64,
    /// Per-failpoint hits from worker.log.
    pub log_by_name: BTreeMap<String, u64>,
    /// Total hits from worker_report.txt failpoint_hits section.
    pub report_total: u64,
    /// Per-failpoint hits from worker_report.txt.
    pub report_by_name: BTreeMap<String, u64>,
}

impl FailpointHitStats {
    /// Check if log and report hit counts are consistent.
    pub fn is_consistent(&self) -> bool {
        self.log_total == self.report_total && self.log_by_name == self.report_by_name
    }
}

/// Parse failpoint hit records from worker.log content.
///
/// Looks for log lines matching:
/// `... [INFO] failpoint triggered; name => <name>, fp_count => <n>,
/// total_count => <m>`
pub fn parse_failpoint_hits_from_log(log_content: &str) -> (u64, BTreeMap<String, u64>) {
    let mut by_name: BTreeMap<String, u64> = BTreeMap::new();
    let mut max_total = 0u64;

    for line in log_content.lines() {
        if !line.contains("failpoint triggered") {
            continue;
        }
        // Parse: name => <name>, fp_count => <n>, total_count => <m>
        // Note: Some log lines (e.g., from writer.rs) only have "name" without counts.
        // We only update by_name when fp_count is present to avoid overwriting valid
        // counts.
        let name = extract_log_field(line, "name");
        let fp_count = extract_log_field(line, "fp_count").and_then(|s| s.parse::<u64>().ok());
        let total_count = extract_log_field(line, "total_count")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);

        if let (Some(name), Some(count)) = (name, fp_count) {
            // Use max to handle out-of-order log lines
            let entry = by_name.entry(name).or_insert(0);
            *entry = (*entry).max(count);
        }
        max_total = max_total.max(total_count);
    }

    (max_total, by_name)
}

fn extract_log_field(line: &str, field: &str) -> Option<String> {
    // Try slog format first: "field => value"
    let slog_pattern = format!("{} => ", field);
    if let Some(start) = line.find(&slog_pattern) {
        let value_start = start + slog_pattern.len();
        let rest = &line[value_start..];
        let end = rest.find(|c| c == ',' || c == ';').unwrap_or(rest.len());
        return Some(rest[..end].trim().to_string());
    }

    // Try colon format: "field: value"
    let colon_pattern = format!("{}: ", field);
    if let Some(start) = line.find(&colon_pattern) {
        let value_start = start + colon_pattern.len();
        let rest = &line[value_start..];
        let end = rest.find(|c| c == ',' || c == ';').unwrap_or(rest.len());
        return Some(rest[..end].trim().to_string());
    }

    None
}

/// Parse failpoint hit records from worker_report.txt content.
///
/// Looks for section:
/// ```text
/// failpoint_hits: (total=N)
///   - name1: count1
///   - name2: count2
/// ```
pub fn parse_failpoint_hits_from_report(report_content: &str) -> (u64, BTreeMap<String, u64>) {
    let mut total = 0u64;
    let mut by_name: BTreeMap<String, u64> = BTreeMap::new();
    let mut in_section = false;
    let mut section_indent = 0usize;

    for line in report_content.lines() {
        let trimmed = line.trim_start();
        let current_indent = line.len() - trimmed.len();

        // Match "failpoint_hits:" at any indentation level
        if trimmed.starts_with("failpoint_hits:") {
            in_section = true;
            section_indent = current_indent;
            // Extract total from "failpoint_hits: (total=N)"
            if let Some(start) = trimmed.find("(total=") {
                let rest = &trimmed[start + 7..];
                if let Some(end) = rest.find(')') {
                    if let Ok(t) = rest[..end].parse::<u64>() {
                        total = t;
                    }
                }
            }
            continue;
        }
        if in_section {
            // Items are indented relative to section header
            if trimmed.starts_with("- ") && current_indent > section_indent {
                // Parse "- name: count"
                let content = &trimmed[2..];
                if let Some((name, count_str)) = content.split_once(':') {
                    if let Ok(count) = count_str.trim().parse::<u64>() {
                        by_name.insert(name.to_string(), count);
                    }
                }
            } else if !trimmed.is_empty() && current_indent <= section_indent {
                // End of section (new key at same or lower indentation)
                in_section = false;
            }
        }
    }

    (total, by_name)
}

/// Collect failpoint hit statistics from worker.log and worker_report.txt.
///
/// Tries multiple report sources:
/// 1. worker_report.txt (written by worker, may be deleted after control reads
///    it)
/// 2. test_report.txt (written by control, embeds worker_report section)
pub fn collect_failpoint_hit_stats(data_dir: &Path) -> FailpointHitStats {
    let mut stats = FailpointHitStats::default();

    // Parse worker.log
    let worker_log_path = data_dir.join("worker.log");
    if let Ok(content) = fs::read_to_string(&worker_log_path) {
        let (total, by_name) = parse_failpoint_hits_from_log(&content);
        stats.log_total = total;
        stats.log_by_name = by_name;
    }

    // Try worker_report.txt first (written by worker before control reads it)
    let report_path = data_dir.join("worker_report.txt");
    if let Ok(content) = fs::read_to_string(&report_path) {
        let (total, by_name) = parse_failpoint_hits_from_report(&content);
        stats.report_total = total;
        stats.report_by_name = by_name;
        return stats;
    }

    // Fallback: try test_report.txt (control embeds worker_report section)
    let test_report_path = data_dir.join("test_report.txt");
    if let Ok(content) = fs::read_to_string(&test_report_path) {
        let (total, by_name) = parse_failpoint_hits_from_report(&content);
        stats.report_total = total;
        stats.report_by_name = by_name;
    }

    stats
}

const TEST_REPORT_NAME: &str = "test_report.txt";

#[derive(Clone, Copy)]
pub struct DiskUsageStats {
    pub final_bytes: u64,
    pub max_bytes: u64,
}

#[derive(Clone, Copy, Default)]
struct GcLogStats {
    local_file_gc_triggers: u64,
    local_file_gc_deleted_files: u64,
    dfs_gc_triggers: u64,
    dfs_gc_deleted_files: u64,
}

impl GcLogStats {
    fn parse(content: &str) -> Self {
        let mut stats = Self::default();
        for line in content.lines() {
            if line.contains("local file gc triggered") {
                stats.local_file_gc_triggers += 1;
                continue;
            }
            if line.contains("local file GC remove file")
                || line.contains("local file GC remove txn chunk")
                || line.contains("gc runner delete sst uuid")
            {
                stats.local_file_gc_deleted_files += 1;
                continue;
            }
            if line.contains("Triggering dfs-gc") {
                stats.dfs_gc_triggers += 1;
                continue;
            }
            if line.contains(" is permanently removed") {
                if line.contains(".sst") {
                    stats.dfs_gc_deleted_files += 1;
                }
                continue;
            }
            if line.contains(" is removed") && line.contains(".sst") {
                stats.dfs_gc_deleted_files += 1;
            }
        }
        stats
    }
}

pub fn read_worker_report(data_dir: &Path) -> Option<String> {
    let report_path = data_dir.join("worker_report.txt");
    match fs::read_to_string(&report_path) {
        Ok(contents) => {
            if let Err(err) = fs::remove_file(&report_path) {
                if err.kind() != std::io::ErrorKind::NotFound {
                    warn!(
                        "Failed to remove worker report";
                        "path" => ?report_path,
                        "error" => ?err
                    );
                }
            }
            Some(contents)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => {
            warn!(
                "Failed to read worker report";
                "path" => ?report_path,
                "error" => ?err
            );
            None
        }
    }
}

/// Cap log reads at 64 MB to prevent OOM on accumulated logs.
const MAX_LOG_READ_BYTES: u64 = 64 * 1024 * 1024;

fn read_log_content(data_dir: &Path) -> Option<String> {
    let log_path = data_dir.join("tikv.log");
    let metadata = match fs::metadata(&log_path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return None,
        Err(err) => {
            warn!("Failed to stat log file"; "path" => ?log_path, "error" => ?err);
            return None;
        }
    };

    if metadata.len() > MAX_LOG_READ_BYTES {
        warn!(
            "Log file too large for report, reading tail only";
            "path" => ?log_path,
            "size_bytes" => metadata.len(),
            "max_bytes" => MAX_LOG_READ_BYTES
        );
        // Read only the tail to capture the most recent entries.
        return read_log_tail(&log_path, MAX_LOG_READ_BYTES);
    }

    match fs::read_to_string(&log_path) {
        Ok(content) => Some(content),
        Err(err) => {
            warn!("Failed to read log file"; "path" => ?log_path, "error" => ?err);
            None
        }
    }
}

fn read_log_tail(path: &Path, max_bytes: u64) -> Option<String> {
    use std::io::{Read, Seek, SeekFrom};

    let mut file = std::fs::File::open(path).ok()?;
    let file_len = file.metadata().ok()?.len();

    if file_len > max_bytes {
        file.seek(SeekFrom::End(-(max_bytes as i64))).ok()?;
    }

    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).ok()?;
    let mut buf = String::from_utf8_lossy(&bytes).into_owned();

    // Skip partial first line after seeking into the middle.
    if file_len > max_bytes {
        if let Some(pos) = buf.find('\n') {
            buf.drain(..=pos);
        }
    }

    Some(buf)
}

fn parse_log_stats(
    log_content: Option<&str>,
    allowlist_path: Option<&Path>,
) -> Option<LogValidationResult> {
    let content = log_content?;
    match log_validator::validate_log_content(content, allowlist_path) {
        Ok(stats) => Some(stats),
        Err(err) => {
            warn!("Log validation failed while collecting stats"; "error" => ?err);
            None
        }
    }
}

fn count_dfs_sst_files(data_dir: &Path) -> Option<u64> {
    let dfs_dir = data_dir.join("oss");
    if !dfs_dir.exists() {
        return None;
    }
    match count_files_with_extension(&dfs_dir, OsStr::new("sst")) {
        Ok(count) => Some(count),
        Err(err) => {
            warn!(
                "Failed to count DFS sst files";
                "path" => ?dfs_dir,
                "error" => ?err
            );
            None
        }
    }
}

fn count_files_with_extension(path: &Path, extension: &OsStr) -> Result<u64> {
    let metadata = fs::symlink_metadata(path).context("stat failed")?;
    if metadata.is_file() {
        let matches = path
            .extension()
            .map(|ext| ext == extension)
            .unwrap_or(false);
        return Ok(u64::from(matches));
    }
    if !metadata.is_dir() {
        return Ok(0);
    }
    let mut total = 0u64;
    for entry in fs::read_dir(path).context("read_dir failed")? {
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) => {
                warn!("read_dir entry failed"; "path" => ?path, "error" => ?err);
                continue;
            }
        };
        match count_files_with_extension(&entry.path(), extension) {
            Ok(count) => {
                total = total.saturating_add(count);
            }
            Err(err) => {
                warn!("extension scan failed"; "path" => ?entry.path(), "error" => ?err);
            }
        }
    }
    Ok(total)
}

pub fn dir_size_bytes(path: &Path) -> Result<u64> {
    let metadata = fs::symlink_metadata(path).context("stat failed")?;
    if metadata.is_file() {
        return Ok(metadata.len());
    }
    if !metadata.is_dir() {
        return Ok(0);
    }
    let mut total = 0u64;
    for entry in fs::read_dir(path).context("read_dir failed")? {
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) => {
                warn!("read_dir entry failed"; "path" => ?path, "error" => ?err);
                continue;
            }
        };
        match dir_size_bytes(&entry.path()) {
            Ok(size) => {
                total = total.saturating_add(size);
            }
            Err(err) => {
                warn!("dir size scan failed"; "path" => ?entry.path(), "error" => ?err);
            }
        }
    }
    Ok(total)
}

fn fault_mode_name(config: &StressConfig) -> &'static str {
    let fm = &config.fault_mode;
    match (fm.blackbox, fm.whitebox) {
        (true, true) => "all",
        (true, false) => "blackbox",
        (false, true) => "whitebox",
        (false, false) => "none",
    }
}

fn append_summary(lines: &mut Vec<String>, config: &StressConfig, crash_count: u32) {
    lines.push("summary:".to_string());
    lines.push(format!("  - duration_s: {}", config.duration.as_secs()));
    lines.push(format!("  - threads: {}", config.threads));
    lines.push(format!("  - fault_mode: {}", fault_mode_name(config)));
    lines.push(format!("  - crash_count: {}", crash_count));
}

fn append_region_stats(
    lines: &mut Vec<String>,
    final_region_count: Option<u64>,
    max_region_count: Option<u64>,
) {
    lines.push("regions:".to_string());
    match (final_region_count, max_region_count) {
        (Some(final_count), Some(max_count)) => {
            lines.push(format!("  - final: {}", final_count));
            lines.push(format!("  - max: {}", max_count));
            lines.push(format!("  - multi_region_covered: {}", max_count >= 2));
            if max_count < 2 {
                lines.push("multi_region_hint: increase split/batch_split frequency".to_string());
            }
        }
        _ => {
            lines.push("  - final: unknown".to_string());
            lines.push("  - max: unknown".to_string());
            lines.push("  - multi_region_covered: unknown".to_string());
        }
    }
}

fn append_disk_usage(lines: &mut Vec<String>, disk_usage: Option<DiskUsageStats>) {
    lines.push("disk_usage_bytes:".to_string());
    if let Some(usage) = disk_usage {
        lines.push(format!("  - final: {}", usage.final_bytes));
        lines.push(format!("  - max: {}", usage.max_bytes));
    } else {
        lines.push("  - final: unknown".to_string());
        lines.push("  - max: unknown".to_string());
    }
}

fn append_gc_metrics(
    lines: &mut Vec<String>,
    dfs_sst_files: Option<u64>,
    gc_stats: Option<GcLogStats>,
) {
    lines.push("gc_metrics:".to_string());
    if let Some(count) = dfs_sst_files {
        lines.push(format!("  - dfs_sst_files: {}", count));
    } else {
        lines.push("  - dfs_sst_files: unknown".to_string());
    }
    if let Some(stats) = gc_stats {
        lines.push(format!(
            "  - local_file_gc_triggers: {}",
            stats.local_file_gc_triggers
        ));
        lines.push(format!(
            "  - local_file_gc_deleted_files: {}",
            stats.local_file_gc_deleted_files
        ));
        lines.push(format!("  - dfs_gc_triggers: {}", stats.dfs_gc_triggers));
        lines.push(format!(
            "  - dfs_gc_deleted_files: {}",
            stats.dfs_gc_deleted_files
        ));
    } else {
        lines.push("  - local_file_gc_triggers: unknown".to_string());
        lines.push("  - local_file_gc_deleted_files: unknown".to_string());
        lines.push("  - dfs_gc_triggers: unknown".to_string());
        lines.push("  - dfs_gc_deleted_files: unknown".to_string());
    }
}

fn append_log_stats(lines: &mut Vec<String>, log_stats: Option<LogValidationResult>) {
    lines.push("log_validation:".to_string());
    if let Some(stats) = log_stats {
        lines.push(format!("  - total_lines: {}", stats.total_lines));
        lines.push(format!("  - errors_found: {}", stats.errors_found));
        lines.push(format!("  - warnings_found: {}", stats.warnings_found));
        lines.push(format!("  - allowlisted: {}", stats.allowlisted));
        lines.push(format!("  - unexpected: {}", stats.unexpected_errors.len()));
    } else {
        lines.push("  - total_lines: unknown".to_string());
        lines.push("  - errors_found: unknown".to_string());
        lines.push("  - warnings_found: unknown".to_string());
        lines.push("  - allowlisted: unknown".to_string());
        lines.push("  - unexpected: unknown".to_string());
    }
}

fn append_worker_report(lines: &mut Vec<String>, worker_report: Option<String>) {
    if let Some(report) = worker_report {
        lines.push("worker_report:".to_string());
        for line in report.lines() {
            lines.push(format!("  {}", line));
        }
    } else {
        lines.push("worker_report: unavailable".to_string());
    }
}

fn format_test_report(
    config: &StressConfig,
    crash_count: u32,
    max_region_count: Option<u64>,
    final_region_count: Option<u64>,
    disk_usage: Option<DiskUsageStats>,
    dfs_sst_files: Option<u64>,
    gc_stats: Option<GcLogStats>,
    log_stats: Option<LogValidationResult>,
    worker_report: Option<String>,
) -> String {
    let mut lines = Vec::new();
    lines.push("stress_test_report".to_string());
    append_summary(&mut lines, config, crash_count);
    append_region_stats(&mut lines, final_region_count, max_region_count);
    append_disk_usage(&mut lines, disk_usage);
    append_gc_metrics(&mut lines, dfs_sst_files, gc_stats);
    append_log_stats(&mut lines, log_stats);
    append_worker_report(&mut lines, worker_report);
    lines.join("\n")
}

/// Write the test report to the data directory.
pub fn write_test_report(
    config: &StressConfig,
    crash_count: u32,
    final_region_count: Option<u64>,
    max_region_count: Option<u64>,
    disk_usage: Option<DiskUsageStats>,
    worker_report: Option<String>,
) -> Result<()> {
    let log_content = read_log_content(&config.data_dir);
    let log_stats = parse_log_stats(log_content.as_deref(), config.log_allowlist_path.as_deref());
    let gc_stats = log_content.as_deref().map(GcLogStats::parse);
    let dfs_sst_files = count_dfs_sst_files(&config.data_dir);
    let report = format_test_report(
        config,
        crash_count,
        max_region_count,
        final_region_count,
        disk_usage,
        dfs_sst_files,
        gc_stats,
        log_stats,
        worker_report,
    );
    let report_path = config.data_dir.join(TEST_REPORT_NAME);
    fs::write(&report_path, report.as_bytes()).context("write test report failed")?;
    info!("Test report written"; "path" => ?report_path);
    Ok(())
}
