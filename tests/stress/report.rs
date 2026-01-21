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

use std::{ffi::OsStr, fs, path::Path};

use anyhow::{Context, Result};

use crate::{
    config::StressConfig,
    log_validator::{self, LogValidationResult},
};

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

pub fn read_perf_report(data_dir: &Path) -> Option<String> {
    let report_path = data_dir.join("perf_report.txt");
    match fs::read_to_string(&report_path) {
        Ok(contents) => {
            if let Err(err) = fs::remove_file(&report_path) {
                if err.kind() != std::io::ErrorKind::NotFound {
                    warn!(
                        "Failed to remove performance report";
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
                "Failed to read performance report";
                "path" => ?report_path,
                "error" => ?err
            );
            None
        }
    }
}

fn read_log_content(data_dir: &Path) -> Option<String> {
    let log_path = data_dir.join("tikv.log");
    match fs::read_to_string(&log_path) {
        Ok(content) => Some(content),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => {
            warn!(
                "Failed to read log file";
                "path" => ?log_path,
                "error" => ?err
            );
            None
        }
    }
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
    if config.fault_mode.is_blackbox() && config.fault_mode.is_whitebox() {
        return "all";
    }
    if config.fault_mode.is_whitebox_only() {
        return "whitebox";
    }
    if config.fault_mode.is_blackbox_only() {
        return "blackbox";
    }
    "none"
}

fn append_summary(lines: &mut Vec<String>, config: &StressConfig) {
    lines.push("summary:".to_string());
    lines.push(format!("  - duration_s: {}", config.duration.as_secs()));
    lines.push(format!("  - threads: {}", config.threads));
    lines.push(format!("  - fault_mode: {}", fault_mode_name(config)));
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

fn append_perf_report(lines: &mut Vec<String>, perf_report: Option<String>) {
    if let Some(report) = perf_report {
        lines.push("perf_report:".to_string());
        for line in report.lines() {
            lines.push(format!("  {}", line));
        }
    } else {
        lines.push("perf_report: unavailable".to_string());
    }
}

fn format_test_report(
    config: &StressConfig,
    max_region_count: Option<u64>,
    final_region_count: Option<u64>,
    disk_usage: Option<DiskUsageStats>,
    dfs_sst_files: Option<u64>,
    gc_stats: Option<GcLogStats>,
    log_stats: Option<LogValidationResult>,
    perf_report: Option<String>,
) -> String {
    let mut lines = Vec::new();
    lines.push("stress_test_report".to_string());
    append_summary(&mut lines, config);
    append_region_stats(&mut lines, final_region_count, max_region_count);
    append_disk_usage(&mut lines, disk_usage);
    append_gc_metrics(&mut lines, dfs_sst_files, gc_stats);
    append_log_stats(&mut lines, log_stats);
    append_perf_report(&mut lines, perf_report);
    lines.join("\n")
}

/// Write the test report to the data directory.
pub fn write_test_report(
    config: &StressConfig,
    final_region_count: Option<u64>,
    max_region_count: Option<u64>,
    disk_usage: Option<DiskUsageStats>,
    perf_report: Option<String>,
) -> Result<()> {
    let log_content = read_log_content(&config.data_dir);
    let log_stats = parse_log_stats(log_content.as_deref(), config.log_allowlist_path.as_deref());
    let gc_stats = log_content.as_deref().map(GcLogStats::parse);
    let dfs_sst_files = count_dfs_sst_files(&config.data_dir);
    let report = format_test_report(
        config,
        max_region_count,
        final_region_count,
        disk_usage,
        dfs_sst_files,
        gc_stats,
        log_stats,
        perf_report,
    );
    let report_path = config.data_dir.join(TEST_REPORT_NAME);
    fs::write(&report_path, report.as_bytes()).context("write test report failed")?;
    info!("Test report written"; "path" => ?report_path);
    Ok(())
}
