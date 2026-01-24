// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Log validation for stress test.
//!
//! Scans ERROR and WARN logs from TiKV log file, filters with allowlist,
//! and reports unexpected errors.
//!
//! ## Log Format
//!
//! TiKV logs follow slog format:
//! ```text
//! 2026/01/18 12:00:00.123 module.rs:42: [ERROR] message; key => value
//! ```
//!
//! ## Allowlist
//!
//! Expected errors during stress testing (e.g., injected failpoint errors)
//! can be allowlisted via TOML configuration:
//!
//! ```toml
//! [errors]
//! patterns = [
//!     "injected sst write error",
//!     "failpoint triggered",
//! ]
//!
//! [warnings]
//! patterns = [
//!     "retry send message",
//! ]
//! ```

use std::{
    collections::HashSet,
    fs::{self, File},
    io::{BufRead, BufReader},
    path::Path,
};

use anyhow::{bail, Context, Result};
use serde::Deserialize;

use crate::cluster::StressCluster;

/// Log validation allowlist configuration.
#[derive(Debug, Deserialize, Default)]
pub struct LogAllowList {
    #[serde(default)]
    pub errors: Vec<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

impl LogAllowList {
    /// Default allowlist for known benign errors during stress testing.
    fn default_with_stress_patterns() -> Self {
        Self {
            errors: vec![
                // Failpoint injection errors (expected during whitebox testing)
                "injected sst write error".to_string(),
                "injected sst sync error".to_string(),
                "injected sst read error".to_string(),
                "injected file rename error".to_string(),
                "injected file delete error".to_string(),
                "kvengine_sync_dir_error".to_string(),
                "injected states write error".to_string(),
                "injected rlog write error".to_string(),
                "injected manifest update error".to_string(),
                "injected wal read error".to_string(),
                "injected wal write error".to_string(),
                "injected wal sync error".to_string(),
                "rfengine persist failed, stopping store".to_string(),
                "injected: local_file_gc_remove_error".to_string(),
                "failpoint triggered".to_string(),
                // Region operations that may fail transiently
                "region not found".to_string(),
                "not leader".to_string(),
                "epoch not match".to_string(),
                "stale command".to_string(),
                // Transient network/RPC errors
                "connection refused".to_string(),
                "broken pipe".to_string(),
            ],
            warnings: vec![
                // Common transient warnings
                "retry send message".to_string(),
                "raft message dropped".to_string(),
                "snapshot is stale".to_string(),
                "region is merging".to_string(),
                "peer not found".to_string(),
            ],
        }
    }

    /// Merge patterns from another allowlist.
    fn merge(&mut self, other: Self) {
        self.errors.extend(other.errors);
        self.warnings.extend(other.warnings);
    }
}

/// Result of log validation.
#[derive(Debug)]
pub struct LogValidationResult {
    pub total_lines: usize,
    pub errors_found: usize,
    pub warnings_found: usize,
    pub allowlisted: usize,
    pub unexpected_errors: Vec<String>,
}

/// Validate TiKV logs against allowlist.
///
/// Reads from the TiKV log file (tikv.log) which contains runtime logs from
/// kvengine, rfengine, and other TiKV components. Control process framework
/// logs go to stdout and are not validated.
///
/// Returns early with empty result if log file doesn't exist.
pub fn validate_logs(
    cluster: &StressCluster,
    allowlist_path: Option<&Path>,
) -> Result<LogValidationResult> {
    let allowlist = load_allowlist_with_defaults(allowlist_path)?;

    // Read TiKV log file (separate from control process stdout)
    let log_path = cluster.tikv_log_path();

    if !log_path.exists() {
        // Log file not found - this is expected in test environment where logs go to
        // stdout. Skip validation gracefully.
        info!(
            "Log file not found, skipping log validation";
            "path" => ?log_path,
            "note" => "logs may be going to stdout in test environment"
        );
        return Ok(LogValidationResult {
            total_lines: 0,
            errors_found: 0,
            warnings_found: 0,
            allowlisted: 0,
            unexpected_errors: Vec::new(),
        });
    }

    let file =
        File::open(&log_path).with_context(|| format!("failed to open log file {:?}", log_path))?;
    let file_size = file.metadata().map(|m| m.len()).unwrap_or(0);

    info!("Validating log file"; "path" => ?log_path, "size_bytes" => file_size);

    let reader = BufReader::new(file);
    parse_and_validate_reader(reader, &allowlist)
}

/// Validate log content directly (for testing or when logs are captured).
pub fn validate_log_content(
    log_content: &str,
    allowlist_path: Option<&Path>,
) -> Result<LogValidationResult> {
    let allowlist = load_allowlist_with_defaults(allowlist_path)?;

    parse_and_validate(log_content, &allowlist)
}

/// Load allowlist from TOML file.
fn load_allowlist(path: &Path) -> Result<LogAllowList> {
    if !path.exists() {
        return Ok(LogAllowList::default());
    }

    let content = fs::read_to_string(path)
        .with_context(|| format!("failed to read allowlist from {:?}", path))?;

    toml::from_str(&content).with_context(|| format!("failed to parse allowlist from {:?}", path))
}

fn load_allowlist_with_defaults(allowlist_path: Option<&Path>) -> Result<LogAllowList> {
    let mut allowlist = if let Some(path) = allowlist_path {
        load_allowlist(path).context("failed to load allowlist")?
    } else {
        LogAllowList::default()
    };
    allowlist.merge(LogAllowList::default_with_stress_patterns());
    Ok(allowlist)
}

/// Parse log content from a string and validate against allowlist.
fn parse_and_validate(log_content: &str, allowlist: &LogAllowList) -> Result<LogValidationResult> {
    let error_patterns = lowercased_patterns(&allowlist.errors);
    let warning_patterns = lowercased_patterns(&allowlist.warnings);
    let mut result = LogValidationResult {
        total_lines: 0,
        errors_found: 0,
        warnings_found: 0,
        allowlisted: 0,
        unexpected_errors: Vec::new(),
    };

    for line in log_content.lines() {
        check_log_line(line, &error_patterns, &warning_patterns, &mut result);
    }

    finalize_result(result)
}

/// Parse log content from a reader (streaming, memory-efficient).
fn parse_and_validate_reader<R: BufRead>(
    reader: R,
    allowlist: &LogAllowList,
) -> Result<LogValidationResult> {
    let error_patterns = lowercased_patterns(&allowlist.errors);
    let warning_patterns = lowercased_patterns(&allowlist.warnings);
    let mut result = LogValidationResult {
        total_lines: 0,
        errors_found: 0,
        warnings_found: 0,
        allowlisted: 0,
        unexpected_errors: Vec::new(),
    };

    for line_result in reader.lines() {
        let line = match line_result {
            Ok(l) => l,
            Err(_) => continue,
        };
        check_log_line(&line, &error_patterns, &warning_patterns, &mut result);
    }

    finalize_result(result)
}

fn check_log_line(
    line: &str,
    error_patterns: &HashSet<String>,
    warning_patterns: &HashSet<String>,
    result: &mut LogValidationResult,
) {
    result.total_lines += 1;

    if line.contains("[ERROR]") || line.contains("[CRIT]") {
        result.errors_found += 1;
        let lower_line = line.to_lowercase();
        let is_allowed = error_patterns
            .iter()
            .any(|pattern| lower_line.contains(pattern.as_str()));
        if is_allowed {
            result.allowlisted += 1;
        } else {
            result.unexpected_errors.push(line.to_string());
        }
    }

    if line.contains("[WARN]") {
        result.warnings_found += 1;
        let lower_line = line.to_lowercase();
        let is_allowed = warning_patterns
            .iter()
            .any(|pattern| lower_line.contains(pattern.as_str()));
        if is_allowed {
            result.allowlisted += 1;
        } else {
            result.unexpected_errors.push(line.to_string());
        }
    }
}

fn finalize_result(result: LogValidationResult) -> Result<LogValidationResult> {
    info!(
        "Log validation complete";
        "total_lines" => result.total_lines,
        "errors_found" => result.errors_found,
        "warnings_found" => result.warnings_found,
        "allowlisted" => result.allowlisted,
        "unexpected" => result.unexpected_errors.len()
    );

    if !result.unexpected_errors.is_empty() {
        error!(
            "Unexpected log errors/warnings found";
            "count" => result.unexpected_errors.len()
        );

        for (i, err) in result.unexpected_errors.iter().take(10).enumerate() {
            error!(
                "Unexpected log entry";
                "index" => i + 1,
                "content" => err.as_str()
            );
        }

        if result.unexpected_errors.len() > 10 {
            error!(
                "Additional unexpected entries omitted";
                "remaining" => result.unexpected_errors.len() - 10
            );
        }

        bail!(
            "Log validation failed: {} unexpected errors/warnings",
            result.unexpected_errors.len()
        );
    }

    Ok(result)
}

fn lowercased_patterns(patterns: &[String]) -> HashSet<String> {
    patterns
        .iter()
        .map(|pattern| pattern.to_lowercase())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_error_log() {
        let log = r#"
2026/01/18 12:00:00.123 dfs.rs:477: [ERROR] injected sst write error; file => test.sst
2026/01/18 12:00:01.456 store.rs:100: [WARN] retry send message; peer_id => 1
2026/01/18 12:00:02.789 peer.rs:200: [ERROR] unexpected error; msg => something bad
"#;

        let allowlist = LogAllowList::default_with_stress_patterns();
        let result = parse_and_validate(log, &allowlist).unwrap_err();

        // Should fail because "something bad" is not allowlisted
        assert!(result.to_string().contains("unexpected errors"));
    }

    #[test]
    fn test_all_allowlisted() {
        let log = r#"
2026/01/18 12:00:00.123 dfs.rs:477: [ERROR] injected sst write error; file => test.sst
2026/01/18 12:00:00.124 dfs.rs:496: [ERROR] IO error: injected: kvengine_sync_dir_error; file_id => 42
2026/01/18 12:00:00.125 gc.rs:110: [ERROR] local file gc kv files failed Io { err: Custom { kind: Other, error: "injected: local_file_gc_remove_error" }, ctx: "gc.sst.remove_file" }
2026/01/18 12:00:00.126 peer_worker.rs:860: [ERROR] rfengine persist failed, stopping store; store_id => 1
2026/01/18 12:00:01.456 store.rs:100: [WARN] retry send message; peer_id => 1
2026/01/18 12:00:02.789 peer.rs:200: [INFO] normal operation
"#;

        let allowlist = LogAllowList::default_with_stress_patterns();
        let result = parse_and_validate(log, &allowlist).unwrap();

        assert_eq!(result.errors_found, 4);
        assert_eq!(result.warnings_found, 1);
        assert_eq!(result.allowlisted, 5);
        assert!(result.unexpected_errors.is_empty());
    }
}
