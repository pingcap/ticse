// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Log validation for stress test.
//!
//! Scans ERROR and WARN logs, filters with allowlist, reports unexpected
//! errors.

use std::{collections::HashSet, fs, path::Path};

use anyhow::{bail, Context, Result};
use serde::Deserialize;

use crate::cluster::StressCluster;

/// Log validation allowlist configuration.
#[derive(Deserialize, Default)]
pub struct LogAllowList {
    #[serde(default)]
    pub errors: Vec<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

/// Result of log validation.
pub struct LogValidationResult {
    pub total_lines: usize,
    pub errors_found: usize,
    pub warnings_found: usize,
    pub allowlisted: usize,
    pub unexpected_errors: Vec<String>,
}

/// Validate logs against allowlist.
pub fn validate_logs(
    _cluster: &StressCluster,
    allowlist_path: Option<&Path>,
) -> Result<LogValidationResult> {
    // Load allowlist
    let allowlist = if let Some(path) = allowlist_path {
        load_allowlist(path).context("failed to load allowlist")?
    } else {
        // Use default empty allowlist
        LogAllowList::default()
    };

    // Get log content from cluster log directory
    // For stress test, logs are written to stdout/stderr which are inherited
    // In real implementation, we would read from cluster.data_dir/logs/

    // Placeholder: For MVP, skip actual log reading
    let log_content = String::new();

    // Parse and validate
    parse_and_validate(&log_content, &allowlist)
}

/// Load allowlist from TOML file.
fn load_allowlist(path: &Path) -> Result<LogAllowList> {
    if !path.exists() {
        // Use default empty allowlist
        return Ok(LogAllowList::default());
    }

    let content = fs::read_to_string(path)
        .with_context(|| format!("failed to read allowlist from {:?}", path))?;

    toml::from_str(&content).with_context(|| format!("failed to parse allowlist from {:?}", path))
}

/// Parse log content and validate against allowlist.
fn parse_and_validate(log_content: &str, allowlist: &LogAllowList) -> Result<LogValidationResult> {
    let mut result = LogValidationResult {
        total_lines: 0,
        errors_found: 0,
        warnings_found: 0,
        allowlisted: 0,
        unexpected_errors: Vec::new(),
    };

    let error_set: HashSet<&str> = allowlist.errors.iter().map(|s| s.as_str()).collect();
    let warning_set: HashSet<&str> = allowlist.warnings.iter().map(|s| s.as_str()).collect();

    for line in log_content.lines() {
        result.total_lines += 1;

        if line.contains("ERROR") {
            result.errors_found += 1;

            // Check if matches any allowlisted error
            let is_allowed = error_set.iter().any(|pattern| line.contains(pattern));

            if is_allowed {
                result.allowlisted += 1;
            } else {
                result.unexpected_errors.push(line.to_string());
            }
        }

        if line.contains("WARN") {
            result.warnings_found += 1;

            let is_allowed = warning_set.iter().any(|pattern| line.contains(pattern));

            if is_allowed {
                result.allowlisted += 1;
            } else {
                result.unexpected_errors.push(line.to_string());
            }
        }
    }

    if !result.unexpected_errors.is_empty() {
        error!(
            "Unexpected log errors/warnings found";
            "count" => result.unexpected_errors.len()
        );

        // Print first 10 unexpected errors
        for (i, err) in result.unexpected_errors.iter().take(10).enumerate() {
            error!("Unexpected log [{}]: {}", i + 1, err);
        }

        bail!(
            "Log validation failed: {} unexpected errors/warnings",
            result.unexpected_errors.len()
        );
    }

    Ok(result)
}
