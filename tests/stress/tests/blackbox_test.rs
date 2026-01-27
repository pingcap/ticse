// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Blackbox (SIGKILL) trigger coverage test.
//!
//! Verifies that SIGKILL is successfully sent to worker process during
//! blackbox stress testing. Parses test_report.txt for crash_count to
//! confirm kill was triggered.

use std::{path::PathBuf, process::Command};

fn stress_data_dir() -> PathBuf {
    PathBuf::from("/tmp/stress_test_blackbox_coverage")
}

/// Parse crash_count from test_report.txt content.
/// Looks for: "  - crash_count: N"
fn parse_crash_count(report_content: &str) -> u64 {
    for line in report_content.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("- crash_count:") {
            if let Ok(count) = rest.trim().parse::<u64>() {
                return count;
            }
        }
    }
    0
}

fn run_blackbox_test() {
    let data_dir = stress_data_dir();
    let refstore_path = data_dir.join("refstore");
    let pending_dir = data_dir.join("pending");

    let _ = std::fs::remove_dir_all(&data_dir);

    // Short intervals (1-2s) to ensure SIGKILL triggers within 10s duration
    let args = format!(
        "duration=10 fault_mode=blackbox \
         min_blackbox_interval=1000 max_blackbox_interval=2000 \
         threads=2 data_dir={} refstore_path={} pending_dir={}",
        data_dir.display(),
        refstore_path.display(),
        pending_dir.display()
    );

    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let workspace_root = PathBuf::from(manifest_dir).parent().unwrap().to_path_buf();

    eprintln!("Running blackbox coverage test (args: {})", args);

    let output = Command::new("cargo")
        .args([
            "nextest",
            "run",
            "-p",
            "tests",
            "test_stress",
            "--no-capture",
        ])
        .env("STRESS_ARGS", &args)
        .current_dir(&workspace_root)
        .output()
        .expect("failed to execute cargo nextest");

    assert!(
        output.status.success(),
        "Blackbox stress test failed: exit status {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    // Parse test_report.txt for crash_count
    let report_path = data_dir.join("test_report.txt");
    let report_content = std::fs::read_to_string(&report_path).unwrap_or_else(|e| {
        panic!(
            "Failed to read test_report.txt: {} (path: {})",
            e,
            report_path.display()
        )
    });

    let crash_count = parse_crash_count(&report_content);
    eprintln!("Crash count: {}", crash_count);

    assert!(
        crash_count >= 1,
        "No crashes recorded (crash_count=0). Report:\n{}",
        report_content
    );

    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
#[ignore]
fn test_blackbox_sigkill_triggers() {
    run_blackbox_test();
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn test_parse_crash_count_basic() {
        let content = r#"
stress_test_report
summary:
  - duration_s: 10
  - threads: 2
  - fault_mode: blackbox
  - crash_count: 5
regions:
  - final: 3
"#;
        assert_eq!(parse_crash_count(content), 5);
    }

    #[test]
    fn test_parse_crash_count_zero() {
        let content = r#"
stress_test_report
summary:
  - duration_s: 10
  - threads: 2
  - fault_mode: none
  - crash_count: 0
"#;
        assert_eq!(parse_crash_count(content), 0);
    }

    #[test]
    fn test_parse_crash_count_missing() {
        let content = r#"
stress_test_report
summary:
  - duration_s: 10
  - threads: 2
"#;
        assert_eq!(parse_crash_count(content), 0);
    }
}
