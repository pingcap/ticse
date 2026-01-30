// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Validation inconsistency detection tests.
//!
//! Verifies that the stress test validation logic correctly detects
//! various inconsistencies between TiKV and RefStore.

use std::{path::PathBuf, process::Command};

use serial_test::serial;
use tempfile::Builder as TempDirBuilder;

struct TestResult {
    output: std::process::Output,
    data_dir: PathBuf,
}

impl TestResult {
    /// Get combined output from stdout, stderr, and log files.
    fn combined_output(&self) -> String {
        let mut combined = String::new();

        // Add cargo nextest stdout/stderr
        combined.push_str(&String::from_utf8_lossy(&self.output.stdout));
        combined.push_str("\n");
        combined.push_str(&String::from_utf8_lossy(&self.output.stderr));

        // Add runner stdout/stderr from stress subprocess
        for (label, filename) in [
            ("runner.stdout", "runner.stdout"),
            ("runner.stderr", "runner.stderr"),
        ] {
            let path = self.data_dir.join(filename);
            if let Ok(content) = std::fs::read_to_string(&path) {
                if !content.is_empty() {
                    combined.push_str(&format!("\n--- {} ---\n", label));
                    combined.push_str(&content);
                }
            }
        }

        // Add worker.log which contains validation errors
        let worker_log = self.data_dir.join("worker.log");
        if let Ok(content) = std::fs::read_to_string(&worker_log) {
            // Only include last 10KB of log to avoid huge output
            let tail = if content.len() > 10000 {
                &content[content.len() - 10000..]
            } else {
                &content
            };
            combined.push_str("\n--- worker.log (tail) ---\n");
            combined.push_str(tail);
        }

        combined
    }
}

fn create_data_dir(test_name: &str) -> PathBuf {
    TempDirBuilder::new()
        .prefix(&format!("stress_validation_test_{}_", test_name))
        .tempdir()
        .expect("failed to create temp dir for validation test")
        .into_path()
}

fn run_stress_with_injection(env_var: &str, test_name: &str) -> TestResult {
    let data_dir = create_data_dir(test_name);
    let refstore_path = data_dir.join("refstore");
    let pending_dir = data_dir.join("pending");

    // No-fault run to ensure RefStore is populated before validation injection.
    // Use write-only puts with small batches for determinism and speed.
    let args = format!(
        "duration=10 fault_mode=none threads=1 \
         ops_per_refstore_sync=1 write_only=true \
         write_batch_min=2 write_batch_max=2 \
         op_mix_put_pct=100 op_mix_get_pct=0 op_mix_delete_pct=0 \
         op_mix_scan_pct=0 op_mix_batch_get_pct=0 \
         data_dir={} refstore_path={} pending_dir={}",
        data_dir.display(),
        refstore_path.display(),
        pending_dir.display()
    );

    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let workspace_root = PathBuf::from(manifest_dir).parent().unwrap().to_path_buf();

    eprintln!(
        "Running validation test {} (env={}, data_dir={})",
        test_name,
        env_var,
        data_dir.display()
    );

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
        .env(env_var, "1")
        .current_dir(&workspace_root)
        .output()
        .expect("failed to run stress test");

    TestResult { output, data_dir }
}

fn assert_expected_failure(result: &TestResult) {
    let combined = result.combined_output();
    let preview = &combined[..combined.len().min(2000)];

    // The stress test should fail because validation detects mismatch.
    assert!(
        !result.output.status.success(),
        "Expected stress test to fail.\nOutput:\n{}",
        preview
    );

    assert!(
        combined.contains("test test_stress ... FAILED"),
        "Expected stress test to report failure, but it did not.\nOutput:\n{}",
        preview
    );
}

/// Test: RefStore has key that TiKV doesn't → "data loss" detection
///
/// The injected fake key in RefStore will cause validation to fail
/// because TiKV doesn't have it (looks like data was lost).
#[test]
#[ignore]
#[serial(stress_validation)]
fn test_validation_detects_data_loss() {
    let result = run_stress_with_injection("INJECT_DATA_LOSS", "data_loss");

    assert_expected_failure(&result);

    eprintln!("SUCCESS: Data loss injection caused expected test failure");

    let _ = std::fs::remove_dir_all(&result.data_dir);
}

/// Test: TiKV has key that RefStore doesn't → "phantom write" detection
///
/// Deleting a key from RefStore (while TiKV still has it) simulates
/// a scenario where TiKV has "phantom writes" not tracked by oracle.
#[test]
#[ignore]
#[serial(stress_validation)]
fn test_validation_detects_phantom_write() {
    let result = run_stress_with_injection("INJECT_PHANTOM_WRITE", "phantom");

    assert_expected_failure(&result);

    eprintln!("SUCCESS: Phantom write injection caused expected test failure");

    let _ = std::fs::remove_dir_all(&result.data_dir);
}

/// Test: Value mismatch between TiKV and RefStore
///
/// Modifying a value in RefStore (different from TiKV's value) simulates
/// data corruption where values don't match.
#[test]
#[ignore]
#[serial(stress_validation)]
fn test_validation_detects_value_mismatch() {
    let result = run_stress_with_injection("INJECT_VALUE_MISMATCH", "mismatch");

    assert_expected_failure(&result);

    eprintln!("SUCCESS: Value mismatch injection caused expected test failure");

    let _ = std::fs::remove_dir_all(&result.data_dir);
}
