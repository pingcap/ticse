// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Workload trigger coverage tests.
//!
//! Each test forces a single workload operation to trigger and verifies it
//! appears in test_report.txt ops_breakdown. Logs are best-effort for reads.

use std::{collections::BTreeMap, path::PathBuf, process::Command};

use serial_test::serial;
use tempfile::TempDir;

struct StressRunResult {
    _tempdir: TempDir,
    report_content: String,
    worker_log: String,
}

fn parse_total_ops(report: &str) -> Option<u64> {
    for line in report.lines() {
        let trimmed = line.trim_start();
        if let Some(rest) = trimmed.strip_prefix("- total_ops:") {
            let num = rest
                .trim()
                .split_whitespace()
                .next()
                .unwrap_or("0");
            if let Ok(val) = num.parse::<u64>() {
                return Some(val);
            }
        }
    }
    None
}

fn parse_ops_breakdown(report: &str) -> BTreeMap<String, u64> {
    let mut map = BTreeMap::new();
    let mut in_section = false;
    let mut section_indent = 0usize;

    for line in report.lines() {
        let trimmed = line.trim_start();
        let current_indent = line.len() - trimmed.len();
        if trimmed.starts_with("ops_breakdown:") {
            in_section = true;
            section_indent = current_indent;
            continue;
        }
        if in_section {
            if trimmed.starts_with("- ") && current_indent > section_indent {
                let content = &trimmed[2..];
                if let Some((name, count_str)) = content.split_once(':') {
                    if let Ok(count) = count_str.trim().parse::<u64>() {
                        map.insert(name.to_string(), count);
                    }
                }
            } else if !trimmed.is_empty() && current_indent <= section_indent {
                break;
            }
        }
    }

    map
}

fn parse_errors_by_op(report: &str) -> BTreeMap<String, u64> {
    let mut map = BTreeMap::new();
    let mut in_section = false;
    let mut section_indent = 0usize;

    for line in report.lines() {
        let trimmed = line.trim_start();
        let current_indent = line.len() - trimmed.len();
        if trimmed.starts_with("errors_by_op:") {
            in_section = true;
            section_indent = current_indent;
            continue;
        }
        if in_section {
            if trimmed.starts_with("- ") && current_indent > section_indent {
                let content = &trimmed[2..];
                if let Some((name, count_str)) = content.split_once(':') {
                    if let Ok(count) = count_str.trim().parse::<u64>() {
                        map.insert(name.to_string(), count);
                    }
                }
            } else if !trimmed.is_empty() && current_indent <= section_indent {
                break;
            }
        }
    }

    map
}

fn run_stress(args: &str, test_name: &str) -> StressRunResult {
    let tempdir = TempDir::new().expect("create temp dir");
    let data_dir = tempdir.path().join(format!("stress_workload_{}", test_name));
    let refstore_path = data_dir.join("refstore");
    let pending_dir = data_dir.join("pending");

    let _ = std::fs::remove_dir_all(&data_dir);
    std::fs::create_dir_all(&data_dir).expect("create data dir");

    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let workspace_root = PathBuf::from(manifest_dir).parent().unwrap().to_path_buf();

    let full_args = format!(
        "{args} data_dir={} refstore_path={} pending_dir={}",
        data_dir.display(),
        refstore_path.display(),
        pending_dir.display()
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
        .env("STRESS_ARGS", &full_args)
        .current_dir(&workspace_root)
        .output()
        .expect("failed to run stress test");

    assert!(
        output.status.success(),
        "stress test failed: status {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let report_path = data_dir.join("test_report.txt");
    let report_content = std::fs::read_to_string(&report_path).unwrap_or_else(|e| {
        panic!(
            "failed to read test_report.txt: {} (path: {})",
            e,
            report_path.display()
        )
    });
    let worker_log = std::fs::read_to_string(data_dir.join("worker.log")).unwrap_or_default();

    StressRunResult {
        _tempdir: tempdir,
        report_content,
        worker_log,
    }
}

fn find_progress_op_count(log: &str, op_field: &str) -> Option<u64> {
    for line in log.lines() {
        if !line.contains("Progress") {
            continue;
        }
        if let Some(idx) = line.find(op_field) {
            let rest = &line[idx + op_field.len()..];
            let num = rest
                .trim_start()
                .strip_prefix(':')
                .unwrap_or(rest)
                .trim_start();
            let count_str = num.split(',').next().unwrap_or("0").trim();
            if let Ok(val) = count_str.parse::<u64>() {
                return Some(val);
            }
        }
    }
    None
}

fn assert_op_triggered(result: &StressRunResult, op: &str, log_name: &str) {
    let total_ops = parse_total_ops(&result.report_content);
    assert!(
        total_ops.is_some(),
        "total_ops missing in report:\n{}",
        result.report_content
    );

    let breakdown = parse_ops_breakdown(&result.report_content);
    let count = breakdown.get(op).copied().unwrap_or(0);
    assert!(
        count > 0,
        "expected op '{}' triggered, but count=0. report:\n{}",
        op,
        result.report_content
    );

    let errors = parse_errors_by_op(&result.report_content);
    let error_count = errors.get(op).copied().unwrap_or(0);
    assert!(
        error_count == 0,
        "expected op '{}' errors=0, got {}. report:\n{}",
        op,
        error_count,
        result.report_content
    );

    let needle = "First occurrence";
    let op_key = format!("op => {}", log_name);
    let found = result
        .worker_log
        .lines()
        .any(|line| line.contains(needle) && line.contains(&op_key));
    if found {
        return;
    }

    let progress_field = format!("{}_ops", op);
    if let Some(count) = find_progress_op_count(&result.worker_log, &progress_field) {
        if count > 0 {
            return;
        }
    } else {
        // fall through to best-effort
    }

    eprintln!(
        "No reliable log entry found for op '{}'; skipping log assertion",
        op
    );
}

fn base_args() -> String {
    "duration=5 fault_mode=none threads=1 ops_per_refstore_sync=1 \
     write_batch_min=1 write_batch_max=1 value_size_min=64 value_size_max=64 \
     key_range=100 \
     ingest_one_in=0 flush_one_in=0 compaction_one_in=0 split_one_in=0 merge_one_in=0 \
     batch_split_one_in=0 scan_one_in=0 batch_get_one_in=0"
        .to_string()
}

#[test]
#[ignore]
#[serial(workload_trigger)]
fn test_workload_trigger_put() {
    let args = format!(
        "{} op_mix_put_pct=100 op_mix_get_pct=0 op_mix_delete_pct=0 \
         op_mix_scan_pct=0 op_mix_batch_get_pct=0",
        base_args()
    );
    let result = run_stress(&args, "put");
    assert_op_triggered(&result, "put", "Put");
}

#[test]
#[ignore]
#[serial(workload_trigger)]
fn test_workload_trigger_delete() {
    let args = format!(
        "{} op_mix_put_pct=0 op_mix_get_pct=0 op_mix_delete_pct=100 \
         op_mix_scan_pct=0 op_mix_batch_get_pct=0",
        base_args()
    );
    let result = run_stress(&args, "delete");
    assert_op_triggered(&result, "delete", "Delete");
}

#[test]
#[ignore]
#[serial(workload_trigger)]
fn test_workload_trigger_get() {
    let args = format!(
        "{} op_mix_put_pct=0 op_mix_get_pct=100 op_mix_delete_pct=0 \
         op_mix_scan_pct=0 op_mix_batch_get_pct=0",
        base_args()
    );
    let result = run_stress(&args, "get");
    assert_op_triggered(&result, "get", "Get");
}

#[test]
#[ignore]
#[serial(workload_trigger)]
fn test_workload_trigger_scan() {
    let args = format!(
        "{} op_mix_put_pct=0 op_mix_get_pct=0 op_mix_delete_pct=0 \
         op_mix_scan_pct=100 op_mix_batch_get_pct=0",
        base_args()
    );
    let result = run_stress(&args, "scan");
    assert_op_triggered(&result, "scan", "Scan");
}

#[test]
#[ignore]
#[serial(workload_trigger)]
fn test_workload_trigger_batch_get() {
    let args = format!(
        "{} op_mix_put_pct=0 op_mix_get_pct=0 op_mix_delete_pct=0 \
         op_mix_scan_pct=0 op_mix_batch_get_pct=100",
        base_args()
    );
    let result = run_stress(&args, "batch_get");
    assert_op_triggered(&result, "batch_get", "BatchGet");
}

#[test]
#[ignore]
#[serial(workload_trigger)]
fn test_workload_trigger_ingest() {
    let args = format!(
        "{} ingest_one_in=1 op_mix_put_pct=100 op_mix_get_pct=0 op_mix_delete_pct=0 \
         op_mix_scan_pct=0 op_mix_batch_get_pct=0",
        base_args()
    );
    let result = run_stress(&args, "ingest");
    assert_op_triggered(&result, "ingest", "Ingest");
}

#[test]
#[ignore]
#[serial(workload_trigger)]
fn test_workload_trigger_flush() {
    let args = format!(
        "{} flush_one_in=1 op_mix_put_pct=100 op_mix_get_pct=0 op_mix_delete_pct=0 \
         op_mix_scan_pct=0 op_mix_batch_get_pct=0",
        base_args()
    );
    let result = run_stress(&args, "flush");
    assert_op_triggered(&result, "flush", "Flush");
}

#[test]
#[ignore]
#[serial(workload_trigger)]
fn test_workload_trigger_compaction() {
    let args = format!(
        "{} compaction_one_in=1 op_mix_put_pct=100 op_mix_get_pct=0 op_mix_delete_pct=0 \
         op_mix_scan_pct=0 op_mix_batch_get_pct=0",
        base_args()
    );
    let result = run_stress(&args, "compaction");
    assert_op_triggered(&result, "compaction", "Compaction");
}

#[test]
#[ignore]
#[serial(workload_trigger)]
fn test_workload_trigger_split() {
    let args = format!(
        "{} split_one_in=1 op_mix_put_pct=100 op_mix_get_pct=0 op_mix_delete_pct=0 \
         op_mix_scan_pct=0 op_mix_batch_get_pct=0",
        base_args()
    );
    let result = run_stress(&args, "split");
    assert_op_triggered(&result, "split", "Split");
}

#[test]
#[ignore]
#[serial(workload_trigger)]
fn test_workload_trigger_batch_split() {
    let args = format!(
        "{} batch_split_one_in=1 batch_split_size=2 op_mix_put_pct=100 op_mix_get_pct=0 \
         op_mix_delete_pct=0 op_mix_scan_pct=0 op_mix_batch_get_pct=0",
        base_args()
    );
    let result = run_stress(&args, "batch_split");
    assert_op_triggered(&result, "batch_split", "BatchSplit");
}

#[test]
#[ignore]
#[serial(workload_trigger)]
fn test_workload_trigger_merge() {
    let args = format!(
        "{} merge_one_in=1 op_mix_put_pct=100 op_mix_get_pct=0 op_mix_delete_pct=0 \
         op_mix_scan_pct=0 op_mix_batch_get_pct=0",
        base_args()
    );
    let result = run_stress(&args, "merge");
    assert_op_triggered(&result, "merge", "Merge");
}
