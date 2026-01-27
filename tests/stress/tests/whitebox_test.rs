// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Whitebox (failpoint) trigger coverage tests.
//!
//! Each test verifies that a specific failpoint triggers at least once
//! during a 10-second whitebox stress test run.

use std::{collections::BTreeMap, path::PathBuf, process::Command};

struct FailpointTestConfig {
    name: &'static str,
    extra_args: &'static str,
}

/// Parse failpoint_hits from test_report.txt content.
fn parse_failpoint_hits(content: &str) -> BTreeMap<String, u64> {
    let mut hits = BTreeMap::new();
    let mut in_failpoint_section = false;

    for line in content.lines() {
        if line.trim_start().starts_with("failpoint_hits:") {
            in_failpoint_section = true;
            continue;
        }
        if in_failpoint_section {
            let trimmed = line.trim_start();
            if let Some(stripped) = trimmed.strip_prefix("- ") {
                if let Some((name, count_str)) = stripped.split_once(": ") {
                    if let Ok(count) = count_str.parse::<u64>() {
                        hits.insert(name.to_string(), count);
                    }
                }
            } else if !trimmed.is_empty() && !trimmed.starts_with('-') {
                break;
            }
        }
    }
    hits
}

fn stress_data_dir() -> PathBuf {
    PathBuf::from("/tmp/stress_test_fp_coverage")
}

fn run_failpoint_test(config: &FailpointTestConfig) {
    let data_dir = stress_data_dir().join(config.name);
    let refstore_path = data_dir.join("refstore");
    let pending_dir = data_dir.join("pending");

    let _ = std::fs::remove_dir_all(&data_dir);

    let args = format!(
        "duration=10 fault_mode=whitebox failpoint_only={} failpoint_rate=0.1 \
         min_whitebox_interval=0 threads=2 flush_one_in=10 \
         data_dir={} refstore_path={} pending_dir={} {}",
        config.name,
        data_dir.display(),
        refstore_path.display(),
        pending_dir.display(),
        config.extra_args
    );

    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let workspace_root = PathBuf::from(manifest_dir).parent().unwrap().to_path_buf();

    eprintln!("Running failpoint test: {} (args: {})", config.name, args);

    let output = Command::new("cargo")
        .args([
            "nextest",
            "run",
            "-p",
            "tests",
            "test_stress",
            "--features",
            "failpoints",
            "--no-capture",
        ])
        .env("STRESS_ARGS", &args)
        .env("FAIL_POINT", "1")
        .current_dir(&workspace_root)
        .output()
        .expect("failed to execute cargo nextest");

    assert!(
        output.status.success(),
        "Stress test failed for failpoint {}: exit status {:?}\nstdout:\n{}\nstderr:\n{}",
        config.name,
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    // worker_report.txt is deleted after control reads it, so read from
    // test_report.txt
    let report_path = data_dir.join("test_report.txt");
    let report_content = std::fs::read_to_string(&report_path).unwrap_or_else(|e| {
        panic!(
            "Failed to read test report for {}: {} (path: {})",
            config.name,
            e,
            report_path.display()
        )
    });

    let hits = parse_failpoint_hits(&report_content);
    let hit_count = hits.get(config.name).copied().unwrap_or(0);

    eprintln!(
        "Failpoint {} hits: {} (all hits: {:?})",
        config.name, hit_count, hits
    );

    assert!(
        hit_count > 0,
        "Failpoint {} was not triggered (hits=0). Report:\n{}",
        config.name,
        report_content
    );

    let _ = std::fs::remove_dir_all(&data_dir);
}

macro_rules! failpoint_test {
    ($test_name:ident, $fp_name:literal) => {
        #[test]
        #[ignore]
        fn $test_name() {
            run_failpoint_test(&FailpointTestConfig {
                name: $fp_name,
                extra_args: "",
            });
        }
    };
    ($test_name:ident, $fp_name:literal, $extra:literal) => {
        #[test]
        #[ignore]
        fn $test_name() {
            run_failpoint_test(&FailpointTestConfig {
                name: $fp_name,
                extra_args: $extra,
            });
        }
    };
}

// kvengine_write group: SST write/sync errors (S3), local cache rename/sync
// errors. Triggers: dfs/s3.rs (put_object_with_options)
failpoint_test!(
    test_fp_kvengine_sst_write_io_error,
    "kvengine_sst_write_io_error"
);
failpoint_test!(
    test_fp_kvengine_sst_sync_io_error,
    "kvengine_sst_sync_io_error"
);
// Triggers: prepare.rs (write_local_file_with_file_path)
failpoint_test!(
    test_fp_kvengine_file_rename_error,
    "kvengine_file_rename_error"
);
failpoint_test!(test_fp_kvengine_sync_dir_error, "kvengine_sync_dir_error");

// kvengine_read group: SST read errors.
// Triggers: dfs/s3.rs (S3Dfs::exist), prepare.rs (read_local_file)
failpoint_test!(
    test_fp_kvengine_sst_read_io_error,
    "kvengine_sst_read_io_error"
);
failpoint_test!(
    test_fp_kvengine_local_read_error,
    "kvengine_local_read_error"
);

// kvengine_lifecycle group: File deletion errors.
// Triggers: dfs/s3.rs (delete_object), dfs/mod.rs (LocalDfs::remove)
// NOTE: Requires DFS GC parameters. Local file GC bypasses DFS layer.
failpoint_test!(
    test_fp_kvengine_file_delete_error,
    "kvengine_file_delete_error",
    "dfs_gc_interval=1 dfs_gc_lifetime=1 dfs_gc_start_time_safe_interval=1"
);
// Triggers: rfstore/src/store/worker/gc.rs (LocalFileGcRunner::remove_file)
failpoint_test!(
    test_fp_local_file_gc_remove_error,
    "local_file_gc_remove_error",
    "local_file_gc_interval=1 local_file_gc_timeout=1"
);

// s3_metadata group: S3 metadata operation errors. Requires DFS GC parameters.
// Triggers: dfs/s3.rs (list_objects_inner, is_removed, size)
failpoint_test!(
    test_fp_s3fs_list_objects_error,
    "s3fs_list_objects_error",
    "dfs_gc_interval=1 dfs_gc_lifetime=1 dfs_gc_start_time_safe_interval=1"
);
failpoint_test!(
    test_fp_s3fs_get_tagging_error,
    "s3fs_get_tagging_error",
    "dfs_gc_interval=1 dfs_gc_lifetime=1 dfs_gc_start_time_safe_interval=1"
);
failpoint_test!(
    test_fp_s3fs_size_error,
    "s3fs_size_error",
    "dfs_gc_interval=1 dfs_gc_lifetime=1 dfs_gc_start_time_safe_interval=1"
);

// s3_data group: S3 data operation errors.
// Triggers: dfs/s3.rs (get_object_to_writer_with_retry, raw_copy_object,
// put_object_with_options)
failpoint_test!(test_fp_s3fs_get_object_error, "s3fs_get_object_error");
// Requires DFS GC to trigger retain_file operations.
failpoint_test!(
    test_fp_s3fs_copy_object_error,
    "s3fs_copy_object_error",
    "dfs_gc_interval=1 dfs_gc_lifetime=1 dfs_gc_start_time_safe_interval=1"
);
failpoint_test!(
    test_fp_s3fs_put_wal_chunks_error,
    "s3fs_put_wal_chunks_error"
);

// rfengine_write group: Raft engine write errors.
// Triggers: rfengine/src/wal.rs, dfs_worker.rs, states.rs, rlog.rs, manifest.rs
failpoint_test!(
    test_fp_rfengine_wal_write_io_error,
    "rfengine_wal_write_io_error"
);
// Requires should_chunk() to return true (buf exceeds
// wal_chunk_target_file_size).
failpoint_test!(
    test_fp_rfengine_wal_sync_io_error,
    "rfengine_wal_sync_io_error"
);
failpoint_test!(
    test_fp_rfengine_states_write_error,
    "rfengine_states_write_error"
);
failpoint_test!(
    test_fp_rfengine_rlog_write_error,
    "rfengine_rlog_write_error"
);
failpoint_test!(
    test_fp_rfengine_manifest_update_error,
    "rfengine_manifest_update_error"
);

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn test_parse_failpoint_hits_basic() {
        let content = r#"
stress_test_report
summary:
  - duration_s: 10
failpoint_hits: (total=42)
  - kvengine_sst_write_io_error: 15
  - kvengine_sst_sync_io_error: 27
run_config:
  - threads: 2
"#;
        let hits = parse_failpoint_hits(content);
        assert_eq!(hits.get("kvengine_sst_write_io_error"), Some(&15));
        assert_eq!(hits.get("kvengine_sst_sync_io_error"), Some(&27));
        assert_eq!(hits.len(), 2);
    }

    #[test]
    fn test_parse_failpoint_hits_empty() {
        let content = r#"
stress_test_report
summary:
  - duration_s: 10
run_config:
  - threads: 2
"#;
        let hits = parse_failpoint_hits(content);
        assert!(hits.is_empty());
    }

    #[test]
    fn test_parse_failpoint_hits_single() {
        let content = r#"
failpoint_hits: (total=5)
  - my_failpoint: 5
"#;
        let hits = parse_failpoint_hits(content);
        assert_eq!(hits.get("my_failpoint"), Some(&5));
        assert_eq!(hits.len(), 1);
    }
}
