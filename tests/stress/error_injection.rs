// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Deterministic failpoint configuration for stress tests.
//!
//! Failpoints are organized into groups for selective testing:
//! - `kvengine_write`: Write/sync operations in kvengine
//! - `kvengine_read`: Read operations in kvengine
//! - `kvengine_lifecycle`: File delete operations
//! - `s3_metadata`: S3 list/size/tagging operations
//! - `s3_data`: S3 get/put/copy operations
//! - `rfengine_write`: Write operations in rfengine
//!
//! Note: rfengine_read is not included because it only triggers during WAL
//! recovery (restart scenarios), not during normal stress test workloads.

use engine_traits::error_injection::set_failpoint_rate;
use slog_global::info;

/// Failpoint groups with their member failpoints.
pub const FAILPOINT_GROUPS: &[(&str, &[&str])] = &[
    (
        "kvengine_write",
        &[
            "kvengine_sst_write_io_error",
            "kvengine_sst_sync_io_error",
            "kvengine_file_rename_error",
            "kvengine_sync_dir_error",
        ],
    ),
    (
        "kvengine_read",
        &["kvengine_sst_read_io_error", "kvengine_local_read_error"],
    ),
    (
        "kvengine_lifecycle",
        &["kvengine_file_delete_error", "local_file_gc_remove_error"],
    ),
    (
        "s3_metadata",
        &[
            "s3fs_list_objects_error",
            // s3fs_list_folders_error excluded: list_folders() is only called from
            // cse-ctl, not from any engine code path exercised by the stress test.
            "s3fs_get_tagging_error",
            "s3fs_size_error",
        ],
    ),
    (
        "s3_data",
        &[
            "s3fs_get_object_error",
            "s3fs_copy_object_error",
            "s3fs_put_wal_chunks_error",
        ],
    ),
    (
        "rfengine_write",
        &[
            "rfengine_wal_write_io_error",
            "rfengine_async_wal_write_io_error",
            "rfengine_wal_sync_io_error",
            "rfengine_states_write_error",
            "rfengine_rlog_write_error",
            "rfengine_manifest_update_error",
        ],
    ),
];

/// Configure only a single failpoint, disabling all others.
pub fn configure_single_failpoint(name: &str, rate: f64) {
    let mut found = false;
    for &(_group_name, failpoints) in FAILPOINT_GROUPS {
        for &fp_name in failpoints {
            if fp_name == name {
                let _ = fail::cfg(fp_name, "return");
                set_failpoint_rate(fp_name, rate);
                found = true;
            } else {
                set_failpoint_rate(fp_name, 0.0);
            }
        }
    }

    if found {
        info!(
            "Configured single failpoint";
            "name" => name,
            "rate" => rate
        );
    } else {
        panic!("Unknown failpoint: {}", name);
    }
}

/// Configure all failpoints with a uniform error rate (legacy API).
pub fn configure_deterministic_failpoints(error_rate: f64) {
    if error_rate <= 0.0 {
        return;
    }

    for &(_group_name, failpoints) in FAILPOINT_GROUPS {
        for &fp_name in failpoints {
            let _ = fail::cfg(fp_name, "return");
            set_failpoint_rate(fp_name, error_rate);
        }
    }
    info!(
        "Configured failpoints with uniform rate";
        "rate" => error_rate
    );
}
