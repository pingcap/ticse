// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Deterministic failpoint configuration for stress tests.
//!
//! This list is intentionally flat (no groups). It excludes S3 failpoints for
//! the first whitebox pass and focuses on non-S3 engine paths.

use engine_traits::error_injection::set_failpoint_rate;
use slog_global::info;

/// Flat list of supported failpoints (non-S3).
pub const FAILPOINTS: &[&str] = &[
    // kvengine flush/compaction
    "kvengine_flush_normal",
    "kvengine_flush_build_error",
    "kvengine_compact",
    "kvengine_l0_compaction_error",
    // rfstore local file GC
    "local_file_gc_remove_error",
];

/// Failpoints that are explicitly disabled for the first whitebox pass.
/// These currently cause fatal errors without additional source handling.
const BLOCKED_FAILPOINTS: &[&str] = &[
    // kvengine lifecycle
    "kvengine_file_delete_error",
    "kvengine_sst_read_io_error",
    "kvengine_local_read_error",
    "kvengine_file_rename_error",
    "kvengine_sync_dir_error",
    // kvengine write/sync (no hits under current workload; revisit later)
    "kvengine_sst_write_io_error",
    "kvengine_sst_sync_io_error",
];

fn disable_failpoints(names: &[&str]) {
    for &fp_name in names {
        let _ = fail::cfg(fp_name, "off");
        set_failpoint_rate(fp_name, 0.0);
    }
}

/// Configure only a single failpoint, disabling all others.
pub fn configure_single_failpoint(name: &str, rate: f64) {
    let mut found = false;
    disable_failpoints(BLOCKED_FAILPOINTS);
    for &fp_name in FAILPOINTS {
        if fp_name == name {
            let _ = fail::cfg(fp_name, "return");
            set_failpoint_rate(fp_name, rate);
            found = true;
        } else {
            let _ = fail::cfg(fp_name, "off");
            set_failpoint_rate(fp_name, 0.0);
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

    disable_failpoints(BLOCKED_FAILPOINTS);
    for &fp_name in FAILPOINTS {
        let _ = fail::cfg(fp_name, "return");
        set_failpoint_rate(fp_name, error_rate);
    }
    info!(
        "Configured failpoints with uniform rate";
        "rate" => error_rate
    );
}
