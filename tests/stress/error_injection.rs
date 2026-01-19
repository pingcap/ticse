// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Deterministic failpoint configuration for stress tests.
//!
//! The stress worker configures failpoints to always return, and engine-layer
//! deterministic gating decides when to trigger them per thread.

use slog_global::info;

/// List of all failpoints to inject.
const FAILPOINTS: &[&str] = &[
    // kvengine
    "kvengine_sst_write_io_error",
    "kvengine_sst_sync_io_error",
    "kvengine_file_rename_error",
    "kvengine_file_delete_error",
    "kvengine_sst_read_io_error",
    // rfengine
    "rfengine_wal_write_io_error",
    "rfengine_wal_sync_io_error",
    "rfengine_states_write_error",
    "rfengine_rlog_write_error",
    "rfengine_manifest_update_error",
    "rfengine_wal_read_io_error",
];

/// Configure all failpoints for deterministic, per-thread injection.
pub fn configure_deterministic_failpoints(error_rate: f64) {
    if error_rate <= 0.0 {
        return;
    }

    for &fp_name in FAILPOINTS {
        let _ = fail::cfg(fp_name, "return");
    }

    info!(
        "Configured deterministic failpoints";
        "rate" => %error_rate,
        "count" => FAILPOINTS.len()
    );
}

/// Clean up all failpoint configurations.
pub fn cleanup_all_failpoints() {
    for &fp_name in FAILPOINTS {
        fail::remove(fp_name);
    }
}
