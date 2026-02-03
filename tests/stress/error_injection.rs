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

/// Per-group error rates for failpoint injection.
#[derive(Debug, Clone)]
pub struct FailpointGroupRates {
    pub kvengine_write: f64,
    pub kvengine_read: f64,
    pub kvengine_lifecycle: f64,
    pub s3_metadata: f64,
    pub s3_data: f64,
    pub rfengine_write: f64,
}

impl Default for FailpointGroupRates {
    fn default() -> Self {
        Self {
            kvengine_write: 0.0,
            kvengine_read: 0.0,
            kvengine_lifecycle: 0.0,
            s3_metadata: 0.0,
            s3_data: 0.0,
            rfengine_write: 0.0,
        }
    }
}

impl FailpointGroupRates {
    /// Create rates with all groups set to the same value.
    pub fn all(rate: f64) -> Self {
        Self {
            kvengine_write: rate,
            kvengine_read: rate,
            kvengine_lifecycle: rate,
            s3_metadata: rate,
            s3_data: rate,
            rfengine_write: rate,
        }
    }

    /// Get rate for a specific group by name.
    pub fn get(&self, group: &str) -> f64 {
        match group {
            "kvengine_write" => self.kvengine_write,
            "kvengine_read" => self.kvengine_read,
            "kvengine_lifecycle" => self.kvengine_lifecycle,
            "s3_metadata" => self.s3_metadata,
            "s3_data" => self.s3_data,
            "rfengine_write" => self.rfengine_write,
            _ => 0.0,
        }
    }

    /// Set rate for a specific group by name.
    pub fn set(&mut self, group: &str, rate: f64) {
        match group {
            "kvengine_write" => self.kvengine_write = rate,
            "kvengine_read" => self.kvengine_read = rate,
            "kvengine_lifecycle" => self.kvengine_lifecycle = rate,
            "s3_metadata" => self.s3_metadata = rate,
            "s3_data" => self.s3_data = rate,
            "rfengine_write" => self.rfengine_write = rate,
            _ => {}
        }
    }

    /// Validate that all group rates are in [0.0, 1.0] and not NaN.
    pub fn validate(&self) -> anyhow::Result<()> {
        let groups: [(&str, f64); 6] = [
            ("kvengine_write", self.kvengine_write),
            ("kvengine_read", self.kvengine_read),
            ("kvengine_lifecycle", self.kvengine_lifecycle),
            ("s3_metadata", self.s3_metadata),
            ("s3_data", self.s3_data),
            ("rfengine_write", self.rfengine_write),
        ];
        for (name, rate) in &groups {
            if *rate < 0.0 || *rate > 1.0 || rate.is_nan() {
                anyhow::bail!(
                    "failpoint group rate '{}' must be between 0.0 and 1.0, got {}",
                    name,
                    rate
                );
            }
        }
        Ok(())
    }

    /// Check if any group has non-zero rate.
    pub fn any_enabled(&self) -> bool {
        self.kvengine_write > 0.0
            || self.kvengine_read > 0.0
            || self.kvengine_lifecycle > 0.0
            || self.s3_metadata > 0.0
            || self.s3_data > 0.0
            || self.rfengine_write > 0.0
    }

    /// Get list of enabled group names.
    pub fn enabled_groups(&self) -> Vec<&'static str> {
        let mut groups = Vec::new();
        if self.kvengine_write > 0.0 {
            groups.push("kvengine_write");
        }
        if self.kvengine_read > 0.0 {
            groups.push("kvengine_read");
        }
        if self.kvengine_lifecycle > 0.0 {
            groups.push("kvengine_lifecycle");
        }
        if self.s3_metadata > 0.0 {
            groups.push("s3_metadata");
        }
        if self.s3_data > 0.0 {
            groups.push("s3_data");
        }
        if self.rfengine_write > 0.0 {
            groups.push("rfengine_write");
        }
        groups
    }
}

/// Configure failpoints with per-group rates.
///
/// Failpoints in enabled groups are configured with their group's rate.
/// Failpoints in disabled groups are explicitly set to rate 0 to prevent
/// them from triggering via the thread default rate.
pub fn configure_failpoints_with_group_rates(rates: &FailpointGroupRates) {
    if !rates.any_enabled() {
        return;
    }

    let mut configured_count = 0;

    for &(group_name, failpoints) in FAILPOINT_GROUPS {
        let rate = rates.get(group_name);

        for &fp_name in failpoints {
            if rate > 0.0 {
                let _ = fail::cfg(fp_name, "return");
                set_failpoint_rate(fp_name, rate);
                configured_count += 1;
            } else {
                // Explicitly disable failpoints in disabled groups.
                set_failpoint_rate(fp_name, 0.0);
            }
        }
    }

    info!(
        "Configured failpoints with group rates";
        "enabled_groups" => %format!("{:?}", rates.enabled_groups()),
        "configured_count" => configured_count
    );
}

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

    configure_failpoints_with_group_rates(&FailpointGroupRates::all(error_rate));
}
