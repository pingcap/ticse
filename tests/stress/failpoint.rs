// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Seed-based reproducible failpoint injection for stress testing.
//!
//! ## Implementation Approach
//!
//! Uses test-layer control with seeded RNG to decide when to inject faults.
//! Before each operation, FailpointScheduler probabilistically selects a
//! failpoint to enable. After the operation, the failpoint is disabled.
//!
//! ## Reproducibility Scope
//!
//! **Controlled by seed (deterministic)**:
//! - Workload generation (key selection, operation types)
//! - Background operation triggers (ingest/flush/compaction from workload)
//! - Failpoint injection decisions (which failpoint, when)
//!
//! **NOT controlled by seed (best-effort)**:
//! - Failpoint injection in auto-compaction/auto-flush threads
//! - Thread scheduling (OS-level)
//! - Network latency
//! - GC timing
//!
//! ## Comparison with RocksDB db_stress
//!
//! RocksDB uses engine-layer control (thread-local RNG at FileSystem wrapper)
//! to cover all IO operations including auto-compaction. To achieve this in
//! CSE, we would need to insert probability checks directly at fail_point!
//! call sites in kvengine/rfengine. Current test-layer approach is simpler
//! but only covers manually triggered operations.

use rand::{rngs::StdRng, Rng, SeedableRng};

/// Returns all failpoints (kvengine + rfengine).
fn all_failpoints() -> Vec<&'static str> {
    vec![
        // kvengine (5)
        "kvengine_sst_write_io_error",
        "kvengine_sst_sync_io_error",
        "kvengine_file_rename_error",
        "kvengine_file_delete_error",
        "kvengine_sst_read_io_error",
        // rfengine (6)
        "rfengine_wal_write_io_error",
        "rfengine_wal_sync_io_error",
        "rfengine_states_write_error",
        "rfengine_rlog_write_error",
        "rfengine_manifest_update_error",
        "rfengine_wal_read_io_error",
    ]
}

/// Schedules failpoint injection using seeded RNG for deterministic replay.
pub struct FailpointScheduler {
    rng: StdRng,
    error_rate: f64,
    failpoints: Vec<&'static str>,
}

impl FailpointScheduler {
    /// Create scheduler with seed and error rate.
    ///
    /// seed: Base seed (shared across test run)
    /// error_rate: Probability of injection per operation (e.g., 0.001)
    pub fn new(seed: u64, error_rate: f64) -> Self {
        let rng = StdRng::seed_from_u64(seed);
        Self {
            rng,
            error_rate,
            failpoints: all_failpoints(),
        }
    }

    /// Decide which failpoint to inject this operation (if any).
    ///
    /// Returns None if no injection, Some(failpoint_name) if should inject.
    pub fn next(&mut self) -> Option<&'static str> {
        if self.rng.gen::<f64>() >= self.error_rate {
            return None;
        }

        let idx = self.rng.gen_range(0..self.failpoints.len());
        Some(self.failpoints[idx])
    }
}

/// Enable failpoint to trigger on next hit.
pub fn enable_failpoint(name: &str) {
    fail::cfg(name, "return").unwrap();
}

/// Disable failpoint.
pub fn disable_failpoint(name: &str) {
    fail::remove(name);
}

/// Clean up all failpoint configurations.
///
/// Call this at worker shutdown (optional, process exit cleans up anyway).
pub fn cleanup_failpoints() {
    let failpoints = all_failpoints();
    for &fp_name in &failpoints {
        fail::remove(fp_name);
    }
}

/// Check if error is injected by failpoint.
pub fn is_injected_error(e: &anyhow::Error) -> bool {
    let msg = e.to_string();
    msg.contains("injected") || msg.contains("failpoint") || msg.contains("IO error")
}
