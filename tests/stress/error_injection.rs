// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Per-thread error injection for stress testing.
//!
//! ## Overview
//!
//! Uses thread-local RNG to decide which failpoint to inject per operation.
//! Before each operation, `maybe_inject()` probabilistically selects a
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

use std::cell::RefCell;

use rand::{rngs::StdRng, Rng, SeedableRng};
use slog_global::info;

thread_local! {
    static ERROR_INJECTOR: RefCell<Option<ErrorInjector>> = RefCell::new(None);
}

/// Per-thread error injection state.
struct ErrorInjector {
    rng: StdRng,
    error_rate: f64,
    failpoints: Vec<&'static str>,
}

impl ErrorInjector {
    fn new(seed: u64, error_rate: f64) -> Self {
        Self {
            rng: StdRng::seed_from_u64(seed),
            error_rate,
            failpoints: FAILPOINTS.to_vec(),
        }
    }

    fn should_inject(&mut self) -> Option<&'static str> {
        if self.rng.gen::<f64>() >= self.error_rate {
            return None;
        }
        let idx = self.rng.gen_range(0..self.failpoints.len());
        Some(self.failpoints[idx])
    }
}

/// List of all failpoints to inject.
const FAILPOINTS: &[&str] = &[
    // kvengine
    "kvengine_sst_write_io_error",
    "kvengine_sst_sync_io_error",
    "kvengine_file_rename_error",
    "kvengine_file_delete_error",
    "kvengine_sst_read_io_error",
    // rfengine
    "rfengine_states_write_error",
    "rfengine_rlog_write_error",
    "rfengine_manifest_update_error",
    "rfengine_wal_read_io_error",
];

/// Initialize error injection context for current thread.
pub fn init_error_context(seed: u64, error_rate: f64) {
    ERROR_INJECTOR.with(|inj| {
        *inj.borrow_mut() = Some(ErrorInjector::new(seed, error_rate));
    });
}

/// Check if should inject error and return failpoint name.
pub fn maybe_inject() -> Option<&'static str> {
    ERROR_INJECTOR.with(|inj| inj.borrow_mut().as_mut().and_then(|i| i.should_inject()))
}

/// Enable failpoint to trigger on next hit.
pub fn enable_failpoint(name: &str) {
    info!("Enabling failpoint"; "name" => name);
    let _ = fail::cfg(name, "return");
}

/// Disable failpoint.
pub fn disable_failpoint(name: &str) {
    fail::remove(name);
}

/// Configure all failpoints with probability-based triggering.
///
/// This is suitable for async code paths where the failpoint trigger and
/// actual execution happen at different times (e.g., background
/// flush/compaction). Instead of enabling/disabling per-operation, we configure
/// all failpoints at test start with a probability of triggering.
pub fn configure_probabilistic_failpoints(error_rate: f64) {
    // Convert rate to percentage (e.g., 0.05 -> "5%")
    let pct = (error_rate * 100.0).round() as u32;
    if pct == 0 {
        return;
    }
    let action = format!("{}%return", pct);
    info!("Configuring probabilistic failpoints"; "rate" => %error_rate, "action" => &action);

    for &fp_name in FAILPOINTS {
        let _ = fail::cfg(fp_name, &action);
        info!("Configured failpoint"; "name" => fp_name, "action" => &action);
    }
}

/// Clean up all failpoint configurations.
pub fn cleanup_all_failpoints() {
    for &fp_name in FAILPOINTS {
        fail::remove(fp_name);
    }
}
