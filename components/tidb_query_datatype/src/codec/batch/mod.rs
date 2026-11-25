// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

mod lazy_column;
mod lazy_column_vec;

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use lazy_static::lazy_static;
use tikv_alloc::{CopRequestMemoryCategory, MemoryTracker};

pub use self::{lazy_column::LazyBatchColumn, lazy_column_vec::LazyBatchColumnVec};

lazy_static! {
    /// Current estimated heap capacity held by tracked scan batch columns.
    pub static ref COPR_SCAN_BATCH_MEMORY: Arc<MemoryTracker> =
        Arc::new(MemoryTracker::new_for_cop_category(CopRequestMemoryCategory::ScanBatch));
    /// Current estimated heap capacity held by covered simple aggregation state.
    pub static ref COPR_SIMPLE_AGGR_STATE_MEMORY: Arc<MemoryTracker> = Arc::new(
        MemoryTracker::new_for_cop_category(CopRequestMemoryCategory::SimpleAggrState)
    );
    /// Current estimated heap capacity held by coprocessor output buffers.
    pub static ref COPR_OUTPUT_MEMORY: Arc<MemoryTracker> =
        Arc::new(MemoryTracker::new_for_cop_category(CopRequestMemoryCategory::Output));
    /// Current estimated heap capacity held by coprocessor input payloads.
    pub static ref COPR_INPUT_MEMORY: Arc<MemoryTracker> =
        Arc::new(MemoryTracker::new_for_cop_category(CopRequestMemoryCategory::Input));
}

/// Number of scans that encountered a column type not yet included in the
/// capacity estimate.
pub static COPR_MEMORY_UNSUPPORTED_COLUMNS: AtomicU64 = AtomicU64::new(0);
static COPR_MEMORY_TRACKING_ENABLED: AtomicBool = AtomicBool::new(true);

pub fn set_copr_memory_tracking_enabled(enabled: bool) {
    COPR_MEMORY_TRACKING_ENABLED.store(enabled, Ordering::Relaxed);
}

pub fn copr_memory_tracking_enabled() -> bool {
    COPR_MEMORY_TRACKING_ENABLED.load(Ordering::Relaxed)
}
