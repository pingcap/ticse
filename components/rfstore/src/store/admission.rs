// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

/// Store-level capacity admission consulted before accepting a transferred
/// leader.
pub trait LeaderTransferAdmission: Send + Sync {
    /// Returns a stable rejection reason when the store should not receive a
    /// leader.
    fn reject_reason(&self) -> Option<&'static str>;
}

/// Admission source used by standalone rfstore users and tests.
#[derive(Clone, Default)]
pub struct AllowLeaderTransfer;

impl LeaderTransferAdmission for AllowLeaderTransfer {
    fn reject_reason(&self) -> Option<&'static str> {
        None
    }
}

pub type LeaderTransferAdmissionRef = Arc<dyn LeaderTransferAdmission>;
