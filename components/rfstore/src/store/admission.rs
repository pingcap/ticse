// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

/// Store-level admission consulted before accepting a transferred leader.
pub trait LeaderTransferAdmission: Send + Sync {
    /// Checks an otherwise valid pre-transfer attempt. Returning `None` may
    /// consume a Store-wide incoming allowance; do not call this for
    /// diagnostics or recheck it while acknowledging the same transfer's
    /// persistence fence. A successful check does not guarantee that Raft
    /// completes the transfer.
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

/// Shared Store-level admission used by all Region workers.
pub type LeaderTransferAdmissionRef = Arc<dyn LeaderTransferAdmission>;
