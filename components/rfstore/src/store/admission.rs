// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

/// Store-level admission consulted before accepting a transferred leader.
pub trait LeaderTransferAdmission: Send + Sync {
    /// Checks an otherwise valid pre-transfer attempt. Returning `None` may
    /// consume a Store-wide probe allowance; do not call this for diagnostics
    /// or recheck it while acknowledging the same transfer's persistence fence.
    /// A successful check does not guarantee that Raft completes the transfer.
    /// `context` carries the source's optional load hint from `source_load`.
    fn reject_reason(&self, context: &[u8]) -> Option<&'static str>;

    /// Encodes recent source load for an ordinary pre-transfer request.
    /// Empty context identifies a source without load statistics.
    fn source_load(&self, _region_id: u64) -> Vec<u8> {
        Vec::new()
    }
}

/// Admission source used by standalone rfstore users and tests.
#[derive(Clone, Default)]
pub struct AllowLeaderTransfer;

impl LeaderTransferAdmission for AllowLeaderTransfer {
    fn reject_reason(&self, _context: &[u8]) -> Option<&'static str> {
        None
    }
}

/// Shared Store-level admission used by all Region workers.
pub type LeaderTransferAdmissionRef = Arc<dyn LeaderTransferAdmission>;
