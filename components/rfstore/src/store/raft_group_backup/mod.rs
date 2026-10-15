// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Backups assembled from independent Raft-group snapshots and committed logs.

pub mod exporting;
pub mod format;
pub mod replay;

#[cfg(test)]
fn test_entry(index: u64, term: u64, data: &[u8]) -> raft_proto::eraftpb::Entry {
    raft_proto::eraftpb::Entry {
        index,
        term,
        data: data.to_vec().into(),
        ..Default::default()
    }
}
