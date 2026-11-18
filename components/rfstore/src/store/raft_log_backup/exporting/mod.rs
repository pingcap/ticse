// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Export runtime for Raft-log backups.

mod requests;
mod state;
pub(crate) mod worker;

pub use requests::{
    BackupRange, BackupResults, FlushResults, collect_raft_log_backup_region_states,
};
pub(crate) use state::RegenerateSnapshotGauge;
pub use state::{RaftLogBackupRegionState, is_export_enabled, new_initial_snapshot};

type FileDependencyKey = (u32, u64);
