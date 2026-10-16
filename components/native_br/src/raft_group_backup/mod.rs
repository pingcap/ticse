// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Backup orchestration and restoration from Raft-group snapshots and committed
//! logs.

use kvengine::dfs::FileType;

use crate::error::{Error, Result};

mod client;
mod manifest;
mod replay;
mod restore;
mod segment_trace;
mod source;
mod stats;

pub(crate) use client::backup;
pub use client::set_export_enabled;
pub(crate) use manifest::backup_name;
pub use manifest::load_committed_log_backup_meta;
pub use replay::{BatchId, RegionProgress, ReplaySession};
pub use restore::{CommittedLogRestoreContext, restore_keyspace_from_committed_log};
pub use source::{ReplayBatch, SegmentDownloader};
pub use stats::{CommittedLogStorageStats, collect_committed_log_storage_stats};

pub(crate) const COMMITTED_LOG_BACKUP_DIR: &str = "committed_log_backup";
pub(super) const COMMITTED_LOG_SHARD_META_ENGINE_ID: u64 = 0;

fn committed_log_error(message: impl Into<String>) -> Error {
    // TODO: 全部使用 BackupError 是极其糟糕的做法。应该使用单独的结构化
    // Error，审视并移除不可能触发的错误。
    Error::BackupError(format!("committed raft log archive: {}", message.into()))
}

fn segment_id_from_object_key(key: &str) -> Result<u64> {
    let name = key
        .rsplit('/')
        .next()
        .and_then(|name| name.strip_suffix(&format!(".{}", FileType::RaftLogSegment.suffix())))
        .ok_or_else(|| committed_log_error(format!("invalid segment object key {key}")))?;
    if name.len() != 16 {
        return Err(committed_log_error(format!(
            "invalid segment object key {key}"
        )));
    }
    u64::from_str_radix(name, 16)
        .map_err(|_| committed_log_error(format!("invalid segment object key {key}")))
}
