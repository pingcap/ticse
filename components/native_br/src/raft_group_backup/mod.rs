// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Backup orchestration and restoration from Raft-group snapshots and committed
//! logs.

use kvengine::dfs::FileType;

use crate::error::{RaftGroupBackupError, Result};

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
pub use restore::{RestoreContext, restore_keyspace_from_committed_log};
pub use source::{ReplayBatch, SegmentDownloader};
pub use stats::{StorageStats, collect_committed_log_storage_stats};

pub(crate) const COMMITTED_LOG_BACKUP_DIR: &str = "committed_log_backup";
pub(super) const COMMITTED_LOG_SHARD_META_ENGINE_ID: u64 = 0;

/// Extracts the errors produced by archive decoders. The full rfstore error
/// includes peer messages that are not Sync, while these sources are safe to
/// share through native BR's SharedError.
fn decode_error_source(error: rfstore::Error) -> Box<dyn std::error::Error + Send + Sync> {
    match error {
        rfstore::Error::Protobuf(source) => Box::new(source),
        rfstore::Error::Other(source) => source,
        _ => unreachable!("archive decoders only return protobuf and format errors: {error}"),
    }
}

fn segment_id_from_object_key(key: &str) -> Result<u64> {
    let invalid_key =
        || RaftGroupBackupError::InvalidArchive(format!("invalid segment object key {key}"));
    let name = key
        .rsplit('/')
        .next()
        .and_then(|name| name.strip_suffix(&format!(".{}", FileType::RaftLogSegment.suffix())))
        .ok_or_else(invalid_key)?;
    if name.len() != 16 {
        return Err(invalid_key().into());
    }
    Ok(u64::from_str_radix(name, 16).map_err(|_| invalid_key())?)
}
