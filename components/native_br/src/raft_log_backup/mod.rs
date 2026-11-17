// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Backup orchestration and restoration from Raft-group snapshots and committed
//! logs.

use api_version::ApiV2;
use bytes::Bytes;
use txn_types::Key;

mod client;
mod manifest;
mod replay;
mod replay_engine;
mod restore;
mod source;
mod stats;
#[cfg(test)]
mod testing;

pub use client::{RaftLogBackupClient, RaftLogBackupClientConfig};
pub(crate) use manifest::backup_name;
pub use manifest::load_backup_meta;
pub use replay::{RegionProgress, ReplaySession};
pub use restore::{RestoreContext, restore_keyspace};
pub use rfstore::store::raft_log_backup::format::SegmentMeta;
pub use source::{BackupStorageExt, BlockRead, SegmentDownloader};
pub use stats::{StorageStats, collect_backup_references, collect_storage_stats};

pub(crate) const BACKUP_DIR: &str = "raft_log_backup";
pub(super) const SHARD_META_ENGINE_ID: u64 = 0;

/// Returns encoded Region boundaries, preserving PD's unbounded sentinel.
fn keyspace_region_range(keyspace_id: u32) -> (Bytes, Bytes) {
    let (start_key, end_key) = ApiV2::get_keyspace_range_by_id(keyspace_id);
    let encode_bound = |key: &[u8]| {
        Key::from_raw_maybe_unbounded(key)
            .map(|key| Bytes::from(key.into_encoded()))
            .unwrap_or_default()
    };
    (encode_bound(&start_key), encode_bound(&end_key))
}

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

/// Retains DFS failure classification across the shared archive reader's boxed
/// error boundary; decoder failures keep their original cause and context.
pub(super) fn archive_read_error(
    context: String,
    source: Box<dyn std::error::Error + Send + Sync>,
) -> crate::error::Error {
    match source.downcast::<kvengine::dfs::Error>() {
        Ok(error) => (*error).into(),
        Err(source) => crate::error::RaftLogBackupError::Decode { context, source }.into(),
    }
}
