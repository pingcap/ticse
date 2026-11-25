// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Backup orchestration and restoration from Raft-group snapshots and committed
//! logs.

use rfstore::store::raft_log_backup::keyspace_region_range;

mod client;
mod manifest;
mod replay;
mod restore;
mod source;
mod stats;
#[cfg(test)]
mod testing;

pub use client::{RaftLogBackupClient, RaftLogBackupClientConfig};
pub(crate) use manifest::ResolvedBackupMeta;
pub use manifest::{BackupManifestInfo, find_backup_for_pitr, load_backup_meta};
pub(crate) use replay::Replay;
pub use restore::{RestoreContext, restore_keyspace};
pub use rfstore::store::raft_log_backup::format::SegmentMeta;
pub use source::BackupStorageExt;
pub use stats::{StorageStats, collect_backup_references, collect_storage_stats};

pub(crate) const BACKUP_DIR: &str = "raft_log_backup";
pub(super) const SHARD_META_ENGINE_ID: u64 = 0;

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
