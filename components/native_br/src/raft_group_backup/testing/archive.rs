// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{collections::HashSet, num::NonZeroUsize, sync::Arc};

use bytes::Bytes;
use futures::{executor::block_on, stream};
use kvengine::dfs::{Dfs, FileType, Options};
use protobuf::Message;
use rfenginepb::{RaftEntrySegment, RaftGroupBackupMeta};
use rfstore::store::raft_group_backup::format;

use crate::raft_group_backup::{
    BACKUP_DIR, StorageStats, collect_backup_references, collect_storage_stats,
};

/// Retains publications in insertion order independently of DFS listing order.
pub struct Archive {
    pub dfs: Arc<dyn Dfs>,
    segments: Vec<RaftEntrySegment>,
    backups: Vec<RaftGroupBackupMeta>,
}

impl Archive {
    /// Accumulates publications on the caller's storage.
    pub fn new(dfs: Arc<dyn Dfs>) -> Self {
        Self {
            dfs,
            segments: Vec::new(),
            backups: Vec::new(),
        }
    }

    /// Stores typed object bytes and returns their physical size.
    pub fn file(&self, kind: FileType, id: u64, data: impl Into<Bytes>) -> u64 {
        let data = data.into();
        let size = data.len() as u64;
        self.dfs
            .get_runtime()
            .block_on(
                self.dfs
                    .create(id, data, Options::default().with_type(kind)),
            )
            .unwrap();
        size
    }

    /// Publishes metadata and retains its insertion order for reference
    /// collection.
    pub fn segment(&mut self, metadata: RaftEntrySegment) -> u64 {
        let size = self.file(
            FileType::RaftLogSegment,
            metadata.segment_id,
            format::encode_segment(metadata.clone()).unwrap(),
        );
        self.segments.push(metadata);
        size
    }

    /// Publishes a manifest selecting the supplied Region histories.
    pub fn backup(&mut self, meta: RaftGroupBackupMeta) {
        let key = format!(
            "{}/{BACKUP_DIR}/{}.meta",
            self.dfs.get_prefix(),
            self.backups.len()
        );
        self.dfs
            .get_runtime()
            .block_on(
                self.dfs
                    .put_object(key.clone(), meta.write_to_bytes().unwrap().into(), key),
            )
            .unwrap();
        self.backups.push(meta);
    }

    /// Collects references from published manifests in the chosen metadata
    /// order.
    pub fn references(&self) -> HashSet<(FileType, u64)> {
        block_on(collect_backup_references(
            &self.backups,
            stream::iter(self.segments.iter().cloned().map(Ok)),
        ))
        .unwrap()
    }

    /// Inventories the physical archive through the production DFS adapter.
    pub fn stats(&self, concurrency: usize) -> StorageStats {
        self.dfs
            .get_runtime()
            .block_on(collect_storage_stats(
                self.dfs.as_ref(),
                NonZeroUsize::new(concurrency).unwrap(),
            ))
            .unwrap()
    }
}
