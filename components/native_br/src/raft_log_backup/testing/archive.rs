// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::sync::Arc;

use bytes::Bytes;
use kvengine::dfs::{Dfs, FileType, Options};
use rfstore::store::raft_log_backup::format::SegmentMeta;

/// Publishes physical archive objects for reader tests.
pub struct Archive {
    pub dfs: Arc<dyn Dfs>,
}

impl Archive {
    /// Writes publications on the caller's storage.
    pub fn new(dfs: Arc<dyn Dfs>) -> Self {
        Self { dfs }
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

    /// Publishes segment metadata independently of entry blocks.
    pub fn segment(&mut self, metadata: SegmentMeta) -> u64 {
        self.file(
            FileType::RaftLogSegmentMeta,
            metadata.segment_meta_id,
            SegmentMeta::encode(metadata.metadata).unwrap(),
        )
    }
}
