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

use std::sync::Arc;

use bytes::Bytes;
use kvengine::{
    LOCK_CF,
    dfs::{Dfs, FileType, Options},
    table::{ChecksumType, InnerKey, Value, sstable::builder::Builder},
};
use raft::eraftpb::Entry;
use rfstore::store::raft_log_backup::format::{SegmentMeta, SegmentWriter};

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

    /// Persists a lock-CF SST and returns its descriptor for a Region snapshot.
    pub fn lock_table(
        &self,
        file_id: u64,
        key: &[u8],
        lock: &txn_types::Lock,
    ) -> kvenginepb::TableCreate {
        let bytes = Value::encode_buf(0, &[], 1, &lock.to_bytes());
        self.table(file_id, 1, LOCK_CF, key, &bytes)
    }

    /// Persists a committed MVCC version in a WRITE_CF SST at the given level.
    pub fn committed_table(
        &self,
        id: u64,
        level: u32,
        key: &[u8],
        timestamps: std::ops::Range<u64>,
        value: &[u8],
    ) -> kvenginepb::TableCreate {
        let meta = kvengine::UserMeta::new(timestamps.start, timestamps.end).to_array();
        let bytes = Value::encode_buf(0, &meta, timestamps.end, value);
        self.table(id, level, kvengine::WRITE_CF, key, &bytes)
    }

    fn table(
        &self,
        id: u64,
        level: u32,
        cf: usize,
        key: &[u8],
        bytes: &[u8],
    ) -> kvenginepb::TableCreate {
        let mut sst = Builder::new(id, 4096, 0, 0, ChecksumType::Crc32, None);
        if cf == LOCK_CF {
            sst.set_is_lock_cf();
        }
        sst.add(InnerKey::from_outer_key(key), &Value::decode(bytes), None)
            .unwrap();
        let mut data = Vec::new();
        let file = sst.finish(0, &mut data).unwrap();
        self.file(FileType::Sst, file.id, data);
        kvenginepb::TableCreate {
            id: file.id,
            level,
            cf: cf as i32,
            smallest: file.smallest,
            biggest: file.biggest,
            meta_offset: file.meta_offset,
            ..Default::default()
        }
    }

    /// Publishes one Region's committed entries with the production segment
    /// writer.
    pub fn publish_region_logs(
        &mut self,
        meta_id: u64,
        file_id: u64,
        keyspace_id: u32,
        region_id: u64,
        entries: Vec<Entry>,
    ) {
        let mut writer = SegmentWriter::new(rfengine::CompressionType::NoCompression);
        writer.append(region_id, entries).unwrap();
        let (data, mut file) = writer.finish(keyspace_id);
        file.segment_id = file_id;
        self.file(FileType::RaftLogSegment, file_id, data);
        let mut metadata = rfenginepb::RaftLogSegmentMeta::default();
        metadata.segment_refs.push(file);
        self.write_segment(meta_id, metadata);
    }

    /// Publishes segment metadata independently of entry blocks.
    pub fn segment(&mut self, metadata: SegmentMeta) -> u64 {
        self.write_segment(metadata.segment_meta_id, metadata.metadata)
    }

    fn write_segment(&mut self, id: u64, metadata: rfenginepb::RaftLogSegmentMeta) -> u64 {
        let encoded = SegmentMeta::encode(metadata).unwrap();
        self.file(FileType::RaftLogSegmentMeta, id, encoded)
    }
}
