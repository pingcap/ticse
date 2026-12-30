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

//! Immutable raft-log backup metadata and independently compressed Region
//! blocks.

use std::{borrow::Cow, convert::TryFrom};

use bytes::Bytes;
use kvengine::dfs::{Dfs, FileType, Options};
use protobuf::{Message, ProtobufEnum};
use raft_proto::eraftpb::{self, Entry};
use rfenginepb::{
    InitialSnapshot, InitialSnapshotRef, RaftEntryRecord, RaftLogSegmentBlock,
    RaftLogSegmentBlockRef, RaftLogSegmentBlockRefEntryType as BlockEntryType, RaftLogSegmentMeta,
    RaftLogSegmentRef,
};
use tikv_util::{box_err, errors::BoxError};

use crate::store::peer::needs_preprocess;

type Result<T> = std::result::Result<T, BoxError>;

const RAFT_LOG_SEGMENT_VERSION: u32 = 1;
/// Object prefix for immutable Raft log segment metadata.
pub const RAFT_LOG_SEGMENT_META_OBJECT_PREFIX: &str = "raft_log/segment_meta/";
/// Object prefix for committed Raft log segments.
pub const RAFT_LOG_SEGMENT_OBJECT_PREFIX: &str = "raft_log/segments/";

/// A segment envelope with the identity and physical size supplied by its read.
#[derive(Clone, Debug)]
pub struct SegmentMeta {
    /// DFS object ID used to read the envelope.
    pub segment_meta_id: u64,
    /// Number of bytes read before decoding.
    pub size: usize,
    /// Decoded Protobuf envelope.
    pub metadata: RaftLogSegmentMeta,
}

impl SegmentMeta {
    /// Serializes segment metadata with its format version.
    pub fn encode(mut metadata: RaftLogSegmentMeta) -> Result<Bytes> {
        metadata.version = RAFT_LOG_SEGMENT_VERSION;
        Ok(metadata.write_to_bytes()?.into())
    }

    /// Decodes an envelope, retaining its external object ID and physical size.
    pub fn decode(segment_meta_id: u64, data: &[u8]) -> Result<Self> {
        let metadata: RaftLogSegmentMeta = protobuf::parse_from_bytes(data)?;
        if metadata.version != RAFT_LOG_SEGMENT_VERSION {
            return Err(box_err!(
                "unsupported raft log segment metadata version {}",
                metadata.version
            ));
        }
        Ok(Self {
            segment_meta_id,
            size: data.len(),
            metadata,
        })
    }

    /// Reads one immutable metadata object through DFS.
    pub async fn read<D: Dfs + ?Sized>(dfs: &D, id: u64) -> Result<Self> {
        let data = dfs
            .read_file(
                id,
                Options::default().with_type(FileType::RaftLogSegmentMeta),
            )
            .await?;
        Self::decode(id, &data)
    }

    /// Resolves a snapshot reference against this segment before replay.
    pub fn resolve_snapshot(&self, snapshot: &InitialSnapshotRef) -> Result<&InitialSnapshot> {
        // A malformed reference must not select the same ordinal in another segment.
        if snapshot.segment_meta_id != self.segment_meta_id {
            return Err(box_err!(
                "invalid snapshot reference for segment {}",
                self.segment_meta_id
            ));
        }
        // Corrupt archive references can contain an overflowing or out-of-range
        // ordinal.
        let Some(selected) = usize::try_from(snapshot.ordinal)
            .ok()
            .and_then(|index| self.metadata.initial_snapshots.get(index))
            .filter(|selected| !selected.snapshot_data.is_empty())
        else {
            return Err(box_err!(
                "invalid snapshot reference {}:{}",
                snapshot.segment_meta_id,
                snapshot.ordinal
            ));
        };
        // A corrupt ordinal can select another snapshot of the same Region.
        if selected.index != snapshot.index {
            return Err(box_err!(
                "snapshot reference {}:{} expects Raft index {}, found {}",
                snapshot.segment_meta_id,
                snapshot.ordinal,
                snapshot.index,
                selected.index
            ));
        }
        Ok(selected)
    }
}

/// Builds a data file and its block directory with one compression setting.
pub struct SegmentWriter {
    compression_type: rfengine::CompressionType,
    data: Vec<u8>,
    blocks: Vec<RaftLogSegmentBlockRef>,
    preprocess_data: Vec<u8>,
}

impl SegmentWriter {
    /// Creates an empty segment with the supplied compression type.
    pub fn new(compression_type: rfengine::CompressionType) -> Self {
        Self {
            compression_type,
            data: Vec::new(),
            blocks: Vec::new(),
            preprocess_data: Vec::new(),
        }
    }

    fn encode_block(
        &mut self,
        region_id: u64,
        entries: Vec<Entry>,
        entry_type: BlockEntryType,
    ) -> Result<RaftLogSegmentBlockRef> {
        let first_index = entries.first().map_or(0, |entry| entry.index);
        let last_index = entries.last().map_or(0, |entry| entry.index);
        let data = if entry_type == BlockEntryType::Preprocess {
            &mut self.preprocess_data
        } else {
            &mut self.data
        };
        let start = data.len();
        if !entries.is_empty() {
            let block = RaftLogSegmentBlock {
                version: RAFT_LOG_SEGMENT_VERSION,
                entries: entries
                    .into_iter()
                    .map(|entry| record_entry(region_id, entry))
                    .collect(),
                ..Default::default()
            };
            let encoded = block.write_to_bytes()?;
            match self.compression_type {
                rfengine::CompressionType::NoCompression => data.extend_from_slice(&encoded),
                rfengine::CompressionType::Lz4Compression => {
                    rfengine::compress_lz4(&encoded, data)?;
                }
            }
        }
        Ok(RaftLogSegmentBlockRef {
            region_id,
            first_index,
            last_index,
            entry_type,
            first_payload_index: first_index,
            last_payload_index: last_index,
            compressed_offset: start as u64,
            compressed_length: (data.len() - start) as u64,
            checksum: crc32c::crc32c(&data[start..]),
            ..Default::default()
        })
    }

    /// Splits a contiguous publication into independently addressable classes.
    /// Both descriptors retain the full range so missing publications can still
    /// be detected without reading ordinary entries during preprocessing.
    pub fn append(&mut self, region_id: u64, entries: Vec<Entry>) -> Result<()> {
        let Some(first) = entries.first() else {
            return Ok(());
        };
        let first_index = first.index;
        let last_index = entries.last().unwrap().index;
        if entries
            .windows(2)
            .any(|pair| pair[0].index.checked_add(1) != Some(pair[1].index))
        {
            return Err(box_err!("noncontiguous publication for region {region_id}"));
        }
        let (preprocess, ordinary): (Vec<_>, Vec<_>) =
            entries.into_iter().partition(needs_preprocess);
        let data_start = self.data.len();
        let preprocess_start = self.preprocess_data.len();
        let blocks_start = self.blocks.len();
        for (entry_type, entries) in [
            (BlockEntryType::Preprocess, preprocess),
            (BlockEntryType::Ordinary, ordinary),
        ] {
            let mut block = match self.encode_block(region_id, entries, entry_type) {
                Ok(block) => block,
                Err(error) => {
                    // A compression failure in either class must roll back the
                    // whole Region publication; callers can still publish others.
                    self.data.truncate(data_start);
                    self.preprocess_data.truncate(preprocess_start);
                    self.blocks.truncate(blocks_start);
                    return Err(error);
                }
            };
            block.first_index = first_index;
            block.last_index = last_index;
            self.blocks.push(block);
        }
        Ok(())
    }

    /// Finishes the bytes and matching keyspace directory; the caller assigns
    /// the file ID.
    pub fn finish(mut self, keyspace_id: u32) -> (Bytes, RaftLogSegmentRef) {
        let prefix_len = self.preprocess_data.len() as u64;
        for block in &mut self.blocks {
            if block.entry_type != BlockEntryType::Preprocess {
                block.compressed_offset += prefix_len;
            }
        }
        if !self.preprocess_data.is_empty() {
            let data_len = self.data.len();
            let prefix_len = self.preprocess_data.len();
            self.data.resize(data_len + prefix_len, 0);
            self.data.copy_within(..data_len, prefix_len);
            self.data[..prefix_len].copy_from_slice(&self.preprocess_data);
        }
        let metadata = RaftLogSegmentRef {
            keyspace_id,
            compression_type: self.compression_type.to(),
            block_refs: self.blocks.into(),
            ..Default::default()
        };
        (self.data.into(), metadata)
    }
}

/// Verifies a compressed Region block before decompressing and restoring
/// entries.
pub fn decode_region_block(
    data: &[u8],
    compression_type: u32,
    checksum: u32,
) -> Result<Vec<Entry>> {
    if crc32c::crc32c(data) != checksum {
        return Err(box_err!("raft log segment block checksum mismatch"));
    }
    let data = match compression_type {
        value if value == rfengine::CompressionType::NoCompression.to() => Cow::Borrowed(data),
        value if value == rfengine::CompressionType::Lz4Compression.to() => {
            Cow::Owned(rfengine::decompress_lz4(data)?)
        }
        _ => {
            return Err(box_err!(
                "unsupported segment compression type {compression_type}"
            ));
        }
    };
    let block: RaftLogSegmentBlock = protobuf::parse_from_bytes(&data)?;
    if block.version != RAFT_LOG_SEGMENT_VERSION {
        return Err(box_err!(
            "unsupported raft log segment block version {}",
            block.version
        ));
    }
    block
        .entries
        .into_vec()
        .into_iter()
        .map(restore_entry)
        .collect()
}

fn record_entry(region_id: u64, entry: Entry) -> RaftEntryRecord {
    let mut record = RaftEntryRecord::new();
    record.region_id = region_id;
    record.index = entry.index;
    record.term = entry.term;
    record.entry_type = entry.get_entry_type() as u32;
    record.proposal_context = entry.context.first().copied().unwrap_or_default() as u32;
    record.data = entry.data;
    record
}

fn restore_entry(record: RaftEntryRecord) -> Result<Entry> {
    let entry_type = eraftpb::EntryType::from_i32(record.entry_type as i32)
        .ok_or_else(|| -> BoxError { box_err!("invalid raft entry type {}", record.entry_type) })?;
    let context = u8::try_from(record.proposal_context)?;
    let mut entry = Entry::default();
    entry.index = record.index;
    entry.term = record.term;
    entry.set_entry_type(entry_type);
    if context != 0 {
        entry.context = vec![context].into();
    }
    entry.data = record.data;
    Ok(entry)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::HashSet;

    use eraftpb::EntryType::{EntryConfChange, EntryConfChangeV2};

    use super::*;

    #[test]
    fn test_blocks_preserve_entries_and_addressing() {
        for compression in [
            rfengine::CompressionType::NoCompression,
            rfengine::CompressionType::Lz4Compression,
        ] {
            let mut writer = SegmentWriter::new(compression);
            let mut ordinary = entry(11, 5, b"opaque ordinary payload");
            ordinary.context = crate::store::peer::ProposalContext::ENCRYPTED
                .to_vec()
                .into();
            let mut metadata = entry(12, 5, b"opaque preprocessing payload");
            metadata.context = crate::store::peer::ProposalContext::PRE_PROCESS
                .to_vec()
                .into();
            let mut conf_change = entry(13, 6, b"conf change");
            conf_change.entry_type = EntryConfChange;
            let mut conf_change_v2 = entry(14, 7, b"conf change v2");
            conf_change_v2.entry_type = EntryConfChangeV2;
            conf_change_v2.context = vec![9].into();
            let metadata_only = metadata.clone();
            let histories = [
                (101, vec![ordinary, metadata, conf_change, conf_change_v2]),
                (202, vec![entry(20, 8, b"ordinary only")]),
                (303, vec![metadata_only]),
            ];
            writer.append(99, Vec::new()).unwrap();
            for (id, entries) in &histories {
                writer.append(*id, entries.clone()).unwrap();
            }
            let (data, file) = writer.finish(0);
            let mut expected_blocks: HashSet<_> = histories
                .iter()
                .flat_map(|(id, _)| {
                    [
                        (BlockEntryType::Preprocess, *id),
                        (BlockEntryType::Ordinary, *id),
                    ]
                })
                .collect();
            let mut blocks: Vec<_> = file.block_refs.iter().collect();
            // Empty blocks can share an offset with the next payload.
            blocks.sort_unstable_by_key(|block| (block.compressed_offset, block.compressed_length));
            let mut offset = 0;
            for block in blocks {
                assert!(expected_blocks.remove(&(block.entry_type, block.region_id)));
                assert_eq!(block.compressed_offset, offset);
                offset += block.compressed_length;
                let history = &histories
                    .iter()
                    .find(|(id, _)| *id == block.region_id)
                    .unwrap()
                    .1;
                assert_eq!(block.first_index, history.first().unwrap().index);
                assert_eq!(block.last_index, history.last().unwrap().index);
                let expected: Vec<_> = history
                    .iter()
                    .filter(|e| {
                        matches!(e.index, 12..=14)
                            == (block.entry_type == BlockEntryType::Preprocess)
                    })
                    .cloned()
                    .collect();
                if expected.is_empty() {
                    assert_eq!(block.compressed_length, 0);
                    assert_eq!(block.first_payload_index, 0);
                    assert_eq!(block.last_payload_index, 0);
                    continue;
                }
                assert_eq!(block.first_payload_index, expected.first().unwrap().index);
                assert_eq!(block.last_payload_index, expected.last().unwrap().index);
                let decoded = decode_region_block(
                    &data[block.compressed_offset as usize..offset as usize],
                    file.compression_type,
                    block.checksum,
                )
                .unwrap();
                assert_eq!(decoded, expected);
            }
            assert!(expected_blocks.is_empty());
            assert_eq!(offset as usize, data.len());
        }
    }

    /// Builds a Raft entry with explicit position, term and payload.
    pub fn entry(index: u64, term: u64, data: &[u8]) -> raft_proto::eraftpb::Entry {
        raft_proto::eraftpb::Entry {
            index,
            term,
            data: data.to_vec().into(),
            ..Default::default()
        }
    }
}
