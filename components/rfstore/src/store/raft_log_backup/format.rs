// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Immutable raft-log backup metadata and independently compressed Region
//! blocks.

use std::{borrow::Cow, convert::TryFrom, io};

use bytes::Bytes;
use kvengine::dfs::{Dfs, FileType, Options};
use protobuf::{Message, ProtobufEnum};
use raft_proto::eraftpb::{self, Entry};
use rfenginepb::{
    InitialSnapshot, RaftEntryRecord, RaftLogSegmentBlock, RaftLogSegmentBlockRef,
    RaftLogSegmentMeta, RaftLogSegmentRef,
};
use tikv_util::{box_err, errors::BoxError};

use crate::store::peer::needs_preprocess;

type Result<T> = std::result::Result<T, BoxError>;

const RAFT_LOG_SEGMENT_VERSION: u32 = 1;
/// Object prefix for immutable Raft log segment metadata.
pub const RAFT_LOG_SEGMENT_META_OBJECT_PREFIX: &str = "raft_log/segment_meta/";
/// Object prefix for committed Raft log segments.
pub const RAFT_LOG_SEGMENT_OBJECT_PREFIX: &str = "raft_log/segments/";

/// Blocks containing entries that require preprocessing.
pub const ENTRY_TYPE_PREPROCESS: u32 = 1;
/// Blocks containing entries that require only tail apply.
pub const ENTRY_TYPE_ORDINARY: u32 = 2;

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
    /// Serializes segment metadata with its format version and checksum.
    pub fn encode(mut metadata: RaftLogSegmentMeta) -> Result<Bytes> {
        metadata.version = RAFT_LOG_SEGMENT_VERSION;
        metadata.checksum = 0;
        let mut checksum_writer = crc32c::Crc32cWriter::new(io::sink());
        metadata.write_to_writer(&mut checksum_writer)?;
        metadata.checksum = checksum_writer.crc32c();
        Ok(metadata.write_to_bytes()?.into())
    }

    /// Decodes an envelope, retaining its external object ID and physical size.
    pub fn decode(segment_meta_id: u64, data: &[u8]) -> Result<Self> {
        let mut metadata: RaftLogSegmentMeta = protobuf::parse_from_bytes(data)?;
        let checksum = metadata.checksum;
        metadata.checksum = 0;
        let mut checksum_writer = crc32c::Crc32cWriter::new(io::sink());
        metadata.write_to_writer(&mut checksum_writer)?;
        if checksum_writer.crc32c() != checksum {
            return Err(box_err!("raft log segment metadata checksum mismatch"));
        }
        metadata.checksum = checksum;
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

    /// Returns inline snapshot data or resolves a reference into this segment.
    pub fn resolve_snapshot<'a>(
        &'a self,
        snapshot: &'a InitialSnapshot,
    ) -> Result<&'a InitialSnapshot> {
        if snapshot.has_snapshot_data() {
            return Ok(snapshot);
        }
        if !snapshot.has_in_segment() {
            return Err(box_err!(
                "initial snapshot has no data or segment reference"
            ));
        }
        let position = snapshot.get_in_segment();
        // Corrupt archive references can contain an overflowing or out-of-range
        // ordinal.
        let selected = usize::try_from(position.index)
            .ok()
            .and_then(|index| self.metadata.initial_snapshots.get(index))
            .filter(|selected| selected.has_snapshot_data());
        selected.ok_or_else(|| {
            box_err!(
                "invalid snapshot reference {}:{}",
                position.segment_meta_id,
                position.index
            )
        })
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
        entry_type: u32,
    ) -> Result<RaftLogSegmentBlockRef> {
        let first_index = entries.first().map_or(0, |entry| entry.index);
        let last_index = entries.last().map_or(0, |entry| entry.index);
        let data = if entry_type == ENTRY_TYPE_PREPROCESS {
            &mut self.preprocess_data
        } else {
            &mut self.data
        };
        let start = data.len();
        if !entries.is_empty() {
            let mut block = RaftLogSegmentBlock {
                version: RAFT_LOG_SEGMENT_VERSION,
                entries: entries
                    .into_iter()
                    .map(|entry| record_entry(region_id, entry))
                    .collect(),
                ..Default::default()
            };
            let mut checksum_writer = crc32c::Crc32cWriter::new(io::sink());
            block.write_to_writer(&mut checksum_writer)?;
            block.checksum = checksum_writer.crc32c();
            let encoded = block.write_to_bytes()?;
            match self.compression_type {
                rfengine::CompressionType::NoCompression => data.extend_from_slice(&encoded),
                rfengine::CompressionType::Lz4Compression => {
                    if let Err(error) = rfengine::compress_lz4(&encoded, data) {
                        // Compression can grow the buffer before returning an error.
                        data.truncate(start);
                        return Err(error.into());
                    }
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
            (ENTRY_TYPE_PREPROCESS, preprocess),
            (ENTRY_TYPE_ORDINARY, ordinary),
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
            if block.entry_type != ENTRY_TYPE_PREPROCESS {
                block.compressed_offset += prefix_len;
            }
        }
        self.blocks
            .sort_by_key(|block| (block.entry_type, block.region_id));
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

/// Decompresses one Region block and reconstructs its Raft entries.
pub fn decode_region_block(data: &[u8], compression_type: u32) -> Result<Vec<Entry>> {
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
    let mut block: RaftLogSegmentBlock = protobuf::parse_from_bytes(&data)?;
    let checksum = block.checksum;
    block.checksum = 0;
    let mut checksum_writer = crc32c::Crc32cWriter::new(io::sink());
    block.write_to_writer(&mut checksum_writer)?;
    if checksum_writer.crc32c() != checksum {
        return Err(box_err!("raft log segment block checksum mismatch"));
    }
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
    record.data = entry.data.into();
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
    entry.data = record.data.into();
    Ok(entry)
}

#[cfg(test)]
pub(crate) mod tests {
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
            assert_eq!(
                file.block_refs
                    .iter()
                    .map(|b| (b.entry_type, b.region_id))
                    .collect::<Vec<_>>(),
                [(1, 101), (1, 202), (1, 303), (2, 101), (2, 202), (2, 303)]
            );
            let mut offset = 0;
            for block in &file.block_refs {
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
                        matches!(e.index, 12..=14) == (block.entry_type == ENTRY_TYPE_PREPROCESS)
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
                )
                .unwrap();
                assert_eq!(decoded, expected);
            }
            assert_eq!(offset as usize, data.len());
        }
    }

    #[test]
    fn test_segment_codec_validates_checksum_and_version() {
        let mut segment = RaftLogSegmentMeta::new();
        let bytes = SegmentMeta::encode(segment.clone()).unwrap();
        segment.version = RAFT_LOG_SEGMENT_VERSION;
        assert_eq!(bytes, checked_bytes(segment));
        let mut decoded = SegmentMeta::decode(17, &bytes).unwrap().metadata;
        decoded.checksum ^= 1;
        assert!(
            SegmentMeta::decode(17, &decoded.write_to_bytes().unwrap())
                .unwrap_err()
                .to_string()
                .contains("checksum mismatch")
        );
        decoded.version = RAFT_LOG_SEGMENT_VERSION + 1;
        assert!(
            SegmentMeta::decode(17, &checked_bytes(decoded))
                .unwrap_err()
                .to_string()
                .contains("unsupported raft log segment metadata version")
        );
    }

    /// Constructs wire bytes independently of the production checksum writer.
    fn checked_bytes(mut segment: RaftLogSegmentMeta) -> Bytes {
        segment.checksum = 0;
        segment.checksum = crc32c::crc32c(&segment.write_to_bytes().unwrap());
        segment.write_to_bytes().unwrap().into()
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
