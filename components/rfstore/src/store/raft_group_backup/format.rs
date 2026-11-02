// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Immutable raft-group backup metadata and independently compressed Region
//! blocks.

use std::{borrow::Cow, convert::TryFrom, io};

use bytes::Bytes;
use kvengine::dfs::{Dfs, FileType, Options};
use protobuf::{Message, ProtobufEnum};
use raft_proto::eraftpb::{self, Entry};
use rfenginepb::{
    InitialSnapshot, RaftEntryRecord, RaftEntrySegment, RaftEntrySegmentDataFile,
    RaftEntrySegmentRegionBlock,
};
use tikv_util::{box_err, errors::BoxError};

type Result<T> = std::result::Result<T, BoxError>;

const RAFT_ENTRY_SEGMENT_VERSION: u32 = 1;
/// Object prefix for immutable committed Raft log segments.
pub const RAFT_ENTRY_SEGMENT_OBJECT_PREFIX: &str = "raft_log/segments/";
/// Object prefix for committed Raft log segment data files.
pub const RAFT_ENTRY_SEGMENT_DATA_OBJECT_PREFIX: &str = "raft_log/segment_data/";

// Metadata and Region blocks share the same on-disk protobuf envelope.
/// Serializes a segment envelope with its format version and checksum.
pub fn encode_segment(mut segment: RaftEntrySegment) -> Result<Bytes> {
    segment.version = RAFT_ENTRY_SEGMENT_VERSION;
    segment.checksum = 0;
    let mut checksum_writer = crc32c::Crc32cWriter::new(io::sink());
    segment.write_to_writer(&mut checksum_writer)?;
    segment.checksum = checksum_writer.crc32c();
    Ok(segment.write_to_bytes()?.into())
}

/// Decodes a segment envelope and verifies its checksum and format version.
pub fn decode_segment(data: &[u8]) -> Result<RaftEntrySegment> {
    let mut segment: RaftEntrySegment = protobuf::parse_from_bytes(data)?;
    let checksum = segment.checksum;
    segment.checksum = 0;
    let mut checksum_writer = crc32c::Crc32cWriter::new(io::sink());
    segment.write_to_writer(&mut checksum_writer)?;
    if checksum_writer.crc32c() != checksum {
        return Err(box_err!("raft entry segment checksum mismatch"));
    }
    segment.checksum = checksum;
    if segment.version != RAFT_ENTRY_SEGMENT_VERSION {
        return Err(box_err!(
            "unsupported raft entry segment version {}",
            segment.version
        ));
    }
    Ok(segment)
}

/// Reads and verifies one immutable segment, retaining its physical byte count.
pub async fn read_segment(dfs: &dyn Dfs, id: u64) -> Result<(RaftEntrySegment, usize)> {
    let data = dfs
        .read_file(id, Options::default().with_type(FileType::RaftLogSegment))
        .await?;
    let size = data.len();
    let segment = decode_segment(&data)?;
    // Corrupt headers must not redirect snapshot references to another object.
    if segment.segment_id != id {
        return Err(box_err!(
            "segment ID mismatch: object {id}, metadata {}",
            segment.segment_id
        ));
    }
    Ok((segment, size))
}

/// Resolves a snapshot by segment ID and entry ordinal, preserving its Raft
/// boundary.
pub fn snapshot_from_segment<'a>(
    segment: &'a RaftEntrySegment,
    snapshot: &InitialSnapshot,
) -> Result<&'a InitialSnapshot> {
    let position = snapshot.get_in_segment();
    // Corrupt archive references can contain an overflowing or out-of-range
    // ordinal.
    let selected = usize::try_from(position.index)
        .ok()
        .and_then(|index| segment.initial_snapshots.get(index))
        .filter(|selected| {
            position.id == segment.segment_id
                && selected.has_snapshot_data()
                && selected.index == snapshot.index
        });
    selected.ok_or_else(|| {
        box_err!(
            "invalid snapshot reference {}:{} at Raft index {}",
            position.id,
            position.index,
            snapshot.index
        )
    })
}

/// Builds a data file and its block directory with one compression setting.
pub struct SegmentDataFileWriter {
    cluster_id: u64,
    compression_type: rfengine::CompressionType,
    data: Vec<u8>,
    blocks: Vec<RaftEntrySegmentRegionBlock>,
}

impl SegmentDataFileWriter {
    /// Creates an empty data file for one cluster and compression type.
    pub fn new(cluster_id: u64, compression_type: rfengine::CompressionType) -> Self {
        Self {
            cluster_id,
            compression_type,
            data: Vec::new(),
            blocks: Vec::new(),
        }
    }

    /// Appends one Region's entries. Empty input leaves the file unchanged.
    pub fn append(&mut self, region_id: u64, entries: Vec<Entry>) -> Result<()> {
        let Some(first_index) = entries.first().map(|entry| entry.index) else {
            return Ok(());
        };
        let last_index = entries.last().unwrap().index;
        let mut segment = RaftEntrySegment::new();
        segment.cluster_id = self.cluster_id;
        segment.entries = entries
            .into_iter()
            .map(|entry| record_entry(region_id, entry))
            .collect::<Vec<_>>()
            .into();
        let encoded = encode_segment(segment)?;
        let start = self.data.len();
        match self.compression_type {
            rfengine::CompressionType::NoCompression => self.data.extend_from_slice(&encoded),
            rfengine::CompressionType::Lz4Compression => {
                if let Err(error) = rfengine::compress_lz4(&encoded, &mut self.data) {
                    // Compression can grow the buffer before returning an error.
                    self.data.truncate(start);
                    return Err(error.into());
                }
            }
        }
        self.blocks.push(RaftEntrySegmentRegionBlock {
            region_id,
            first_index,
            last_index,
            compressed_offset: start as u64,
            compressed_length: (self.data.len() - start) as u64,
            ..Default::default()
        });
        Ok(())
    }

    /// Finishes the bytes and matching directory; the caller assigns the file
    /// ID.
    pub fn finish(self) -> (Bytes, RaftEntrySegmentDataFile) {
        let mut file = RaftEntrySegmentDataFile::new();
        file.compression_type = self.compression_type.to();
        file.region_blocks = self.blocks.into();
        (self.data.into(), file)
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
    let segment = decode_segment(&data)?;
    segment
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
mod tests {
    use eraftpb::EntryType::{EntryConfChange, EntryConfChangeV2};

    use super::*;

    // Construct wire bytes independently of the production checksum writer.
    fn checked_bytes(mut segment: RaftEntrySegment) -> Bytes {
        segment.checksum = 0;
        segment.checksum = crc32c::crc32c(&segment.write_to_bytes().unwrap());
        segment.write_to_bytes().unwrap().into()
    }

    #[test]
    fn test_snapshot_reference_selects_ordinal_and_validates_boundary() {
        use rfenginepb::SegmentPosition;

        let inline = |data: &[u8]| {
            let mut snapshot = InitialSnapshot::new();
            snapshot.index = 5;
            snapshot.set_snapshot_data(data.to_vec());
            snapshot
        };
        let mut segment = RaftEntrySegment::new();
        segment.segment_id = 77;
        segment.initial_snapshots = vec![inline(b"first"), inline(b"second")].into();
        let reference = |id, ordinal, index| {
            let mut snapshot = InitialSnapshot::new();
            snapshot.index = index;
            snapshot.set_in_segment(SegmentPosition {
                id,
                index: ordinal,
                ..Default::default()
            });
            snapshot
        };
        assert_eq!(
            snapshot_from_segment(&segment, &reference(77, 1, 5)).unwrap(),
            &inline(b"second")
        );
        assert_eq!(
            snapshot_from_segment(&segment, &reference(77, 0, 5)).unwrap(),
            &inline(b"first")
        );
        for invalid in [
            reference(78, 0, 5),
            reference(77, 2, 5),
            reference(77, u64::MAX, 5),
            reference(77, 0, 6),
        ] {
            snapshot_from_segment(&segment, &invalid).unwrap_err();
        }
        segment.initial_snapshots[0].clear_snapshot_data();
        snapshot_from_segment(&segment, &reference(77, 0, 5)).unwrap_err();
    }

    #[test]
    fn test_data_file_preserves_wire_format_and_entry_histories() {
        for compression in [
            rfengine::CompressionType::NoCompression,
            rfengine::CompressionType::Lz4Compression,
        ] {
            let mut writer = SegmentDataFileWriter::new(907, compression);
            let mut histories = [
                (
                    211,
                    vec![
                        super::super::test_entry(11, 5, b"alpha"),
                        super::super::test_entry(12, 7, b"member"),
                    ],
                ),
                (409, vec![super::super::test_entry(23, 13, b"")]),
            ];
            histories[0].1[0].set_entry_type(EntryConfChange);
            histories[0].1[0].context = vec![9].into();
            histories[0].1[1].set_entry_type(EntryConfChangeV2);
            writer.append(101, Vec::new()).unwrap();
            for (region, entries) in &histories {
                writer.append(*region, entries.clone()).unwrap();
            }
            let (data, file) = writer.finish();
            assert_eq!(file.compression_type, compression.to());
            assert_eq!(file.region_blocks.len(), histories.len());
            for (block, (region, entries)) in file.region_blocks.iter().zip(&histories) {
                let bytes = &data[block.compressed_offset as usize
                    ..(block.compressed_offset + block.compressed_length) as usize];
                assert_eq!(
                    decode_region_block(bytes, file.compression_type).unwrap(),
                    *entries
                );
                let mut legacy = RaftEntrySegment::new();
                legacy.version = 1;
                legacy.cluster_id = 907;
                for entry in entries {
                    legacy.entries.push(RaftEntryRecord {
                        region_id: *region,
                        index: entry.index,
                        term: entry.term,
                        entry_type: entry.get_entry_type() as u32,
                        proposal_context: entry.context.first().copied().unwrap_or_default() as u32,
                        data: entry.data.to_vec(),
                        ..Default::default()
                    });
                }
                let mut expected = Vec::new();
                match compression {
                    rfengine::CompressionType::NoCompression => {
                        expected.extend_from_slice(&checked_bytes(legacy))
                    }
                    rfengine::CompressionType::Lz4Compression => {
                        rfengine::compress_lz4(&checked_bytes(legacy), &mut expected).unwrap();
                    }
                }
                assert_eq!(bytes, expected);
            }
        }
    }

    #[test]
    fn test_segment_encoding_preserves_wire_format() {
        let metadata = RaftEntrySegment {
            version: 1,
            segment_id: 601,
            cluster_id: 907,
            store_id: 503,
            ..Default::default()
        };
        let data = encode_segment(metadata.clone()).unwrap();
        assert_eq!(data, checked_bytes(metadata.clone()));
        let decoded = decode_segment(&data).unwrap();
        assert_eq!(decoded.segment_id, metadata.segment_id);
        assert_eq!(decoded.cluster_id, metadata.cluster_id);
        assert_eq!(decoded.store_id, metadata.store_id);
    }

    #[test]
    fn test_block_decoder_rejects_corruption_and_unsupported_encoding() {
        let mut segment = RaftEntrySegment::new();
        segment.version = 1;
        segment.segment_id = 601;
        segment.cluster_id = 907;
        segment.entries.push(RaftEntryRecord {
            region_id: 211,
            index: 31,
            term: 17,
            entry_type: EntryConfChange as u32,
            proposal_context: 7,
            data: b"independent entry".to_vec(),
            ..Default::default()
        });
        let data = checked_bytes(segment.clone());
        let entries = decode_region_block(&data, 0).unwrap();
        assert_eq!(entries[0].get_entry_type(), EntryConfChange);
        assert_eq!(&entries[0].context[..], &[7]);
        decode_region_block(&data[..data.len() - 1], 0).unwrap_err();
        decode_region_block(&data, 99).unwrap_err();
        // Writer identity is debug provenance, outside decoder validation.
        for (cluster_id, store_id) in [(0, 0), (908, 504), (u64::MAX, u64::MAX)] {
            segment.cluster_id = cluster_id;
            segment.store_id = store_id;
            assert_eq!(
                decode_region_block(&checked_bytes(segment.clone()), 0).unwrap(),
                entries
            );
        }
        let reject = |bytes: Bytes| {
            decode_region_block(&bytes, 0).unwrap_err();
        };
        segment = decode_segment(&data).unwrap();
        segment.entries[0].term += 1;
        reject(segment.write_to_bytes().unwrap().into());
        segment.version += 1;
        reject(checked_bytes(segment.clone()));
        segment.version -= 1;
        segment.entries[0].entry_type = 99;
        reject(checked_bytes(segment.clone()));
        segment.entries[0].entry_type = EntryConfChange as u32;
        segment.entries[0].proposal_context = 256;
        reject(checked_bytes(segment));
    }
}
