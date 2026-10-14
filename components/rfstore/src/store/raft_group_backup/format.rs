// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Immutable committed-log segment encoding and decoding.

use std::{borrow::Cow, collections::BTreeSet, io, ops::Range};

use bytes::Bytes;
use protobuf::{Message, ProtobufEnum};
use raft_proto::eraftpb::{self, Entry};
use rfenginepb::{
    RaftEntryRecord, RaftEntrySegment, RaftEntrySegmentDataFile, RaftEntrySegmentRegionBlock,
};
use tikv_util::box_err;

use crate::Result;

pub(super) const RAFT_ENTRY_SEGMENT_VERSION: u32 = 1;
/// Object prefix for immutable committed Raft log segments.
pub const RAFT_ENTRY_SEGMENT_OBJECT_PREFIX: &str = "raft_log/segments/";
/// Object prefix for committed Raft log segment data files.
pub const RAFT_ENTRY_SEGMENT_DATA_OBJECT_PREFIX: &str = "raft_log/segment_data/";

/// Serializes one segment with a checksum covering the encoded metadata.
pub(super) fn encode_segment(segment: &mut RaftEntrySegment) -> Bytes {
    segment.checksum = 0;
    let mut checksum_writer = crc32c::Crc32cWriter::new(io::sink());
    segment.write_to_writer(&mut checksum_writer).unwrap();
    segment.checksum = checksum_writer.crc32c();
    segment.write_to_bytes().unwrap().into()
}

/// Decodes a segment and validates both its checksum and format version.
pub fn decode_segment(data: &[u8]) -> Result<RaftEntrySegment> {
    let mut segment = RaftEntrySegment::new();
    segment.merge_from_bytes(data)?;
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

/// Appends an independently compressed Region block and its byte range.
pub(super) fn append_segment_region_block(
    data: &mut Vec<u8>,
    region_blocks: &mut Vec<RaftEntrySegmentRegionBlock>,
    region_id: u64,
    records: Vec<RaftEntryRecord>,
    cluster_id: u64,
    compression_type: rfengine::CompressionType,
) {
    let mut block_segment = RaftEntrySegment::new();
    block_segment.version = RAFT_ENTRY_SEGMENT_VERSION;
    block_segment.cluster_id = cluster_id;
    block_segment.entries = records.into();
    let encoded = encode_segment(&mut block_segment);
    let mut region_block = RaftEntrySegmentRegionBlock::new();
    region_block.region_id = region_id;
    region_block.compressed_offset = data.len() as u64;
    match compression_type {
        rfengine::CompressionType::NoCompression => data.extend_from_slice(&encoded),
        rfengine::CompressionType::Lz4Compression => {
            rfengine::compress_lz4(&encoded, data)
                .expect("compressing a bounded Raft log segment must succeed");
        }
    }
    region_block.compressed_length = data.len() as u64 - region_block.compressed_offset;
    region_blocks.push(region_block);
}

/// Selects the single byte range containing every requested Region in a data
/// file.
///
/// The envelope may include unrequested blocks between selected offsets, so
/// each data file needs at most one object-store range request.
pub fn segment_data_file_range(
    file: &RaftEntrySegmentDataFile,
    region_ids: &BTreeSet<u64>,
) -> Result<Option<Range<u64>>> {
    let mut selected_range: Option<Range<u64>> = None;
    for block in file
        .region_blocks
        .iter()
        .filter(|block| region_ids.contains(&block.region_id))
    {
        let block_end = block
            .compressed_offset
            .checked_add(block.compressed_length)
            .ok_or_else(|| -> crate::Error {
                box_err!("raft entry segment data file {} is too large", file.id)
            })?;
        selected_range = Some(match selected_range {
            Some(range) => range.start.min(block.compressed_offset)..range.end.max(block_end),
            None => block.compressed_offset..block_end,
        });
    }
    Ok(selected_range)
}

fn decompress_segment_block(data: &[u8], compression_type: u32) -> Result<Cow<'_, [u8]>> {
    if compression_type == rfengine::CompressionType::NoCompression.to() {
        return Ok(Cow::Borrowed(data));
    }
    let decompressed =
        rfengine::decompress_lz4(data).map_err(|err| -> crate::Error { box_err!(err) })?;
    Ok(Cow::Owned(decompressed))
}

/// One Region's compressed entries, sharing the downloaded file's allocation.
/// Decoding is deferred until the Region's replay task consumes the block.
#[derive(Debug)]
pub struct RaftEntrySegmentBlock {
    pub region_id: u64,
    file_id: u64,
    cluster_id: u64,
    compression_type: u32,
    data: Bytes,
}

impl RaftEntrySegmentBlock {
    /// Decompresses and validates the block before reconstructing Raft entries.
    pub fn decode(self) -> Result<Vec<Entry>> {
        let segment = decompress_segment_block(&self.data, self.compression_type)
            .and_then(|data| decode_segment(&data))
            .map_err(|err| -> crate::Error {
                box_err!("invalid segment data file {}: {err}", self.file_id)
            })?;
        if segment.cluster_id != self.cluster_id
            || segment
                .entries
                .iter()
                .any(|entry| entry.region_id != self.region_id)
        {
            return Err(box_err!(
                "invalid segment data file {} contents for region {}",
                self.file_id,
                self.region_id
            ));
        }
        Ok(segment
            .entries
            .into_vec()
            .into_iter()
            .map(restore_entry)
            .collect())
    }
}

/// Selects compressed Region blocks without decompressing or copying their
/// bytes. Returned blocks follow file-offset order; unrequested blocks are
/// omitted.
pub fn segment_data_file_blocks(
    data: Bytes,
    file: &RaftEntrySegmentDataFile,
    range_start: u64,
    region_ids: &BTreeSet<u64>,
    cluster_id: u64,
) -> Result<Vec<RaftEntrySegmentBlock>> {
    let mut selected_blocks = file
        .region_blocks
        .iter()
        .filter(|block| region_ids.contains(&block.region_id))
        .collect::<Vec<_>>();
    selected_blocks.sort_unstable_by_key(|block| block.compressed_offset);

    let mut blocks = Vec::with_capacity(selected_blocks.len());
    for block in selected_blocks {
        let relative_start = block
            .compressed_offset
            .checked_sub(range_start)
            .ok_or_else(|| -> crate::Error {
                box_err!(
                    "raft entry segment data file {} does not contain region {}",
                    file.id,
                    block.region_id
                )
            })?;
        let relative_end = relative_start
            .checked_add(block.compressed_length)
            .ok_or_else(|| -> crate::Error {
                box_err!("raft entry segment data file {} is too large", file.id)
            })?;
        if relative_end > data.len() as u64 {
            return Err(box_err!(
                "raft entry segment data file {} does not contain region {}",
                file.id,
                block.region_id
            ));
        }
        blocks.push(RaftEntrySegmentBlock {
            region_id: block.region_id,
            file_id: file.id,
            cluster_id,
            compression_type: file.compression_type,
            data: data.slice(relative_start as usize..relative_end as usize),
        });
    }
    Ok(blocks)
}

/// Captures the Raft entry fields retained by the committed-log format.
pub(super) fn record_entry(region_id: u64, entry: &Entry) -> RaftEntryRecord {
    let mut record = RaftEntryRecord::new();
    record.region_id = region_id;
    record.index = entry.index;
    record.term = entry.term;
    record.entry_type = entry.get_entry_type() as u32;
    record.proposal_context = entry.context.first().copied().unwrap_or_default() as u32;
    record.data = entry.data.to_vec();
    record
}

/// Reconstructs the original Raft entry from a `RaftEntryRecord`.
pub fn restore_entry(record: RaftEntryRecord) -> Entry {
    let entry_type = eraftpb::EntryType::from_i32(record.entry_type as i32).unwrap();
    let mut entry = Entry::default();
    entry.index = record.index;
    entry.term = record.term;
    entry.set_entry_type(entry_type);
    if record.proposal_context != 0 {
        entry.context = vec![record.proposal_context as u8].into();
    }
    entry.data = record.data.into();
    entry
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_segment_round_trip_and_checksum() {
        let mut entry = Entry::default();
        entry.index = 12;
        entry.term = 3;
        entry.context = vec![5].into();
        entry.data = b"data".to_vec().into();

        let mut segment = RaftEntrySegment::new();
        segment.version = RAFT_ENTRY_SEGMENT_VERSION;
        segment.segment_id = 42;
        segment.cluster_id = 7;
        segment.entries.push(record_entry(7, &entry));
        let encoded = encode_segment(&mut segment);
        let decoded = decode_segment(&encoded).unwrap();
        assert_eq!(decoded.segment_id, 42);
        assert_eq!(decoded.cluster_id, 7);
        let record = decoded.entries.into_vec().into_iter().next().unwrap();
        assert_eq!(restore_entry(record), entry);

        segment.version = RAFT_ENTRY_SEGMENT_VERSION + 1;
        decode_segment(&encode_segment(&mut segment)).unwrap_err();

        let mut corrupted = encoded.to_vec();
        *corrupted.last_mut().unwrap() ^= 1;
        decode_segment(&corrupted).unwrap_err();
    }

    #[test]
    fn test_segment_data_file_compression_round_trip() {
        let region_entries = |region_id, indexes: &[u64]| {
            (
                region_id,
                indexes
                    .iter()
                    .map(|index| {
                        let mut entry = Entry::new();
                        entry.index = *index;
                        entry.data = vec![region_id as u8; 4096].into();
                        entry
                    })
                    .collect::<Vec<_>>(),
            )
        };
        let regions = [
            region_entries(1, &[10]),
            region_entries(3, &[20, 21]),
            region_entries(7, &[30]),
        ];
        let encode = |compression_type| {
            let mut data = Vec::new();
            let mut region_blocks = Vec::new();
            for (region_id, entries) in &regions {
                append_segment_region_block(
                    &mut data,
                    &mut region_blocks,
                    *region_id,
                    entries
                        .iter()
                        .map(|entry| record_entry(*region_id, entry))
                        .collect(),
                    7,
                    compression_type,
                );
            }
            (Bytes::from(data), region_blocks)
        };

        let uncompressed = encode(rfengine::CompressionType::NoCompression);
        let compressed = encode(rfengine::CompressionType::Lz4Compression);
        assert!(compressed.0.len() < uncompressed.0.len());
        for block in &uncompressed.1 {
            let start = block.compressed_offset as usize;
            let end = start + block.compressed_length as usize;
            assert_eq!(
                decode_segment(&uncompressed.0[start..end])
                    .unwrap()
                    .segment_id,
                0
            );
        }
        assert_eq!(
            regions
                .iter()
                .map(|(_, entries)| entries.len())
                .sum::<usize>(),
            4
        );

        for ((data, region_blocks), compression_type) in [
            (uncompressed, rfengine::CompressionType::NoCompression),
            (compressed, rfengine::CompressionType::Lz4Compression),
        ] {
            let mut file = RaftEntrySegmentDataFile::new();
            file.id = 42;
            file.compression_type = compression_type.to();
            file.region_blocks = region_blocks.into();
            assert_eq!(
                file.region_blocks
                    .iter()
                    .map(|block| block.region_id)
                    .collect::<Vec<_>>(),
                vec![1, 3, 7]
            );

            let requested = BTreeSet::from([3]);
            let range = segment_data_file_range(&file, &requested).unwrap().unwrap();
            let mut blocks = segment_data_file_blocks(
                data.slice(range.start as usize..range.end as usize),
                &file,
                range.start,
                &requested,
                7,
            )
            .unwrap();
            assert_eq!(blocks.len(), 1);
            let block = blocks.pop().unwrap();
            assert_eq!(block.region_id, 3);
            assert_eq!(block.data.as_ptr(), data[range.start as usize..].as_ptr());
            assert_eq!(block.decode().unwrap(), regions[1].1);

            // Corruption is detected only when the selected block is decoded.
            let mut corrupted = data.to_vec();
            corrupted[range.end as usize - 1] ^= 1;
            let mut blocks = segment_data_file_blocks(
                Bytes::from(corrupted).slice(range.start as usize..range.end as usize),
                &file,
                range.start,
                &requested,
                7,
            )
            .unwrap();
            blocks.pop().unwrap().decode().unwrap_err();

            // The decoder validates both the cluster and the indexed Region.
            let mut blocks =
                segment_data_file_blocks(data.clone(), &file, 0, &requested, 8).unwrap();
            blocks.pop().unwrap().decode().unwrap_err();
            let mut mismatched_file = file.clone();
            mismatched_file.region_blocks[1].region_id = 5;
            let mut blocks = segment_data_file_blocks(
                data.clone(),
                &mismatched_file,
                0,
                &BTreeSet::from([5]),
                7,
            )
            .unwrap();
            blocks.pop().unwrap().decode().unwrap_err();

            let envelope = segment_data_file_range(&file, &BTreeSet::from([1, 7]))
                .unwrap()
                .unwrap();
            assert_eq!(envelope, 0..data.len() as u64);
            let blocks =
                segment_data_file_blocks(data.clone(), &file, 0, &BTreeSet::from([1, 7]), 7)
                    .unwrap();
            assert_eq!(
                blocks
                    .iter()
                    .map(|block| block.region_id)
                    .collect::<Vec<_>>(),
                [1, 7]
            );
            let entries = blocks
                .into_iter()
                .flat_map(|block| block.decode().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(entries, [regions[0].1[0].clone(), regions[2].1[0].clone()]);

            let mut shuffled_file = file.clone();
            let mut shuffled_blocks = std::mem::take(&mut shuffled_file.region_blocks).into_vec();
            shuffled_blocks.reverse();
            shuffled_file.region_blocks = shuffled_blocks.into();
            let shuffled_range = segment_data_file_range(&shuffled_file, &BTreeSet::from([1, 7]))
                .unwrap()
                .unwrap();
            assert_eq!(shuffled_range, envelope);
            let blocks = segment_data_file_blocks(
                data.clone(),
                &shuffled_file,
                0,
                &BTreeSet::from([1, 7]),
                7,
            )
            .unwrap();
            assert_eq!(
                blocks
                    .iter()
                    .map(|block| block.region_id)
                    .collect::<Vec<_>>(),
                [1, 7]
            );

            segment_data_file_blocks(data.slice(1..), &file, 1, &BTreeSet::from([1, 3, 7]), 7)
                .unwrap_err();
        }
    }
}
