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

/// Materializes caller-selected blocks in file order for archive tests.
#[cfg(test)]
pub(super) fn decode_blocks(
    data: Bytes,
    file: &RaftEntrySegmentDataFile,
    start: u64,
    regions: &BTreeSet<u64>,
    cluster: u64,
) -> Result<Vec<(u64, Vec<Entry>)>> {
    segment_data_file_blocks(data, file, start, regions, cluster)?
        .into_iter()
        .map(|block| Ok((block.region_id, block.decode()?)))
        .collect()
}

#[cfg(test)]
mod tests {
    use eraftpb::EntryType::{self, EntryConfChange, EntryConfChangeV2, EntryNormal};

    use super::*;

    fn entry(index: u64, term: u64, kind: EntryType, context: &[u8], data: &[u8]) -> Entry {
        Entry {
            entry_type: kind,
            context: context.to_vec().into(),
            ..super::super::test_entry(index, term, data)
        }
    }

    fn data_file(
        histories: &[(u64, Vec<Entry>)],
        compression: rfengine::CompressionType,
    ) -> (Bytes, RaftEntrySegmentDataFile) {
        let mut data = Vec::new();
        let mut blocks = Vec::new();
        for (region, entries) in histories {
            append_segment_region_block(
                &mut data,
                &mut blocks,
                *region,
                entries
                    .iter()
                    .map(|entry| record_entry(*region, entry))
                    .collect(),
                907,
                compression,
            );
        }
        let mut file = RaftEntrySegmentDataFile::default();
        file.id = 503;
        file.compression_type = compression.to();
        file.region_blocks = blocks.into();
        (data.into(), file)
    }

    // Construct consumer input independently of the production checksum writer.
    fn checked_bytes(segment: &mut RaftEntrySegment) -> Bytes {
        segment.checksum = 0;
        segment.checksum = crc32c::crc32c(&segment.write_to_bytes().unwrap());
        segment.write_to_bytes().unwrap().into()
    }

    #[test]
    fn test_ranged_selection_preserves_complete_histories_in_file_order() {
        let histories = [
            (101, vec![entry(7, 3, EntryNormal, &[], b"outside")]),
            (
                211,
                vec![
                    entry(11, 5, EntryNormal, &[9], b"alpha"),
                    entry(12, 7, EntryConfChangeV2, &[], b"member"),
                ],
            ),
            (307, vec![entry(17, 11, EntryNormal, &[3], b"middle")]),
            (409, vec![entry(23, 13, EntryNormal, &[], b"")]),
        ];
        let requested = BTreeSet::from([211, 409]);
        let expected = vec![histories[1].clone(), histories[3].clone()];
        for compression in [
            rfengine::CompressionType::NoCompression,
            rfengine::CompressionType::Lz4Compression,
        ] {
            let (data, mut file) = data_file(&histories, compression);
            let expected_range = file.region_blocks[1].compressed_offset..data.len() as u64;
            file.region_blocks.reverse();
            let range = segment_data_file_range(&file, &requested).unwrap().unwrap();
            assert_eq!(range, expected_range);
            assert_eq!(
                decode_blocks(
                    data.slice(range.start as usize..range.end as usize),
                    &file,
                    range.start,
                    &requested,
                    907
                )
                .unwrap(),
                expected
            );
            assert_eq!(
                segment_data_file_range(&file, &BTreeSet::from([999])).unwrap(),
                None
            );
        }
    }

    #[test]
    fn test_independent_archive_rejects_corruption_and_misidentified_blocks() {
        let mut segment = RaftEntrySegment::default();
        segment.version = 1;
        segment.cluster_id = 907;
        segment.segment_id = 601;
        segment.entries.push(RaftEntryRecord {
            region_id: 211,
            index: 31,
            term: 17,
            entry_type: EntryConfChange as u32,
            proposal_context: 7,
            data: b"independent entry".to_vec(),
            ..Default::default()
        });
        let data = checked_bytes(&mut segment);
        assert_eq!(decode_segment(&data).unwrap(), segment);
        let mut file = RaftEntrySegmentDataFile::default();
        file.id = 503;
        file.region_blocks.push(RaftEntrySegmentRegionBlock {
            region_id: 211,
            compressed_length: data.len() as u64,
            ..Default::default()
        });
        let requested = BTreeSet::from([211]);
        let mut blocks = segment_data_file_blocks(data.clone(), &file, 0, &requested, 907).unwrap();
        assert_eq!(blocks.len(), 1);
        let block = blocks.pop().unwrap();
        // Queued blocks must share the download rather than copy its allocation.
        assert_eq!(block.data.as_ptr(), data.as_ptr());
        assert_eq!(
            (block.region_id, block.decode().unwrap()),
            (
                211,
                vec![entry(31, 17, EntryConfChange, &[7], b"independent entry")]
            )
        );

        // Keep protobuf valid so failure specifically proves checksum validation.
        let mut corrupted = segment.clone();
        corrupted.entries[0].term += 1;
        decode_segment(&corrupted.write_to_bytes().unwrap()).unwrap_err();
        segment.version = 2;
        decode_segment(&checked_bytes(&mut segment)).unwrap_err();

        decode_blocks(data.clone(), &file, 0, &requested, 908).unwrap_err();
        for (download, start) in [(data.slice(1..), 1), (data.slice(..data.len() - 1), 0)] {
            decode_blocks(download, &file, start, &requested, 907).unwrap_err();
        }
        file.region_blocks[0].region_id = 307;
        decode_blocks(data, &file, 0, &BTreeSet::from([307]), 907).unwrap_err();
    }
}
