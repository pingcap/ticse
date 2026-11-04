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

use std::sync::Mutex;

use bytes::Bytes;
use futures::executor::block_on;
use proptest::{arbitrary::any, collection::vec, proptest};
use rand::{RngCore, SeedableRng, rngs::StdRng};

use super::*;
use crate::table::{
    add_property,
    columnar::{
        ColumnarColumnReader, ColumnarFileBuilder, ColumnarReader, ColumnarTableBuildOptions,
        ColumnarTableBuilder, ColumnarTableReader, LateColumnAccessor, LateReadSlot,
        reader::tests::new_schema,
    },
    file::{FileMmapGuard, InMemFile, MmapData},
};

fn parse_column_meta(buf: &[u8]) -> Result<(ColumnMeta, &[u8])> {
    let mut budget = MAX_COLUMNAR_METADATA_SIZE;
    ColumnMeta::parse(buf, &mut budget)
}

fn decompress(buf: &[u8]) -> Result<AVec<u8>> {
    let mut budget = MAX_COLUMNAR_METADATA_SIZE;
    decompress_metadata_pack(buf, &mut budget)
}

fn valid_file(common_handle: bool, level: u32) -> Vec<u8> {
    let mut builder = ColumnarFileBuilder::new(1, Some(100.into()), None);
    for table_id in [1, 2] {
        let schema = new_schema(table_id, common_handle);
        let mut block = Block::new(&schema);
        for value in 0..5i64 {
            if common_handle {
                block.handles.push_value(&[value as u8]);
            } else {
                block.handles.push_value(&value.to_le_bytes());
            }
            block.versions.push_version(100, false);
            block.columns[0].push_value(&value.to_le_bytes());
            block.columns[1].push_value(b"value");
        }
        let opts = ColumnarTableBuildOptions {
            pack_max_row_count: 2,
            ..Default::default()
        };
        let mut table = ColumnarTableBuilder::new(schema, opts, None, 1, level);
        let mut offset = 0;
        while offset < block.length() {
            offset = table.append_block(&block, offset);
        }
        builder.add_table(table);
    }
    builder.build().0
}

fn open(data: Vec<u8>) -> Result<ColumnarFile> {
    ColumnarFile::open(
        Arc::new(InMemFile::new(1, data.into())),
        None,
        ColumnarMetaCache::new(1024 * 1024),
    )
}

fn layout(data: &[u8]) -> (ColumnarFileFooter, usize, usize, TableOffsets) {
    let footer = ColumnarFileFooter::parse(&data[data.len() - 16..]).unwrap();
    let (properties, offsets) = footer.metadata_offsets(data.len() as u64).unwrap();
    let table_offsets = TableOffsets::parse(
        &data[offsets as usize..data.len() - 16],
        footer.number_tables,
    )
    .unwrap();
    (footer, properties as usize, offsets as usize, table_offsets)
}

fn replace_properties(data: &[u8], props: &[u8]) -> Vec<u8> {
    let (mut footer, properties, offsets, _) = layout(data);
    let mut out = data[..properties].to_vec();
    out.extend_from_slice(props);
    out.extend_from_slice(&data[offsets..data.len() - 16]);
    footer.properties_size = props.len() as u32;
    footer.write_to(&mut out);
    out
}

fn column_positions(data: &[u8]) -> Vec<usize> {
    let (_, _, _, offsets) = layout(data);
    let mut buf = &data[offsets.index_offset() as usize..];
    let stored_columns = read_u32(&mut buf).unwrap() - 1;
    (0..stored_columns)
        .map(|_| {
            let position = data.len() - buf.len();
            buf = parse_column_meta(buf).unwrap().1;
            position
        })
        .collect()
}

fn replace_row_offsets(data: &mut [u8], fixed: &[u32], variable: &[u32]) {
    for position in column_positions(data) {
        let (column, _) = parse_column_meta(&data[position..]).unwrap();
        let rows =
            if column.fixed_size == 0 && column.col_info.get_column_id() != HANDLE_COL_ID as i64 {
                variable
            } else {
                fixed
            };
        assert_eq!(rows.len(), column.pack_offsets.offsets.len());
        let start = position + 4 + rows.len() * 4;
        for (bytes, row) in data[start..start + rows.len() * 4]
            .chunks_exact_mut(4)
            .zip(rows)
        {
            bytes.copy_from_slice(&row.to_le_bytes());
        }
    }
}

#[test]
fn test_columnar_metadata_pack_ranges_reject_short_and_truncated_reads() {
    for common in [false, true] {
        let data = valid_file(common, 2);
        let (_, _, _, offsets) = layout(&data);
        for position in column_positions(&data) {
            let (column, _) = parse_column_meta(&data[position..]).unwrap();
            let start = column.pack_offsets.offsets[0];
            let end = column.pack_offsets.offsets[1];
            for short in [true, false] {
                let mut bad = data.clone();
                let bad_end = if short { start + 1 } else { end - 1 };
                bad[position + 8..position + 12].copy_from_slice(&bad_end.to_le_bytes());
                // Only table-meta changes; every byte of every data pack stays intact.
                assert_eq!(
                    &bad[..offsets.index_offset() as usize],
                    &data[..offsets.index_offset() as usize]
                );
                let file = open(bad).unwrap();
                if short {
                    assert!(matches!(file.try_get_table(1), Err(Error::InvalidFileSize)));
                } else {
                    let mut reader =
                        ColumnarTableReader::new(&file, new_schema(1, common), None, None).unwrap();
                    for _ in 0..2 {
                        assert!(matches!(
                            block_on(reader.seek(&[])),
                            Err(Error::InvalidChecksum(_))
                        ));
                    }
                }
            }
        }
    }
}

#[test]
fn test_columnar_pack_size_is_rejected_before_allocation_or_io() {
    for end in [1, MAX_COLUMNAR_PACK_SIZE as u32 + 1, u32::MAX] {
        let mut column = ColumnMeta::new(new_schema(1, false).handle_column.clone(), false);
        column.pack_offsets.push(end, 1);
        let mut encoded = vec![];
        column.pack_offsets.write_to(&mut encoded);
        assert!(PackOffsets::parse(&encoded).is_none());
        let file = Arc::new(FooterOnlyFile {
            footer: Bytes::new(),
            reads: Mutex::new(vec![]),
        });
        // Also check the loader directly, independently of metadata parsing.
        // The sparse file reports u64::MAX bytes and permits no data reads.
        let mut reader =
            ColumnarColumnReader::new(file.clone(), Arc::new(column), false, None, 0, 1, None)
                .unwrap();
        assert!(matches!(
            block_on(reader.set_row_idx(usize::MAX)),
            Err(Error::InvalidFileSize)
        ));
        assert!(matches!(
            block_on(reader.set_row_idx(0)),
            Err(Error::InvalidFileSize)
        ));
        assert!(file.reads.lock().unwrap().is_empty());
    }
}

#[test]
fn test_columnar_metadata_rows_are_checked_against_loaded_packs() {
    for common in [false, true] {
        let data = valid_file(common, 2);
        let (_, _, _, offsets) = layout(&data);
        let mut bad = data.clone();
        replace_row_offsets(&mut bad, &[0, 12, 14, 15], &[0, 13, 14, 15]);
        assert_eq!(
            &bad[..offsets.index_offset() as usize],
            &data[..offsets.index_offset() as usize]
        );
        let file = open(bad).unwrap();
        // The declarations agree at table level, just as in the reported bypass.
        assert_eq!(file.try_get_table(1).unwrap().handle_column.rows(), 15);
        let schema = new_schema(1, common);
        let mut reader = ColumnarTableReader::new(&file, schema.clone(), None, None).unwrap();
        let handle = if common {
            vec![2]
        } else {
            2i64.to_le_bytes().to_vec()
        };
        for _ in 0..2 {
            assert!(matches!(
                block_on(reader.seek(&handle)),
                Err(Error::InvalidFileSize)
            ));
        }
        // Late reads use the same checked load, even without a normal seek.
        let mut accessor = LateColumnAccessor::new(&file, &schema, 2, None).unwrap();
        let mut to = ColumnBuffer::new_from_col_info(&schema.columns[1]);
        let slots = [LateReadSlot {
            physical_row_idx: 12,
            selected_output_idx: 0,
        }];
        assert!(matches!(
            block_on(accessor.read_selected(&slots, &mut to)),
            Err(Error::InvalidFileSize)
        ));

        // A later mismatch must also propagate through read(), after seek succeeded.
        let mut bad = data.clone();
        replace_row_offsets(&mut bad, &[0, 2, 14, 15], &[0, 2, 14, 15]);
        let file = open(bad).unwrap();
        let mut reader = ColumnarTableReader::new(&file, schema.clone(), None, None).unwrap();
        block_on(reader.seek(&[])).unwrap();
        assert!(matches!(
            block_on(reader.read(&mut Block::new(&schema), 16)),
            Err(Error::InvalidFileSize)
        ));
    }
}

#[test]
fn test_columnar_data_pack_decode_errors_are_fallible() {
    let valid = compress_pack(b"payload", &mut vec![]);
    let mut out = avec![];
    for len in 0..valid.len() {
        decompress_pack(&valid[..len], &mut out).unwrap_err();
    }
    for size in [u32::MAX, MAX_COLUMNAR_PACK_SIZE as u32 + 1, 1] {
        let mut bad = valid.clone();
        bad[..4].copy_from_slice(&size.to_le_bytes());
        let pos = bad.len() - 4;
        let checksum = crc32fast::hash(&bad[..pos]);
        bad[pos..].copy_from_slice(&checksum.to_le_bytes());
        decompress_pack(&bad, &mut out).unwrap_err();
    }
    // Correct CRC with invalid LZ4 contents must return the codec error.
    let mut bad = vec![8, 0, 0, 0, 255, LZ4_COMPRESSION];
    let checksum = crc32fast::hash(&bad);
    bad.extend_from_slice(&checksum.to_le_bytes());
    decompress_pack(&bad, &mut out).unwrap_err();
    // Unsupported compression must not panic either.
    let mut bad = valid.clone();
    let pos = bad.len() - 5;
    bad[pos] = 255;
    let checksum = crc32fast::hash(&bad[..pos + 1]);
    bad[pos + 1..].copy_from_slice(&checksum.to_le_bytes());
    decompress_pack(&bad, &mut out).unwrap_err();

    let mut column = ColumnBuffer::new(1, 0, true);
    column.push_value(b"value");
    let mut wire = vec![];
    column.write_to(&mut wire);
    for len in 0..wire.len() {
        column.parse(&wire[..len]).unwrap_err();
    }
    for (position, value) in [(0, 255), (2, 255), (8, 1), (12, 255)] {
        let mut bad = wire.clone();
        bad[position] = value;
        column.parse(&bad).unwrap_err();
    }
    let mut bad = wire.clone();
    bad[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
    column.parse(&bad).unwrap_err();
    let mut bad = wire.clone();
    *bad.last_mut().unwrap() = 2;
    column.parse(&bad).unwrap_err();
    column.parse(&wire).unwrap();
    assert_eq!(column.length(), 1);
}

#[test]
fn test_columnar_metadata_round_trip_and_missing_table() {
    for common in [false, true] {
        for level in [0, 2] {
            let file = open(valid_file(common, level)).unwrap();
            assert_eq!(file.table_count(), 2);
            assert_eq!(file.estimated_rows().unwrap(), 10);
            assert!(matches!(file.try_get_table(99), Err(Error::NotFound)));
            for id in [1, 2] {
                let table = file.try_get_table(id).unwrap();
                assert_eq!(table.handle_column.rows(), 5);
                assert_eq!(table.handle_index.buf.length(), 4);
                assert_eq!(table.columns.len(), 2);
            }
        }
    }
}

#[test]
fn test_columnar_default_builder_large_values_round_trip() {
    const MIB: usize = 1024 * 1024;
    const OLD_PACK_LIMIT: usize = 64 * MIB;
    // Header, two variable-width offsets, and one nullable-row marker.
    const ROW_OVERHEAD: usize = 8 + 2 * 4 + 1;
    // Cover both sides of the old decoded boundary, the reported 65 MiB
    // value, the supported entry-size ceiling, and an encoded pack over 64 MiB.
    for (value_size, incompressible) in [
        (OLD_PACK_LIMIT - ROW_OVERHEAD, false),
        (OLD_PACK_LIMIT - ROW_OVERHEAD + 1, false),
        (65 * MIB, false),
        (128 * MIB, false),
        (65 * MIB, true),
    ] {
        let mut value = vec![b'x'; value_size];
        if incompressible {
            StdRng::seed_from_u64(100).fill_bytes(&mut value);
        }
        let schema = new_schema(1, false);
        let mut table = ColumnarTableBuilder::new(
            schema.clone(),
            ColumnarTableBuildOptions::default(),
            None,
            1,
            2,
        );
        {
            let mut block = Block::new(&schema);
            block.handles.push_value(&1i64.to_le_bytes());
            block.versions.push_version(100, false);
            block.columns[0].push_value(&1i64.to_le_bytes());
            block.columns[1].push_value(&value);
            assert_eq!(table.append_block(&block, 0), 1);
        }
        let data = {
            let mut builder = ColumnarFileBuilder::new(1, Some(100.into()), None);
            builder.add_table(table);
            builder.build().0
        };
        let file = open(data).unwrap();
        let meta = file.try_get_table(1).unwrap();
        let offsets = &meta.columns.get(&2).unwrap().pack_offsets;
        if incompressible {
            assert!((offsets.get(1).0 - offsets.get(0).0) as usize > OLD_PACK_LIMIT);
        }
        let mut prefix = file
            .get_file()
            .read(u64::from(offsets.get(0).0), 4)
            .unwrap();
        assert_eq!(prefix.get_u32_le() as usize, value_size + ROW_OVERHEAD);
        let mut reader = ColumnarTableReader::new(&file, schema.clone(), None, None).unwrap();
        block_on(reader.seek(&[])).unwrap();
        let mut out = Block::new(&schema);
        assert_eq!(block_on(reader.read(&mut out, 1)).unwrap(), 1);
        assert_eq!(out.columns[1].get_not_null_value(0), value);
        out.reset();
        assert_eq!(block_on(reader.read(&mut out, 1)).unwrap(), 0);
    }
}

#[test]
fn test_columnar_open_rejects_invalid_footer_and_offsets() {
    let data = valid_file(false, 2);
    for len in 0..16 {
        assert!(matches!(
            open(data[..len].to_vec()),
            Err(Error::InvalidFileSize)
        ));
        assert!(matches!(
            ColumnarFileFooter::parse(&data[..len]),
            Err(Error::InvalidFileSize)
        ));
    }
    let mut bad = data.clone();
    let len = bad.len();
    bad[len - 1] ^= 1;
    assert!(matches!(open(bad), Err(Error::InvalidMagicNumber)));
    for (footer_pos, bytes) in [
        (0, u32::MAX.to_le_bytes().to_vec()),
        (4, u32::MAX.to_le_bytes().to_vec()),
        (8, vec![255]),
        (9, vec![255]),
        (10, vec![2, 0]),
    ] {
        let mut bad = data.clone();
        bad[len - 16 + footer_pos..len - 16 + footer_pos + bytes.len()].copy_from_slice(&bytes);
        assert!(open(bad).is_err());
    }
    let (_, _, offsets, _) = layout(&data);
    // Descending and duplicate table IDs, pack ends, and index ends.
    for (pos, bytes) in [
        (16, 1i64.to_le_bytes().to_vec()),
        (24, 0u32.to_le_bytes().to_vec()),
        (28, 0u32.to_le_bytes().to_vec()),
        (24, u32::MAX.to_le_bytes().to_vec()),
        (28, u32::MAX.to_le_bytes().to_vec()),
    ] {
        let mut bad = data.clone();
        bad[offsets + pos..offsets + pos + bytes.len()].copy_from_slice(&bytes);
        assert!(open(bad).is_err());
    }
    for len in 0..32 {
        assert!(matches!(
            TableOffsets::parse(&data[offsets..offsets + len], 2),
            Err(Error::InvalidFileSize)
        ));
    }
}

/// A sparse/remote file must not cause allocations based solely on its claimed
/// size. Only the footer read is allowed for oversized metadata declarations.
struct FooterOnlyFile {
    footer: Bytes,
    reads: Mutex<Vec<(u64, usize)>>,
}

#[async_trait::async_trait]
impl File for FooterOnlyFile {
    fn id(&self) -> u64 {
        1
    }
    fn size(&self) -> u64 {
        u64::MAX
    }
    fn read(&self, off: u64, len: usize) -> Result<Bytes> {
        self.reads.lock().unwrap().push((off, len));
        assert_eq!(off, u64::MAX - 16);
        assert_eq!(len, 16);
        Ok(self.footer.clone())
    }
    fn read_at(&self, _: &mut [u8], _: u64) -> Result<()> {
        unreachable!()
    }
    fn mmap(&self) -> Result<MmapData> {
        unreachable!()
    }
    fn mmap2(&self) -> Result<Bytes> {
        unreachable!()
    }
    async fn mmap_range(&self, _: u64, _: usize) -> Result<(Bytes, FileMmapGuard)> {
        unreachable!()
    }
    fn storage_class(&self) -> schema::schema::StorageClass {
        schema::schema::StorageClass::Standard
    }
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}

#[test]
fn test_columnar_open_rejects_oversized_metadata_before_read() {
    for (tables, properties) in [(u32::MAX, 0), (1, u32::MAX)] {
        let footer = ColumnarFileFooter {
            number_tables: tables,
            properties_size: properties,
            compression_type: LZ4_COMPRESSION,
            checksum_type: ChecksumType::Crc32.value(),
            format_version: 1,
            magic: COLUMNAR_MAGIC,
        };
        let mut buf = vec![];
        footer.write_to(&mut buf);
        let file = Arc::new(FooterOnlyFile {
            footer: buf.into(),
            reads: Mutex::new(vec![]),
        });
        assert!(matches!(
            ColumnarFile::open(file.clone(), None, ColumnarMetaCache::new(1024)),
            Err(Error::InvalidFileSize)
        ));
        assert_eq!(file.reads.lock().unwrap().len(), 1);
    }
}

#[test]
fn test_columnar_open_rejects_truncated_properties_and_scalars() {
    let data = valid_file(false, 2);
    let (_, properties, offsets, _) = layout(&data);
    let mut props = &data[properties..offsets];
    while !props.is_empty() {
        let (_, _, remain) = parse_prop_data(props).unwrap();
        let entry_len = props.len() - remain.len();
        for len in 1..entry_len {
            assert!(open(replace_properties(&data, &props[..len])).is_err());
        }
        props = remain;
    }
    for key in [
        PROP_KEY_MAX_VERSION,
        PROP_KEY_SNAP_VERSION,
        PROP_KEY_ENCRYPTION_VER,
        PROP_KEY_ORIGIN_FID,
        PROP_KEY_ESTIMATED_KV_SIZE,
    ] {
        let mut props = vec![];
        add_property(&mut props, key, &[1]);
        assert!(open(replace_properties(&data, &props)).is_err());
    }
}

#[test]
fn test_table_meta_rejects_truncation_counts_and_nested_lengths() {
    for common in [false, true] {
        let data = valid_file(common, 2);
        let (_, _, _, offsets) = layout(&data);
        let start = offsets.index_offset() as usize;
        let end = start + offsets.index_offsets[1] as usize;
        let meta = &data[start..end];
        for len in 0..meta.len() {
            assert!(TableMeta::parse(1, &meta[..len]).is_err(), "prefix {}", len);
        }
        for count in [0u32, 1, 2, u32::MAX] {
            let mut bad = meta.to_vec();
            bad[..4].copy_from_slice(&count.to_le_bytes());
            assert!(TableMeta::parse(1, &bad).is_err());
        }
        let mut cursor = &meta[4..];
        let mut count_buf = meta;
        let cols = read_u32(&mut count_buf).unwrap() - 1;
        for _ in 0..cols {
            let pos = meta.len() - cursor.len();
            let mut bad = meta.to_vec();
            bad[pos..pos + 4].copy_from_slice(&u32::MAX.to_le_bytes());
            assert!(TableMeta::parse(1, &bad).is_err());
            let offsets = PackOffsets::parse(cursor).unwrap();
            let info_pos = pos + offsets.compute_size();
            let mut bad = meta.to_vec();
            bad[info_pos..info_pos + 4].copy_from_slice(&u32::MAX.to_le_bytes());
            assert!(TableMeta::parse(1, &bad).is_err());
            cursor = parse_column_meta(cursor).unwrap().1;
        }
        let handle_pos = meta.len() - cursor.len();
        let mut bad = meta.to_vec();
        bad[handle_pos..handle_pos + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(TableMeta::parse(1, &bad).is_err());
        // Mutate every byte of a valid nested structure; neither success nor
        // rejection may panic. This also exercises protobuf and compressed data.
        for pos in 0..meta.len() {
            for bit in 0..8 {
                let mut mutated = meta.to_vec();
                mutated[pos] ^= 1 << bit;
                let _ = TableMeta::parse(1, &mutated);
            }
        }
    }
}

#[test]
fn test_metadata_pack_rejects_corruption_and_forged_output_size() {
    let mut buffer = vec![];
    let valid = compress_pack(b"metadata", &mut buffer);
    for len in 0..valid.len() {
        decompress(&valid[..len]).unwrap_err();
    }
    for size in [u32::MAX, MAX_COLUMNAR_METADATA_SIZE as u32, 1] {
        let mut bad = valid.clone();
        bad[..4].copy_from_slice(&size.to_le_bytes());
        let checksum_pos = bad.len() - 4;
        let checksum = crc32fast::hash(&bad[..checksum_pos]);
        bad[checksum_pos..].copy_from_slice(&checksum.to_le_bytes());
        decompress(&bad).unwrap_err();
    }
}

#[test]
fn test_invalid_table_metadata_errors_reach_readers_and_cache_retries() {
    let mut data = valid_file(false, 2);
    let (_, _, _, offsets) = layout(&data);
    let start = offsets.index_offset() as usize;
    data[start..start + 4].copy_from_slice(&0u32.to_le_bytes());
    let file = open(data).unwrap();
    for _ in 0..2 {
        assert!(matches!(file.try_get_table(1), Err(Error::InvalidFileSize)));
    }
    assert!(matches!(file.estimated_rows(), Err(Error::InvalidFileSize)));
    assert!(matches!(
        file.get_table_last_handle(1),
        Err(Error::InvalidFileSize)
    ));
    assert!(
        crate::table::columnar::ColumnarTableReader::new(&file, new_schema(1, false), None, None)
            .is_err()
    );
}

#[test]
fn test_metadata_decompression_budget_is_shared() {
    let pack = compress_pack(b"metadata", &mut vec![]);
    let mut remaining = 12;
    assert_eq!(
        decompress_metadata_pack(&pack, &mut remaining)
            .unwrap()
            .len(),
        8
    );
    assert_eq!(remaining, 4);
    assert!(matches!(
        decompress_metadata_pack(&pack, &mut remaining),
        Err(Error::InvalidFileSize)
    ));
}

#[test]
fn test_variable_width_min_max_is_ignored_for_pack_pruning() {
    let mut info = ColumnInfo::new();
    info.set_column_id(1);
    info.set_tp(FieldTypeTp::NewDecimal as i32);
    let mut column = ColumnMeta::new(info, true);
    column.pack_offsets.push(10, 1);
    let mut min_max = MinMaxIndex::new(1, 0, true);
    min_max.push_value(b"a");
    min_max.push_value(b"z");
    min_max.push_has_null(false);
    min_max.push_has_value(true);
    let mut unpacked = vec![];
    min_max.write_to(&mut unpacked);
    column.compressed_min_max_pack = compress_pack(&unpacked, &mut vec![]);
    let mut encoded = vec![];
    column.write_to(&mut encoded);
    // A forged active decimal index must not reach fixed-width comparisons or
    // assume that a variable-width column shares the handle's pack boundaries.
    let (parsed, remain) = parse_column_meta(&encoded).unwrap();
    assert!(remain.is_empty());
    assert!(parsed.min_max.is_none());
}

proptest! {
    #[test]
    fn test_arbitrary_columnar_metadata_never_panics(data in vec(any::<u8>(), 0..1024)) {
        let _ = ColumnarFileFooter::parse(&data);
        let _ = TableOffsets::parse(&data, (data.len() / 16) as u32);
        let _ = TableMeta::parse(1, &data);
        let _ = parse_column_meta(&data);
        let _ = PackOffsets::parse(&data);
        let _ = decompress(&data);
        for fixed_size in [0, 8] {
            let _ = ColumnBuffer::new(1, fixed_size, true).parse(&data);
        }
    }
}
