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
use proptest::{arbitrary::any, collection::vec, proptest};

use super::*;
use crate::table::{
    add_property,
    columnar::{
        ColumnarFileBuilder, ColumnarTableBuildOptions, ColumnarTableBuilder,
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
    }
}
